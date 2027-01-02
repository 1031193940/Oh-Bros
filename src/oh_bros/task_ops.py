"""Shared task preparation, discovery and decisions for MCP, UI and the DAG runtime."""
from __future__ import annotations

import hashlib
import inspect
import json
import os
import re
import shutil
import sqlite3
import stat
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from subprocess import SubprocessError
from typing import Any, Literal

from pydantic import StrictInt, ValidationError

from oh_bros import native_verify
from oh_bros.check_rules import compute_ready_task_ids
from oh_bros.contracts import (
    TOOL_BUDGET_FIELDS, AccessMode, AcceptanceCriterion, AgentRecord, AuthState, CredentialStatus, DecisionKind, ExecutorKind, FailureKind, ModeProbeResult, ModelOption, ModelTier, RiskLevel,
    TaskBrief, TaskRole, TaskState, load_perf_rollout_config_with_diagnostics, normalize_task_profile, utc_now_iso,
)
from oh_bros.discovery.engine import DiscoveryEngine, quick_credential_cache_digest
from oh_bros.host_family import resolve_host_native_family
from oh_bros.native_verify import prepare_native_read_workspace, prepare_native_write_workspace, verify_native_read_workspace
from oh_bros.paths import OhBrosPaths, ensure_dirs, load_yaml_file, resolve_paths, resolve_worktree_root
from oh_bros.quality.arena_delivery import is_arena_review, resolve_bound_arena_pack
from oh_bros.quality.blind_review import (
    _arena_rubric, build_competing_group_blind_pack, mark_arena_snapshots_superseded, parse_competing_group_target,
    pack_spec_redacted, publish_latest_arena_binding,
)
from oh_bros.quality.context_projection import replace_rework_reason_block
from oh_bros.quality.handoff import (
    _has_link_in_ancestors, build_reroute_handoff, carry_patch_consumed_path, carry_patch_meta_path,
    verify_carry_patch_binding, write_carry_patch_binding,
)
from oh_bros.quality.independence import (
    collect_target_author_families, evaluate_reviewer_independence, normalize_family, plan_reroute_exclusions,
)
from oh_bros.quality.verifier import find_frozen_scope_conflicts, merge_effective_checks
from oh_bros.recursion_guard import _check_recursion_guard
from oh_bros.routing import circuit_breaker as _cb
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, liveness_breaker_key, project_breakers_for_display
from oh_bros.routing.lanes import select_lane
from oh_bros.routing.policy import EFFORT_RANK, RoutingPolicy, load_routing_policy_safe, resolve_effort_for_option
from oh_bros.routing.router import Router
from oh_bros.routing.triage import triage_task_brief
from oh_bros.runner import _file_mutex
from oh_bros.sandbox_rules import SANDBOX_WORKTREE_UNCONFINED
from oh_bros.storage.artifacts import MCP_MAX_BYTES, cap_mcp_json, is_sensitive_artifact, write_bytes_atomic, write_text_atomic
from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
from oh_bros.storage.host_context import _is_link
from oh_bros.storage.host_state import load_host_state_readonly
from oh_bros.storage.mission_view import (
    build_run_task_risk_meta, compact_ratchet_events, compute_task_risk_meta,
    read_task_triage_snapshot, recovery_view_path, update_mission_file, write_recovery_view_file,
    write_task_triage_snapshot,
)
from oh_bros.storage.sqlite_ledger import (
    ACTIVE_SCOPE_STATES, _ADJUDICATION_DISPOSITIONS, _ADJUDICATION_SEVERITIES, _CREATED_TASK_SINK, ConflictError, Ledger, ScopeConflictError,
    extract_task_author_families, normalize_project_root, validate_run_id,
)
from oh_bros.workspace.context_pack import _win32_final_path_for_fd
from oh_bros.workspace.integrator import IntegrationOutcome, _evaluate_release_gate, integrate_accepted_tasks
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError, _run_git, detect_git_repo, is_reparse_or_symlink, preflight_snapshot_budget,
)
from oh_bros.workspace.perforce import detect_p4_repo
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from oh_bros.workspace.project_root import resolve_logical_workspace_root
from oh_bros.workspace.scope_lock import normalize_pattern, path_matches_any, scopes_overlap

try:  # Track 1 frozen interface
    from oh_bros.routing.router import escalate_tier as _router_escalate_tier
except ImportError:  # pragma: no cover - exercised only on partial installs
    _router_escalate_tier = None  # type: ignore[assignment]

try:  # Track 1 frozen interface
    from oh_bros.discovery.engine import classify_model_tier as _classify_model_tier
except ImportError:  # pragma: no cover - exercised only on partial installs
    _classify_model_tier = None  # type: ignore[assignment]

_TIER_ORDER: tuple[str, ...] = (ModelTier.FLAGSHIP.value, ModelTier.WORKHORSE.value, ModelTier.FAST.value)
_RISK_RANK: dict[RiskLevel, int] = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.CRITICAL: 3,
}
_TIER_RANK: dict[str, int] = {
    ModelTier.FAST.value: 0,
    ModelTier.WORKHORSE.value: 1,
    ModelTier.FLAGSHIP.value: 2,
}
_ESCALATION_LADDER: dict[str, str] = {
    ModelTier.FAST.value: ModelTier.WORKHORSE.value,
    ModelTier.WORKHORSE.value: ModelTier.FLAGSHIP.value,
    ModelTier.FLAGSHIP.value: ModelTier.FLAGSHIP.value,
}
# Channel-domain failures: quota/auth/rate bucket outages -> same-tier swap to another healthy channel.
_CHANNEL_FAILURES = frozenset(
    {FailureKind.RATE_LIMITED.value, FailureKind.QUOTA_EXHAUSTED.value, FailureKind.AUTH_EXPIRED.value}
)
_TOOL_BUDGET_MODES = ("adaptive", "strict", "disabled")
_INVALID_BUDGET_MODE = "Invalid tool_budget_mode. Allowed: adaptive, strict, disabled."
# Liveness / wall-clock timeout interruptions -> same-tier recovery without permanent family exclusion.
_TIMEOUT_FAILURES = frozenset({FailureKind.IDLE_TIMEOUT.value, FailureKind.TIMEOUT.value})
# Infrastructure failures never justify a quality-driven tier escalation.
_INFRA_FAILURES = _CHANNEL_FAILURES | _TIMEOUT_FAILURES | frozenset(
    {
        FailureKind.LEASE_TIMEOUT.value,
        FailureKind.UNINSTALLED.value,
        FailureKind.CANCELLED.value,
        FailureKind.TRANSIENT_ERROR.value,
        FailureKind.SANDBOX_BROKEN.value,
        FailureKind.PERMISSION_BLOCKED.value,
    }
)
_NATIVE_CREDENTIAL_FIELDS = ("lease_token", "expected_attempt", "expected_revision")


_WHOLE_REPO_SCOPES = frozenset({"", ".", "*", "**", "**/*"})


def _unresolved_abs(path: Path | str) -> Path:
    """Absolute path WITHOUT following symlinks/reparse points (lexical normalization only)."""
    return Path(os.path.abspath(os.path.expanduser(str(path))))


def _has_reparse_component_upto(path: Path, stop: Path) -> bool:
    """True when `path`, or any parent up to and including `stop`, is a symlink/reparse point."""
    stop_abs = _unresolved_abs(stop)
    current = _unresolved_abs(path)
    while True:
        if is_reparse_or_symlink(current):
            return True
        if current == stop_abs or current.parent == current:
            return False
        current = current.parent


def _json_bytes(obj: Any) -> int:
    return len(
        json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8", errors="replace")
    )


def _err(message: str, **extra: Any) -> str:
    return cap_mcp_json({"ok": False, "error": message, **extra})


EXPECTED_AC_ITEM_SCHEMA: dict[str, str] = {
    "id": "AC1",
    "text": "Describe the expected outcome.",
    "check": "<executable verification command>",
    "mode": "must_pass",
    "kind": "behavioral",
}
_AC_ALLOWED_KEYS = frozenset({"id", "text", "check", "mode", "kind"})
_AC_ALIAS_KEYS = frozenset({"verify", "verify_cmd", "cmd", "command"})


def _ac_schema_guidance(detail: str) -> str:
    return (
        f"{detail} Each acceptance_criteria item must use keys `id`, `text`, `check`, `mode`, `kind`. "
        "Put the executable command in `check` (aliases `verify`/`verify_cmd`/`cmd`/`command` are rejected). "
        f"expected_item_schema={EXPECTED_AC_ITEM_SCHEMA}"
    )


def _parse_acceptance_criteria(raw: Any) -> tuple[list[AcceptanceCriterion], str | None]:
    """Strict-with-guidance parser shared by `oh_bros_prepare` and `oh_bros_prepare_dag`."""
    if raw is None:
        return [], None
    if not isinstance(raw, list):
        return [], _ac_schema_guidance("acceptance_criteria must be a list of objects.")
    parsed: list[AcceptanceCriterion] = []
    for idx, item in enumerate(raw):
        if isinstance(item, AcceptanceCriterion):
            parsed.append(item)
            continue
        if not isinstance(item, dict):
            return [], _ac_schema_guidance(f"acceptance_criteria[{idx}] must be an object.")
        unknown = sorted(str(key) for key in item if key not in _AC_ALLOWED_KEYS)
        if unknown:
            aliases = [key for key in unknown if key in _AC_ALIAS_KEYS]
            extra = f" Unknown keys: {unknown}."
            if aliases:
                extra += (
                    " Aliases `verify`/`verify_cmd`/`cmd`/`command` are not accepted; "
                    "put the executable command in `check`."
                )
            return [], _ac_schema_guidance(f"acceptance_criteria[{idx}] has invalid schema.{extra}")
        try:
            parsed.append(AcceptanceCriterion(
                id=str(item.get("id", f"AC{idx + 1}")),
                text=str(item.get("text", "")),
                check=item.get("check"),
                mode=item.get("mode"),
                kind=item.get("kind"),
            ))
        except ValidationError as exc:
            return [], _ac_schema_guidance(f"acceptance_criteria[{idx}] is invalid: {exc}")
    return parsed, None


def preference_disabled_agents(paths: OhBrosPaths) -> list[str]:
    try:
        raw = load_yaml_file(paths.config_dir / "preferences.yaml").get("disabled_agents")
    except Exception:
        return []
    if not isinstance(raw, list):
        return []
    return [str(agent_id) for agent_id in raw]


def _mission_breaker_kwargs(ledger: Ledger, paths: OhBrosPaths) -> dict[str, Any]:
    disabled = preference_disabled_agents(paths)
    records = [breaker.model_dump(mode="json") for breaker in ledger.list_breakers()]
    active, informational = project_breakers_for_display(records, disabled_agents=disabled)
    return {
        "breakers": [*active, *informational],
        "disabled_agents": disabled,
        "active_breakers": active,
        "disabled_breakers": informational,
    }


def _supported_kwargs(fn: Callable[..., Any], **kwargs: Any) -> dict[str, Any]:
    """Keep only keyword arguments that `fn` accepts (staged cross-track rollouts stay compatible)."""
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return dict(kwargs)
    return {k: v for k, v in kwargs.items() if k in params}


def _shorten(value: Any, limit: int = 120) -> Any:
    """Bound arbitrary JSON-ish values (used for warnings/filter reasons that are not cap-trimmable)."""
    if isinstance(value, str):
        return value[:limit]
    if isinstance(value, list):
        return [_shorten(v, limit) for v in value[:3]]
    if isinstance(value, dict):
        return {str(k)[:40]: _shorten(v, limit) for k, v in list(value.items())[:8]}
    return value


def _same_volume(a: Path, b: Path) -> bool:
    """True when both paths (or their nearest existing ancestors) live on the same volume."""
    try:
        pa, pb = Path(a), Path(b)
        while not pa.exists() and pa.parent != pa:
            pa = pa.parent
        while not pb.exists() and pb.parent != pb:
            pb = pb.parent
        return os.stat(pa).st_dev == os.stat(pb).st_dev
    except OSError:
        if os.name == "nt":
            drive_a = os.path.splitdrive(os.path.abspath(a))[0].lower()
            drive_b = os.path.splitdrive(os.path.abspath(b))[0].lower()
            return drive_a == drive_b
        return False


def _resolve_exec_command(task_id: str) -> str:
    return f"oh-bros exec {task_id}"


def _native_credentials(row: dict[str, Any]) -> dict[str, Any]:
    return {key: row[key] for key in _NATIVE_CREDENTIAL_FIELDS if key in row}


def _dispatch_fields(row: dict[str, Any]) -> dict[str, Any]:
    tid = row["task_id"]
    if not row["agent_id"].startswith("native:"):
        return {"exec_command": _resolve_exec_command(tid)}
    fields: dict[str, Any] = {"exec_command": None, "native_invocation_hint": f"[oh-bros task={tid}]"}
    if row.get("worktree_path"):
        fields["worktree_path"] = row["worktree_path"]
    fields.update({key: row[key] for key in (
        "integration_seq", "state_digest", "view_kind", "view_id", "delivery_id", "pack_sha256",
    ) if key in row})
    return fields


def _prepare_receipt(row: dict[str, Any], *, created: bool) -> dict[str, Any]:
    dispatch = _dispatch_fields(row)
    native = dispatch["exec_command"] is None
    return {
        "ok": True, "created": created, "run_id": row["run_id"], "task_id": row["task_id"],
        "revision": row["revision"], "agent": row["agent_id"], "family": row["family"],
        "executor": "native" if native else "cli", "model": row["model"], "effort": row["effort"],
        "tier": row["tier"], "provider_channel": row["provider_channel"], **dispatch,
        "tool_budget_source": _tool_budget_source(row),
        "next_step": (f"Invoke `{row['agent_id']}` in the allocated workspace when present. Pass the dispatch "
                      "credentials to `oh_bros_report_submit`, or ack first and submit with the ack credentials." if native else
                      f"Run `{dispatch['exec_command']}` via background run_command."),
    }


def _replay_dispatch_receipt(
    existing: dict[str, Any], stored: TaskBrief, bound_run: dict[str, Any] | None, *, ledger: Ledger, paths: OhBrosPaths,
) -> dict[str, Any] | str:
    """Validate a stored grant both on lookup and after a concurrent prepare won the insert."""
    run_id = existing["run_id"]
    arena_meta = None
    arena_pack = None
    if stored.role == TaskRole.VERIFY_REVIEW and parse_competing_group_target(stored.review_target) is not None:
        arena_pack, arena_meta = resolve_bound_arena_pack(
            stored.upstream_refs, run_id=run_id, run_dir=paths.runs_dir / run_id, brief=stored, ledger=ledger, paths=paths,
        )
        if arena_pack is None:
            return _err("arena_binding_lost")
    if (existing["agent_id"].startswith("native:") and existing["state"] in ("prepared", "running")
            and bound_run and stored.access == AccessMode.READ_ONLY):
        try:
            from oh_bros.native_verify import finalize_pending_native_recovery

            if existing["state"] == "prepared":
                existing = finalize_pending_native_recovery(
                    existing, bound_run, stored, ledger=ledger, paths=paths
                )
            existing.update(verify_native_read_workspace(
                existing, bound_run, stored, ledger=ledger, paths=paths, arena_meta=arena_meta,
            ))
        except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
            return _err(f"stale_readonly_view: {exc}; re-prepare via continue", task_id=existing["task_id"])
    existing_receipt = _prepare_receipt(existing, created=False)
    if stored.role == TaskRole.VERIFY_REVIEW and stored.review_target:
        if arena_pack is not None and arena_meta:
            binding = arena_meta["arena_binding_sha256"]
            meta_path = paths.runs_dir / run_id / "arena" / "snapshots" / binding / "meta.json"
            existing_receipt.update(
                review_pack_mode="arena", blind_review_pack=str(arena_pack),
                arena_meta_ref=str(meta_path), spec_redacted=pack_spec_redacted(
                    arena_pack, run_dir=paths.runs_dir / run_id, binding=binding,
                    objective=str((bound_run or {}).get("objective") or ""),
                ),
            )
        else:
            existing_receipt["review_pack_mode"] = (
                "delta" if any("blind-delta-" in str(ref) for ref in stored.upstream_refs) else "full"
            )
    return existing_receipt


def _tool_budget_source(row: dict[str, Any]) -> str:
    """`brief` when the persisted brief pins `max_tool_calls`, else `inherited` (no workspace scan)."""
    raw = row.get("brief_json")
    if not isinstance(raw, str) or not raw.strip():
        return "inherited"
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return "inherited"
    if isinstance(parsed, dict) and parsed.get("max_tool_calls") is not None:
        return "brief"
    return "inherited"


def _optional_int_arg(
    value: Any, *, name: str, allow_zero: bool
) -> tuple[int | None, str | None]:
    """Coerce one optional integer knob; bools and out-of-range values fail closed."""
    if value is None:
        return None, None
    bound = ">= 0" if allow_zero else "> 0"
    if isinstance(value, bool):
        return None, f"Invalid {name} '{value}': must be an integer {bound}."
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None, f"Invalid {name} '{value}': must be an integer {bound}."
    if isinstance(value, float) and not value.is_integer():
        return None, f"Invalid {name} '{value}': must be an integer {bound}."
    if allow_zero and parsed < 0:
        return None, f"Invalid {name} '{value}': must be {bound}."
    if not allow_zero and parsed <= 0:
        return None, f"Invalid {name} '{value}': must be {bound}."
    return parsed, None


def _validated_tool_budget_args(
    *,
    max_tool_calls: Any,
    timeout_s: Any,
    tool_idle_timeout_s: Any,
    reasoning_timeout_s: Any,
) -> tuple[dict[str, Any], str | None]:
    """Validate the four P5 int knobs in one place (no ledger mutation on failure)."""
    validated: dict[str, Any] = {}
    for name, raw, allow_zero in (
        ("max_tool_calls", max_tool_calls, True),
        ("timeout_s", timeout_s, False),
        ("tool_idle_timeout_s", tool_idle_timeout_s, False),
        ("reasoning_timeout_s", reasoning_timeout_s, False),
    ):
        parsed, err = _optional_int_arg(raw, name=name, allow_zero=allow_zero)
        if err is not None:
            return {}, err
        if parsed is not None:
            validated[name] = parsed
    return validated, None


def _merge_slice_tool_budget(spec: dict[str, Any], defaults: dict[str, Any]) -> dict[str, Any]:
    """Apply DAG-level defaults onto one plan slice (in place).

    A slice value always wins when it is not `None` (never `slice_val or default`, so `0` and
    `False` overrides survive). The merged values are written back onto the plan slice so
    `dag_plan.json` records exactly what each prepared task inherited.
    """
    merged: dict[str, Any] = {}
    for field_name in TOOL_BUDGET_FIELDS:
        merged_value = spec.get(field_name)
        if merged_value is None:
            merged_value = defaults.get(field_name)
        spec[field_name] = merged_value
        merged[field_name] = merged_value
    return merged


def _tool_budget_prepare_kwargs(merged: dict[str, Any]) -> dict[str, Any]:
    """Forward only explicitly-merged (non-`None`) values so prepare keeps its own defaults."""
    kwargs: dict[str, Any] = {}
    for field_name in TOOL_BUDGET_FIELDS:
        if merged.get(field_name) is None:
            continue
        kwargs[field_name] = (
            bool(merged[field_name]) if field_name == "salvage_on_timeout" else merged[field_name]
        )
    return kwargs


def _normalize_tier(tier: Any) -> str | None:
    if tier is None:
        return None
    value = str(getattr(tier, "value", tier)).strip().lower()
    return value if value in _TIER_ORDER else None


def _selected_option(agent: AgentRecord, model: str | None, channel: str | None) -> ModelOption | None:
    options = list(agent.model_options or [])
    if not options:
        return None
    for opt in options:
        if opt.slug == model and (channel is None or opt.provider_channel == channel):
            return opt
    for opt in options:
        if opt.slug == model:
            return opt
    if channel is not None:
        for opt in options:
            if opt.provider_channel == channel:
                return opt
    return None


def _route_meta(decision: Any) -> dict[str, Any]:
    """Extract provider/channel/account/tier/family from a RouteDecision (tolerates older shapes)."""
    agent: AgentRecord = decision.selected_agent
    channel = getattr(decision, "selected_provider_channel", None)
    opt = _selected_option(agent, decision.selected_model, channel)
    provider = getattr(decision, "selected_provider", None) or (opt.provider if opt and opt.provider else None)
    account = getattr(decision, "selected_account_fingerprint", None) or (
        opt.account_fingerprint if opt else agent.account_fingerprint
    )
    if channel is None and opt is not None:
        channel = opt.provider_channel
    family = getattr(decision, "selected_family", None) or (opt.family if opt else None) or agent.family
    tier = _normalize_tier(getattr(decision, "selected_tier", None)) or (opt.tier.value if opt else None)
    return {"provider": provider, "channel": channel, "account": account, "family": family, "tier": tier}


_NATIVE_EFFORT_HINT = (
    "cannot meet min_effort 'xhigh' (declare a verified flagship xhigh host in host_model.json "
    "or set routing.native_critical_eligible: true in preferences.yaml)"
)


def _route_failure(decision: Any, brief: TaskBrief, fallback: str) -> str:
    if brief.agent == "native:self" and brief.risk == RiskLevel.CRITICAL:
        for label, reason in (decision.filtered_out or {}).items():
            if label.partition("@")[0] == brief.agent and reason.startswith("cannot meet min_effort 'xhigh'"):
                return _NATIVE_EFFORT_HINT
    return str(decision.degraded_reason or fallback)


def _critical_route_error(agent: AgentRecord, model: str | None, effort: str | None,
                          meta: dict[str, Any], policy: RoutingPolicy) -> str | None:
    tier = _normalize_tier(meta.get("tier"))
    selected = (effort or "").strip().lower()
    if tier == ModelTier.FLAGSHIP.value:
        if agent.agent_id == "native:self":
            option = _exact_model_option(agent, model, meta.get("channel"))
            efforts = (option.efforts or agent.efforts) if option else []
            if agent.executor == ExecutorKind.NATIVE and (
                policy.native_critical_eligible or {"xhigh", "max"}.intersection(efforts)
            ):
                return None
            return _NATIVE_EFFORT_HINT
        if EFFORT_RANK.get(selected, -1) >= EFFORT_RANK["xhigh"]:
            return None
    return f"RiskLevel.CRITICAL requires flagship + >=xhigh (routed tier={tier!r}, effort={selected!r})."


def _has_invalid_write_scope(write_scope: list[str]) -> bool:
    if not write_scope:
        return True
    for entry in write_scope:
        if not isinstance(entry, str) or not entry.strip():
            return True
        norm = normalize_pattern(entry)
        if norm in _WHOLE_REPO_SCOPES or norm.lstrip("/") in _WHOLE_REPO_SCOPES or not norm.strip("/*"):
            return True
    return False


def _transitive_dependency_ancestors(tasks: list[dict[str, Any]], depends_on: list[str]) -> set[str]:
    """All transitive `depends_on` ancestors within a run (cycle-safe)."""
    parents: dict[str, list[str]] = {}
    for task in tasks:
        raw = task.get("depends_on_json")
        try:
            parsed = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else []
        except (TypeError, ValueError, RecursionError):
            parsed = []
        parents[str(task.get("task_id"))] = [str(dep) for dep in parsed] if isinstance(parsed, list) else []
    ancestors: set[str] = set()
    stack = [str(dep) for dep in depends_on]
    while stack:  # `ancestors` doubles as the visited set, so cycles terminate.
        dep = stack.pop()
        if dep in ancestors:
            continue
        ancestors.add(dep)
        stack.extend(parents.get(dep, []))
    return ancestors


def _same_run_scope_conflicts(
    ledger: Ledger, run_id: str, brief: TaskBrief, *, exclude_task_id: str | None = None
) -> list[dict[str, Any]]:
    tasks = ledger.list_tasks(run_id)
    pending = ledger.list_pending_merges(run_id) if hasattr(ledger, "list_pending_merges") else []
    reserved = {row["task_id"] for row in pending}
    active = {
        str(t["task_id"]): t
        for t in tasks
        if (str(t.get("state")) in ACTIVE_SCOPE_STATES or t["task_id"] in reserved)
        and (exclude_task_id is None or str(t["task_id"]) != exclude_task_id)
    }
    if not active:
        return []
    leases: dict[str, list[str]] = {}
    for row in [*ledger.list_scope_leases(run_id), *pending]:
        if str(row["task_id"]) in active:
            leases.setdefault(str(row["task_id"]), []).append(str(row["pattern"]))
    dep_set = _transitive_dependency_ancestors(tasks, brief.depends_on)
    group = (brief.competing_group or "").strip()
    conflicts: list[dict[str, Any]] = []
    for hid, pats in leases.items():
        if hid in dep_set or (hid not in reserved and group and group == str(active[hid].get("competing_group") or "").strip()):
            continue
        if overlaps := scopes_overlap(brief.write_scope, pats):
            conflicts.append({"task_id": hid, "overlaps": overlaps})
    return conflicts


def _spec_view(brief: TaskBrief) -> dict[str, Any]:
    """The contract a worker is judged against (handoff/session/routing bookkeeping deliberately excluded)."""
    view = brief.model_dump(
        mode="json",
        include={
            "goal", "acceptance_criteria", "non_goals", "access", "write_scope", "frozen_paths",
            "files", "max_changed_lines", "max_changed_files", "max_inner_heal",
            "allow_dependency_changes", "depends_on", "role", "review_target",
            "task_profile", "requires_shell", "competing_group", "review_paths",
            "safety_override_reason", "allow_frozen_path_updates", "network_policy", "stage_round",
        },
    )
    if brief.role == TaskRole.VERIFY_REVIEW and parse_competing_group_target(brief.review_target) is not None:
        view["background"] = brief.background
    for key in ("network_policy", "stage_round"):
        if view[key] is None:
            del view[key]
    # `kind` is optional P0 metadata: a caller that omits it must keep the pre-P0 idempotency view, so
    # an absent (`None`) kind is stripped instead of serialized. Explicit non-None kinds stay visible
    # and therefore still participate in reroute spec-change detection.
    view["acceptance_criteria"] = [
        {key: value for key, value in criterion.items() if not (key == "kind" and value is None)}
        for criterion in view.get("acceptance_criteria") or []
    ]
    return view


def _cleanup_aborted_prepared_task(
    ledger: Ledger,
    task_id: str,
    run_dir: Path,
    *,
    runs_root: Path | None = None,
    errors: list[str] | None = None,
) -> bool:
    """Delete an unclaimed PREPARED task row (plus leases/ratchet) and its task artifact directory.

    Returns True only when the SQLite transaction succeeded AND actually deleted exactly one task row.
    The artifact directory is removed only in that case, so a failed rollback can never destroy task
    data for a row that still exists. Symlinked `run_dir` / `tasks` / task directories are never
    followed/deleted (checked on the UNRESOLVED paths before any `resolve()`). `rmtree` failures are
    appended to `errors` (when supplied) instead of being silently swallowed.
    """
    deleted = False
    try:
        with ledger._tx(immediate=True) as conn:
            cur = conn.execute(
                "DELETE FROM tasks WHERE task_id = ? AND state = ? AND revision = 1 AND attempt = 0",
                (task_id, TaskState.PREPARED.value),
            )
            if cur.rowcount != 1:
                return False
            conn.execute("DELETE FROM risk_ratchet WHERE task_id = ?", (task_id,))
            conn.execute("DELETE FROM scope_leases WHERE task_id = ?", (task_id,))
            conn.execute("DELETE FROM evidence_delivery WHERE task_id = ?", (task_id,))
            deleted = True
    except sqlite3.Error:
        return False
    if not deleted:
        return False
    if runs_root is None:
        try:
            runs_root = resolve_paths().runs_dir
        except (OSError, RuntimeError, ValueError):
            runs_root = None
    run_dir_raw = Path(run_dir)
    tasks_dir = run_dir_raw / "tasks"
    task_dir = tasks_dir / task_id
    try:
        # `triage.json` / native workspace metadata make the directory non-empty: `rmdir()` would leak it.
        if (
            not is_reparse_or_symlink(run_dir_raw)
            and not is_reparse_or_symlink(tasks_dir)
            and not is_reparse_or_symlink(task_dir)
            and task_dir.name == task_id
            and _unresolved_abs(task_dir).parent == _unresolved_abs(tasks_dir)
            and task_dir.is_dir()
        ):
            contained = True
            if runs_root is not None:
                contained = _unresolved_abs(run_dir_raw).is_relative_to(_unresolved_abs(runs_root))
            if contained:
                try:
                    shutil.rmtree(task_dir)
                except OSError as exc:
                    if errors is not None:
                        errors.append(f"{task_dir}: task directory removal failed: {exc}")
    except OSError as exc:
        if errors is not None:
            errors.append(f"{task_dir}: task directory cleanup failed: {exc}")
    return True


def _remove_created_native_worktree(
    worktree_path: object,
    project_root: Path,
    paths: OhBrosPaths,
    *,
    task_id: str | None = None,
    worktree_root_for: Callable[..., Path] = resolve_worktree_root,
    detect_git: Callable[..., Any] = detect_git_repo,
    git: Callable[..., Any] = _run_git,
) -> list[str]:
    """Remove a native worktree allocated by this prepare_dag batch, strictly inside the worktree root.

    Path safety is checked on UNRESOLVED components (symlink/reparse points anywhere from the worktree
    up to the worktree root are refused). Git-registered worktrees are deregistered via
    `git worktree remove --force` first; any worktree still present afterwards is reported back to
    rollback diagnostics instead of being silently ignored.
    """
    problems: list[str] = []
    raw = str(worktree_path or "").strip()
    if not raw:
        return problems
    try:
        project = _unresolved_abs(Path(project_root).expanduser())
        worktree_root = _unresolved_abs(worktree_root_for(project, paths=paths).expanduser())
        worktree = _unresolved_abs(Path(raw).expanduser())
    except (OSError, RuntimeError, ValueError):
        return problems
    if worktree == worktree_root or worktree == project:
        return problems
    if not worktree.is_relative_to(worktree_root) or worktree.is_relative_to(project):
        return problems
    if task_id is not None and task_id not in worktree.name:
        return problems
    if _has_reparse_component_upto(worktree, worktree_root):
        problems.append(f"{worktree}: refused symlink/reparse-point worktree cleanup")
        return problems

    if worktree.is_dir():
        git_failure: str | None = None
        try:
            is_git, _, _ = detect_git(project)
        except (OSError, RuntimeError, ValueError):
            is_git = False
        git_removed = False
        if is_git and (worktree / ".git").exists():
            try:
                result = git(project, ["worktree", "remove", "--force", str(worktree)])
            except (OSError, SubprocessError) as exc:
                git_failure = f"{worktree}: git worktree remove failed: {exc}"
            else:
                if result.returncode == 0 and not worktree.exists():
                    git_removed = True
                else:
                    detail = (result.stderr or result.stdout or "").strip()
                    git_failure = (
                        f"{worktree}: git worktree remove failed "
                        f"(rc={result.returncode}): {detail[:300]}"
                    )
        if not git_removed:
            if worktree.exists():
                try:
                    shutil.rmtree(worktree)
                except OSError as exc:
                    if git_failure:
                        problems.append(git_failure)
                    problems.append(f"{worktree}: fallback removal failed: {exc}")
                else:
                    # Git deregistration failed even though the fallback deleted the files: the main repo's
                    # `.git/worktrees/...` metadata is now stale, so this MUST be surfaced to the caller.
                    if git_failure:
                        problems.append(git_failure)
                    if worktree.exists():
                        problems.append(f"{worktree}: worktree still present after cleanup")
            elif git_failure:
                # `git worktree remove` reported failure but the directory is already gone; the repo may
                # still hold stale worktree metadata, so preserve the failure diagnostic.
                problems.append(git_failure)

    # Non-Git native workspaces with hydration or integration snapshots also write a sibling
    # `<work>.baseline` directory next to `worktree`; clean it up under the same safety checks.
    sibling_baseline = _unresolved_abs(worktree.parent / f"{worktree.name}.baseline")
    if (
        sibling_baseline != worktree_root
        and sibling_baseline != project
        and sibling_baseline.is_relative_to(worktree_root)
        and not sibling_baseline.is_relative_to(project)
        and (task_id is None or task_id in sibling_baseline.name)
    ):
        if _has_reparse_component_upto(sibling_baseline, worktree_root):
            problems.append(f"{sibling_baseline}: refused symlink/reparse-point baseline cleanup")
        elif sibling_baseline.is_dir():
            try:
                shutil.rmtree(sibling_baseline)
            except OSError as exc:
                problems.append(f"{sibling_baseline}: baseline removal failed: {exc}")
            else:
                if sibling_baseline.exists():
                    problems.append(f"{sibling_baseline}: baseline still present after cleanup")
    return problems


def _rollback_created_tasks(
    ledger: Ledger,
    created_ids: list[str],
    *,
    run_id: str,
    project_root: Path,
    paths: OhBrosPaths,
    cleanup: Callable[..., bool] = _cleanup_aborted_prepared_task,
    remove_worktree: Callable[..., list[str]] = _remove_created_native_worktree,
) -> list[str]:
    """Roll back ONLY tasks created by this call; return `rollback_incomplete` diagnostics.

    The SQLite row is deleted or explicitly cancelled FIRST (so a concurrent claim can never observe a
    live task with a vanished worktree); only then is its worktree cleaned up. After the conditional
    delete, live state is always re-read instead of trusting a stale pre-delete snapshot.
    """
    problems: list[str] = []
    seen: set[str] = set()
    for task_id in reversed(list(created_ids)):
        if task_id in seen:
            continue
        seen.add(task_id)
        row = ledger.get_task(task_id)
        if row is None:
            continue
        deleted = cleanup(
            ledger, task_id, paths.runs_dir / run_id, runs_root=paths.runs_dir, errors=problems
        )
        remaining = ledger.get_task(task_id)
        if remaining is not None and str(remaining.get("state")) != TaskState.CANCELLED.value:
            try:
                ledger.record_decision(
                    run_id=run_id,
                    task_id=task_id,
                    expected_revision=int(remaining["revision"]),
                    decision=DecisionKind.CANCEL,
                    override_reason="prepare_dag_rollback",
                )
            except (ConflictError, KeyError, TypeError, ValueError) as exc:
                problems.append(f"rollback_incomplete: {task_id}: cancel failed: {exc}")
            remaining = ledger.get_task(task_id)
            if remaining is not None and str(remaining.get("state")) != TaskState.CANCELLED.value:
                problems.append(
                    f"rollback_incomplete: {task_id}: task still active "
                    f"(state={remaining.get('state')})"
                )
        # NEVER delete the worktree of a task that is still active: a concurrent claim may have
        # advanced it to RUNNING and a revision-conflicted cancel must not destroy its files.
        still_active = (
            not deleted
            and remaining is not None
            and str(remaining.get("state")) != TaskState.CANCELLED.value
        )
        if still_active:
            continue
        if not deleted:
            # A concurrent claim can force cancellation instead of the transactional delete.
            try:
                with ledger._tx(immediate=True) as conn:
                    conn.execute("DELETE FROM evidence_delivery WHERE task_id = ?", (task_id,))
            except sqlite3.Error as exc:
                problems.append(f"rollback_incomplete: {task_id}: evidence cleanup failed: {exc}")
        current = remaining if remaining is not None else row
        problems.extend(
            remove_worktree(
                current.get("worktree_path"),
                project_root,
                paths,
                task_id=task_id,
            )
        )
    return problems


def _ensure_replay_triage_snapshot(
    task_row: dict[str, Any],
    stored_brief: TaskBrief,
    *,
    ledger: Ledger,
    project_root: Path,
    policy: RoutingPolicy,
    run_dir: Path,
    write_triage: Callable[..., Path | None] = write_task_triage_snapshot,
) -> None:
    """Verify `triage.json` exists on idempotent replay; write it fail-closed if missing."""
    task_id = str(task_row["task_id"])
    if read_task_triage_snapshot(run_dir, task_id) is not None:
        return
    existing_run = ledger.get_run(str(task_row["run_id"]))
    contract_root = (
        Path(existing_run["project_root"]).expanduser().resolve()
        if existing_run is not None and existing_run.get("project_root")
        else project_root
    )
    triage_root = contract_root if contract_root.is_dir() else None
    contract = load_project_contract(contract_root)
    triage = triage_task_brief(stored_brief, project_root=triage_root, contract=contract)
    risk_static = triage.risk_static
    for ev in ledger.get_risk_ratchet(task_id):
        trig = str(ev.get("trigger_id") or "")
        if trig.startswith(("S", "U")):
            try:
                ev_risk = RiskLevel(str(ev.get("new_risk") or "").strip().lower())
                if _RISK_RANK[ev_risk] > _RISK_RANK[risk_static]:
                    risk_static = ev_risk
            except ValueError:
                pass
    try:
        lane_checks, _ = merge_effective_checks(
            stored_brief.acceptance_criteria,
            contract,
            scope_paths=stored_brief.write_scope,
            include_project_checks=(stored_brief.access == AccessMode.WRITE),
            allow_frozen_path_updates=stored_brief.allow_frozen_path_updates,
        )
        has_checks = any((ac.check or "").strip() for ac in lane_checks)
    except ValueError:
        has_checks = any((ac.check or "").strip() for ac in stored_brief.acceptance_criteria) or bool(
            contract.verification.frozen_checks
        )
    lane_plan = select_lane(
        risk_effective=risk_static,
        brief=stored_brief.model_copy(update={"risk": risk_static}),
        has_checks=has_checks,
        min_lane=policy.min_lane,
    )
    write_triage(
        run_dir,
        task_id,
        {
            "risk_static": risk_static.value,
            "lane": lane_plan.lane.value,
            "has_checks": bool(has_checks),
            "min_lane": policy.min_lane,
            "friction_removed": [f.model_dump(mode="json") for f in lane_plan.friction_removed],
        },
    )


def _fit_prepare_dag_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Shrink verbose plan prose before `cap_mcp_json` so the authoritative `plan_ref` always survives.

    The full plan (including `slice_task_map` and `waves`) is always written to `<run_dir>/dag_plan.json`.
    If even the compact receipt exceeds 4 KiB (e.g. a 120-slice DAG), the large maps are dropped and
    `_truncated` is set, but `plan_ref` is NEVER removed.
    """
    if _json_bytes(payload) <= MCP_MAX_BYTES:
        return payload
    trimmed = dict(payload)
    objective = str(trimmed.get("objective") or "")
    if len(objective) > 240:
        trimmed["objective"] = objective[:237] + "..."
    tasks = trimmed.get("tasks")
    if isinstance(tasks, list):
        compact: list[dict[str, Any]] = []
        for task in tasks:
            if not isinstance(task, dict):
                continue
            item = dict(task)
            goal = str(item.get("goal") or "")
            if len(goal) > 160:
                item["goal"] = goal[:157] + "..."
            compact.append(item)
        trimmed["tasks"] = compact
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    # Keep identity/ordering metadata; maps and plan_ref are the authoritative references.
    identity_fields = ("slice_id", "task_id", *_NATIVE_CREDENTIAL_FIELDS)
    trimmed["tasks"] = [
        {key: value for key, value in task.items() if key in (*identity_fields, "stage", "depends_on")}
        for task in trimmed.get("tasks", [])
        if isinstance(task, dict)
    ]
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    # 4 KiB cap reached: drop the large maps first, always keep the on-disk plan reference.
    trimmed.pop("coalesced_slices", None)
    trimmed["_truncated"] = True
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    trimmed.pop("waves", None)
    trimmed.pop("slice_task_map", None)
    trimmed["plan_ref"] = payload["plan_ref"]
    trimmed["tasks"] = [
        {key: value for key, value in task.items() if key in identity_fields}
        for task in trimmed.get("tasks", [])
        if isinstance(task, dict)
    ]
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    grants = {task["task_id"]: _native_credentials(task) for task in trimmed.pop("tasks") if "lease_token" in task}
    if grants:
        trimmed["native_credentials"] = grants
        if _json_bytes(trimmed) > MCP_MAX_BYTES:
            trimmed.pop("objective", None)
        if _json_bytes(trimmed) > MCP_MAX_BYTES:
            raise ValueError("Native dispatch credentials exceed the MCP receipt budget. Prepare a smaller batch.")
    return trimmed


def _validated_run_id(run_id: Any, paths: OhBrosPaths) -> str:
    """Validate `run_id` and prove `runs_dir / run_id` stays strictly inside `runs_dir`."""
    if not isinstance(run_id, str):
        raise ValueError("Invalid run_id: must be a string.")
    rid = validate_run_id(run_id)
    if not isinstance(rid, str) or not rid:
        rid = run_id
    runs_root = paths.runs_dir.resolve()
    raw_run_dir = paths.runs_dir / rid
    # A symlink/junction such as `runs/A -> runs/B` resolves to a *different* directory whose
    # parent is still `runs_root`; fail closed on BOTH the unresolved reparse point and the
    # resolved basename so the run_id can never alias another run's artifacts.
    if is_reparse_or_symlink(raw_run_dir):
        raise ValueError(
            f"Invalid run_id {run_id!r}: run directory is a symlink/reparse point."
        )
    target = raw_run_dir.resolve()
    if target.parent != runs_root or target.name != rid:
        raise ValueError(f"Invalid run_id {run_id!r}: resolves outside the Oh-Bros runs directory.")
    return rid


_RUN_PREPARE_LOCKS_GUARD = threading.Lock()
_RUN_PREPARE_RLOCKS: dict[str, tuple[threading.RLock, int]] = {}
_RUN_PREPARE_LOCK_DEPTH = threading.local()


@contextmanager
def _run_prepare_lock(run_id: str, paths: OhBrosPaths, *,
                      mutex: Callable[[Path], AbstractContextManager[Any]] = _file_mutex) -> Iterator[None]:
    """Shared reentrant per-run lock serializing `oh_bros_prepare` and `oh_bros_prepare_dag`.

    Combines a process-local per-run `threading.RLock` with a cross-process SQLite `_file_mutex`
    keyed by `prepare-run-<sha256(run_id)>` and tracks per-thread reentrancy depth so nested calls
    on the same thread (including `oh_bros_prepare_dag -> _oh_bros_prepare_impl -> oh_bros_prepare`
    even when `oh_bros_prepare` is monkeypatched) never deadlock, while concurrent threads and
    processes cannot observe or replay a task created by an in-flight/rolling-back DAG batch.
    """
    digest = hashlib.sha256(run_id.encode("utf-8")).hexdigest()
    lock_file = paths.data_dir / "workspace_locks" / f"prepare-run-{digest}.sqlite"
    lock_key = os.path.normcase(str(lock_file.resolve()))
    with _RUN_PREPARE_LOCKS_GUARD:
        entry = _RUN_PREPARE_RLOCKS.get(lock_key)
        if entry is None:
            rlock = threading.RLock()
            _RUN_PREPARE_RLOCKS[lock_key] = (rlock, 1)
        else:
            rlock, waiters = entry
            _RUN_PREPARE_RLOCKS[lock_key] = (rlock, waiters + 1)
    try:
        depths: dict[str, int] | None = getattr(_RUN_PREPARE_LOCK_DEPTH, "counts", None)
        if depths is None:
            depths = {}
            _RUN_PREPARE_LOCK_DEPTH.counts = depths
        with rlock:
            depth = depths.get(lock_key, 0)
            if depth > 0:
                depths[lock_key] = depth + 1
                try:
                    yield
                finally:
                    depths[lock_key] = depth
                return
            with mutex(lock_file):
                depths[lock_key] = 1
                try:
                    yield
                finally:
                    depths.pop(lock_key, None)
    finally:
        with _RUN_PREPARE_LOCKS_GUARD:
            current = _RUN_PREPARE_RLOCKS.get(lock_key)
            if current is not None:
                cur_lock, waiters = current
                if waiters <= 1:
                    _RUN_PREPARE_RLOCKS.pop(lock_key, None)
                else:
                    _RUN_PREPARE_RLOCKS[lock_key] = (cur_lock, waiters - 1)


def _mcp_prepare_span(fn: Callable[..., str]) -> Callable[..., str]:
    return _operation_span(fn, "mcp_prepare")


def _decide_span(fn: Callable[..., str]) -> Callable[..., str]:
    return _operation_span(fn, "decide")


def _operation_span(fn: Callable[..., str], phase: str) -> Callable[..., str]:
    """Best-effort timing inside the request lock, including rejected operations."""
    signature = inspect.signature(fn)

    @wraps(fn)
    def wrapped(*args: Any, **kwargs: Any) -> str:
        bound = signature.bind_partial(*args, **kwargs)
        run_id = str(bound.arguments.get("run_id") or "")
        paths = bound.arguments.get("paths")
        started = time.monotonic()
        task_id = bound.arguments.get("task_id")
        brief = bound.arguments.get("brief")
        span_id: str | None = None
        ledger: Ledger | None = None
        try:
            resolved = paths or resolve_paths()
            ensure_dirs(resolved)
            ledger = Ledger(resolved.db_path)
            record = getattr(ledger, "record_span", None)
            if callable(record) and run_id:
                predecessors = [task_id] if task_id else (brief.depends_on if brief else [])
                latest: dict[str, tuple[float, float, str]] = {}
                if predecessors:
                    wanted = set(predecessors)
                    for row in ledger.list_spans(run_id):
                        tid, end = row["task_id"], row["end_s"]
                        if tid in wanted and end is not None and end <= started:
                            candidate = (end, row["start_s"], row["span_id"])
                            if tid not in latest or candidate > latest[tid]:
                                latest[tid] = candidate
                waits = [latest[tid][2] for tid in dict.fromkeys(predecessors) if tid in latest]
                span_id = str(record(run_id, phase, started, task_id=task_id, waits_on=waits))
        except Exception:
            span_id = None
            ledger = None
        outcome = "ok"
        try:
            result = fn(*args, **kwargs)
            try:
                receipt = json.loads(result)
            except (TypeError, ValueError):
                receipt = None
            if isinstance(receipt, dict):
                if receipt.get("ok") is False:
                    outcome = "error"
                if isinstance(receipt.get("task_id"), str) and receipt["task_id"].strip():
                    task_id = receipt["task_id"]
            return result
        except Exception:
            outcome = "crash"
            raise
        finally:
            if ledger is not None and span_id:
                try:
                    finish = getattr(ledger, "finish_span", None)
                    if callable(finish):
                        finish(span_id, time.monotonic(), outcome=outcome, task_id=task_id)
                except Exception:
                    pass

    return wrapped


def _serialize_run_prepare(fn: Callable[..., str]) -> Callable[..., str]:
    """Serialize all task/DAG preparations and rollbacks for a given `run_id`."""
    signature = inspect.signature(fn)

    @wraps(fn)
    def serialized(*args: Any, **kwargs: Any) -> str:
        if guard := kwargs.get("_guard", _check_recursion_guard)():
            return _err(guard)
        params = signature.bind(*args, **kwargs).arguments
        paths = params.get("paths") or resolve_paths()
        try:
            raw_id = params["run_id"] if "run_id" in params else params["plan"]["run_id"]
            run_id = _validated_run_id(raw_id, paths)
        except (ValueError, TypeError) as exc:
            return _err(str(exc))
        kwargs["paths"] = paths
        mutex = kwargs.get("_mutex", _file_mutex)
        with _run_prepare_lock(run_id, paths, mutex=mutex):
            if "request_id" in params:
                key = hashlib.sha256(f"{run_id}\0{params['request_id']}".encode()).hexdigest()
                with mutex(paths.data_dir / "workspace_locks" / f"request-{key}.sqlite"):
                    return fn(*args, **kwargs)
            return fn(*args, **kwargs)

    return serialized



def _serialize_task_mutation(
    fn: Callable[..., str], *,
    guard: Callable[[], str | None] | None = _check_recursion_guard,
    get_paths: Callable[[], OhBrosPaths] = resolve_paths,
    mutex: Callable[[Path], AbstractContextManager[Any]] = _file_mutex,
) -> Callable[..., str]:
    """Serialize filesystem verification and publication with other decisions for this request."""
    signature = inspect.signature(fn)

    @wraps(fn)
    def serialized(*args: Any, **kwargs: Any) -> str:
        check = kwargs.get("_guard", guard)
        if check is not None and (error := check()):
            return _err(error)
        params = signature.bind(*args, **kwargs).arguments
        paths = params.get("paths") or kwargs.get("_resolve_paths", get_paths)()
        if "paths" in signature.parameters:
            kwargs["paths"] = paths
        try:
            run_id = _validated_run_id(params["run_id"], paths)
        except (ValueError, TypeError) as exc:
            return _err(str(exc))
        request_id = params.get("request_id")
        if "task_id" in params:
            row = Ledger(paths.db_path).get_task(params["task_id"])
            if not row or row["run_id"] != run_id:
                return fn(*args, **kwargs)  # Preserve argument validation for unknown tasks.
            request_id = row["request_id"]
        key = hashlib.sha256(f"{run_id}\0{request_id}".encode()).hexdigest()
        request_mutex = kwargs.get("_mutex", mutex)
        with request_mutex(paths.data_dir / "workspace_locks" / f"request-{key}.sqlite"):
            return fn(*args, **kwargs)

    return serialized


def _cap_dispatch_receipt(
    response: dict[str, Any], *, cap: Callable[[dict[str, Any]], str] = cap_mcp_json,
) -> str:
    serialized = cap(response)
    if "lease_token" in response and "lease_token" not in json.loads(serialized):
        # A large risk/route projection must never truncate the only copy of the dispatch grant.
        return cap({k: v for k, v in response.items() if k in (
            "ok", "run_id", "task_id", "created", "decision", "state", "revision", "agent", "executor",
            "exec_command", "worktree_path", "integration_seq", "state_digest", "native_invocation_hint", "lease_token", "expected_attempt",
            "expected_revision", "stale_base_warning", "view_kind", "view_id", "delivery_id", "pack_sha256",
            "spec_redacted",
        )})
    return serialized


# Bounded in-process TTL cache for `DiscoveryEngine.discover(mode="quick")` inside `oh_bros_prepare` so
# back-to-back prepares skip redundant binary/auth scans. Keyed by ledger path (+ custom agent catalog
# stamp); invalidated on `oh_bros_discover(refresh=True)` / `reset_breaker` and on every `oh_bros_decide`.
_QUICK_DISCOVERY_TTL_S = 30.0
_QUICK_DISCOVERY_MAX_ENTRIES = 16
_quick_discovery_lock = threading.Lock()
_QUICK_DISCOVERY_CACHE: dict[str, tuple[float, list[AgentRecord]]] = {}
_DISCOVERY_CACHE_GEN: int = 0

# Short read-only TTL caches for `oh_bros_prepare`
# Back-to-back prepares only need a cheap stat-stamp to prove HEAD/contract did not change. Every
# cache key also binds `id(<source function>)` so a pytest monkeypatch (or any runtime shim) can
# never be shadowed by an entry produced by the original function.
_GIT_REPO_CACHE_TTL_S = 3.0
_GIT_REPO_CACHE_MAX_ENTRIES = 64
_git_repo_cache_lock = threading.Lock()
_git_repo_cache: dict[
    tuple[int, str, str | None], tuple[float, tuple[bool, Path | None, str | None]]
] = {}

_CONTRACT_CACHE_TTL_S = 3.0
_CONTRACT_CACHE_MAX_ENTRIES = 64
_contract_cache_lock = threading.Lock()
_contract_cache: dict[tuple[int, str, str], tuple[float, ProjectContract]] = {}

_P4_REPO_CACHE_TTL_S = 3.0
_P4_REPO_CACHE_MAX_ENTRIES = 64
_p4_repo_cache_lock = threading.Lock()
_p4_repo_cache: dict[
    tuple[int, str, str], tuple[float, tuple[bool, Path | None, str | None]]
] = {}
_P4_ENV_KEYS = ("P4CLIENT", "P4PORT", "P4CONFIG", "P4USER", "P4CHARSET", "P4IGNORE")


def _git_head_stamp(project_root: Path) -> str | None:
    """Cheap HEAD identity: `.git/HEAD` stat plus its `ref: ...` file stat for normal repos.

    A commit/checkout rewrites either HEAD itself (branch switch / detached checkout) or the ref
    file, so the stamp changes without running `git`. A `.git` file (linked worktree) or a missing
    repository cannot be stamped cheaply: return `None` and let the 3s TTL bound staleness.
    """
    git_dir = project_root / ".git"
    if not git_dir.is_dir():
        return None
    head_path = git_dir / "HEAD"
    try:
        head_stat = os.stat(head_path)
    except OSError:
        return None
    stamp = f"{head_stat.st_mtime_ns}:{head_stat.st_size}"
    try:
        raw = head_path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return stamp
    if not raw.startswith("ref:"):
        return stamp
    ref = raw.split(":", 1)[1].strip()
    parts = [part for part in ref.split("/") if part]
    if not parts or any(part in (".", "..") for part in parts):
        return f"{stamp}|invalid-ref"
    try:
        ref_stat = os.stat(git_dir.joinpath(*parts))
    except OSError:
        return f"{stamp}|ref-absent"
    return f"{stamp}|{ref_stat.st_mtime_ns}:{ref_stat.st_size}"


def _contract_file_stamp(contract_root: Path) -> str:
    """Stat stamp for both accepted contract filenames; an edit changes mtime and/or size."""
    parts: list[str] = []
    for name in (".oh-bros.yaml", ".oh-bros.yml"):
        try:
            st = os.stat(contract_root / name)
        except OSError:
            parts.append(f"{name}=absent")
        else:
            parts.append(f"{name}={st.st_mtime_ns}:{st.st_size}")
    return "|".join(parts)


def _detect_git_repo_cached(
    project_root: Path, *, detect: Callable[[Path], tuple[bool, Path | None, str | None]] = detect_git_repo,
) -> tuple[bool, Path | None, str | None]:
    """3s TTL wrapper around `detect_git_repo`, invalidated immediately by any HEAD move."""
    norm_root = str(_unresolved_abs(project_root))
    key = (id(detect), norm_root, _git_head_stamp(project_root))
    now = time.monotonic()
    with _git_repo_cache_lock:
        hit = _git_repo_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _GIT_REPO_CACHE_TTL_S:
            return hit[1]
    value = detect(project_root)
    with _git_repo_cache_lock:
        if len(_git_repo_cache) >= _GIT_REPO_CACHE_MAX_ENTRIES:
            _git_repo_cache.clear()
        _git_repo_cache[key] = (now, value)
    return value


def _load_project_contract_cached(
    contract_root: Path, *, load: Callable[[Path], ProjectContract] = load_project_contract,
) -> ProjectContract:
    """3s TTL wrapper around `load_project_contract`; callers always receive a deep copy."""
    norm_root = str(_unresolved_abs(contract_root))
    key = (id(load), norm_root, _contract_file_stamp(contract_root))
    now = time.monotonic()
    with _contract_cache_lock:
        hit = _contract_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _CONTRACT_CACHE_TTL_S:
            return hit[1].model_copy(deep=True)
    value = load(contract_root)
    with _contract_cache_lock:
        if len(_contract_cache) >= _CONTRACT_CACHE_MAX_ENTRIES:
            _contract_cache.clear()
        _contract_cache[key] = (now, value)
    return value.model_copy(deep=True)


def _p4_config_stamp(project_root: Path) -> str:
    """Cheap identity for P4 env + nearby `.p4config` files; any change busts the 3s cache."""
    parts = [f"{key}={os.environ.get(key, '')}" for key in _P4_ENV_KEYS]
    names = [".p4config", "p4config.txt", ".p4ignore", ".p4settings"]
    cfg = (os.environ.get("P4CONFIG") or "").strip()
    if cfg and cfg not in names:
        names.append(cfg)
    try:
        cur = Path(os.path.abspath(str(project_root)))
    except OSError:
        cur = project_root
    seen: set[str] = set()
    for _ in range(8):
        key = os.path.normcase(str(cur))
        if key in seen:
            break
        seen.add(key)
        for name in names:
            try:
                st = os.stat(cur / name)
            except OSError:
                parts.append(f"{key}/{name}=absent")
            else:
                parts.append(f"{key}/{name}={st.st_mtime_ns}:{st.st_size}")
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return "|".join(parts)


def _detect_p4_repo_cached(
    project_root: Path, *, detect: Callable[[Path], tuple[bool, Path | None, str | None]] = detect_p4_repo,
) -> tuple[bool, Path | None, str | None]:
    """3s TTL wrapper around `detect_p4_repo`, invalidated by `.p4config` / P4 env changes."""
    norm_root = str(_unresolved_abs(project_root))
    key = (id(detect), norm_root, _p4_config_stamp(project_root))
    now = time.monotonic()
    with _p4_repo_cache_lock:
        hit = _p4_repo_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _P4_REPO_CACHE_TTL_S:
            return hit[1]
    value = detect(project_root)
    with _p4_repo_cache_lock:
        if len(_p4_repo_cache) >= _P4_REPO_CACHE_MAX_ENTRIES:
            _p4_repo_cache.clear()
        _p4_repo_cache[key] = (now, value)
    return value


def _clear_prepare_caches() -> None:
    """Drop the short-lived prepare caches (tests and explicit invalidation hooks)."""
    with _git_repo_cache_lock:
        _git_repo_cache.clear()
    with _p4_repo_cache_lock:
        _p4_repo_cache.clear()
    with _contract_cache_lock:
        _contract_cache.clear()


def _quick_discovery_cache_key(paths: OhBrosPaths) -> str:
    try:
        st = os.stat(paths.config_dir / "custom_agents.yaml")
        stamp = f"{st.st_mtime_ns}:{st.st_size}"
    except OSError:
        stamp = "absent"
    return f"{paths.db_path}|{stamp}|{quick_credential_cache_digest(paths)}"


def _quick_discovery_cached(
    ledger: Ledger, paths: OhBrosPaths, *, engine: type[DiscoveryEngine] = DiscoveryEngine,
) -> list[AgentRecord]:
    key = _quick_discovery_cache_key(paths)
    now = time.monotonic()
    with _quick_discovery_lock:
        hit = _QUICK_DISCOVERY_CACHE.get(key)
        if hit is not None and 0 <= now - hit[0] < _QUICK_DISCOVERY_TTL_S:
            return list(hit[1])
        gen = _DISCOVERY_CACHE_GEN
    records = engine(ledger, paths=paths).discover(mode="quick")
    with _quick_discovery_lock:
        if _DISCOVERY_CACHE_GEN == gen:
            if len(_QUICK_DISCOVERY_CACHE) >= _QUICK_DISCOVERY_MAX_ENTRIES:
                _QUICK_DISCOVERY_CACHE.clear()
            _QUICK_DISCOVERY_CACHE[key] = (now, list(records))
    return records


def invalidate_quick_discovery_cache() -> None:
    global _DISCOVERY_CACHE_GEN
    _clear_prepare_caches()
    with _quick_discovery_lock:
        _DISCOVERY_CACHE_GEN += 1
        _QUICK_DISCOVERY_CACHE.clear()


def _resolve_run_project_root(run_row: dict[str, Any] | None) -> Path | None:
    if run_row is None:
        return None
    raw = run_row.get("project_root")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        resolved = Path(raw).expanduser().resolve()
    except (OSError, RuntimeError, ValueError):
        return None
    return resolved if resolved.is_dir() else None


def _escalate(tier: str) -> str:
    if _router_escalate_tier is not None:
        try:
            return str(ModelTier(_router_escalate_tier(tier)).value)
        except (ValueError, TypeError, KeyError):
            pass
    return _ESCALATION_LADDER.get(tier, ModelTier.FLAGSHIP.value)


def _infer_tier_from_slug(slug: str | None, paths: OhBrosPaths) -> str | None:
    if not slug or _classify_model_tier is None:
        return None
    try:
        prefs = load_yaml_file(paths.config_dir / "preferences.yaml")
        tier, _src = _classify_model_tier(slug, preferences=prefs)
        return _normalize_tier(tier)
    except Exception:  # inference is best-effort
        return None


def _exact_model_option(agent: AgentRecord, model: str | None, channel: str | None) -> ModelOption | None:
    """Strictly match `model` slug against `agent.model_options` without falling back to another model."""
    if not model:
        return None
    options = list(agent.model_options or [])
    if channel is not None:
        for opt in options:
            if opt.slug == model and opt.provider_channel == channel:
                return opt
    for opt in options:
        if opt.slug == model:
            return opt
    return None


def _parse_enum(enum_cls: Any, value: Any, field_name: str) -> tuple[Any, str | None]:
    try:
        return enum_cls(str(value).strip().lower() if isinstance(value, str) else value), None
    except ValueError:
        allowed = ", ".join(m.value for m in enum_cls)
        return None, f"Invalid {field_name} '{value}'. Allowed: {allowed}."


def _channel_breaker_keys(agent: AgentRecord, opt: ModelOption) -> list[str]:
    """Compute the channel breaker key(s) of an option across both known key layouts."""
    fn = getattr(_cb, "channel_breaker_key", None)
    if fn is None:
        return []
    keys: list[str] = []
    try:
        n_params = len(inspect.signature(fn).parameters)
    except (TypeError, ValueError):
        n_params = 1
    try:
        if n_params >= 2:
            keys.append(str(fn(agent.agent_id, opt.provider_channel, opt.account_fingerprint)))
        else:
            resolve = getattr(_cb, "resolve_channel_key", None)
            if resolve is not None:
                channel_key = resolve(opt.provider or agent.vendor, opt.account_fingerprint, opt.provider_channel)
            else:
                channel_key = opt.provider_channel
            keys.append(str(fn(channel_key)))
    except Exception:  # health index is advisory
        pass
    return keys


def _agent_options(r: AgentRecord) -> list[ModelOption]:
    if r.model_options:
        return list(r.model_options)
    if r.default_model or r.models:
        slug = r.default_model or r.models[0]
        return [
            ModelOption(
                slug=slug,
                provider=r.vendor,
                provider_channel=r.provider_channel,
                account_fingerprint=r.account_fingerprint,
                family=r.family,
            )
        ]
    return []


def routable_options(router: Router | None, r: AgentRecord, prefs: dict[str, Any]) -> list[ModelOption]:
    """Options with router-normalized `provider_channel` keys (exactly what `oh_bros_prepare` accepts)."""
    normalize = getattr(router, "_options", None) if router is not None else None
    if callable(normalize):
        try:
            opts = normalize(r, prefs)
            if isinstance(opts, list) and all(isinstance(o, ModelOption) for o in opts):
                return opts
        except Exception:  # fall back to raw catalog
            pass
    return _agent_options(r)


def channel_health(
    r: AgentRecord, open_keys: set[str], options: list[ModelOption], *, usable: bool,
) -> dict[str, str]:
    """`{provider_channel: ok|open|nocred|down}` for every channel an agent exposes."""
    grouped: dict[str, list[ModelOption]] = {}
    for opt in options:
        grouped.setdefault(opt.provider_channel or "default", []).append(opt)
    if not grouped:
        grouped[r.provider_channel or "default"] = []
    out: dict[str, str] = {}
    for channel, opts in grouped.items():
        if not opts and (r.agent_id == "antigravity" or r.adapter == "antigravity"):
            if (_cb.channel_breaker_key(channel) in open_keys
                    or _cb.account_breaker_key(r.vendor, r.account_fingerprint) in open_keys):
                out[channel] = "open"
            elif r.auth_state in (AuthState.REQUIRED, AuthState.FAILED):
                out[channel] = "nocred"
            else:
                out[channel] = "down"
            continue
        if not usable:
            out[channel] = "down"
            continue
        if opts and any(k in open_keys for opt in opts for k in _channel_breaker_keys(r, opt)):
            out[channel] = "open"
            continue
        if opts and all(o.credential in (CredentialStatus.MISSING, CredentialStatus.INVALID) for o in opts):
            out[channel] = "nocred"
            continue
        out[channel] = "ok"
    return out


def compact_probe(probe: ModeProbeResult) -> str:
    if probe.passed:
        return "ok/unconf" if probe.sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else "ok"
    if probe.shell_passed is False:
        return "shell_broken"
    reason = (probe.reason or "").partition(":")[0]
    return f"broken:{reason}" if reason in FailureKind else "broken:probe"


def _discover(ledger: Ledger, paths: OhBrosPaths) -> list[AgentRecord]:
    return DiscoveryEngine(ledger, paths=paths).discover(mode="quick")


@dataclass(frozen=True)
class PrepareServices:
    """Entry-specific caches, targeted review packaging and dispatch receipt formatting."""
    detect_git: Callable[[Path], tuple[bool, Path | None, str | None]] = detect_git_repo
    detect_p4: Callable[[Path], tuple[bool, Path | None, str | None]] = detect_p4_repo
    contract: Callable[[Path], ProjectContract] = load_project_contract
    discover: Callable[[Ledger, OhBrosPaths], list[AgentRecord]] = _discover
    review: Callable[..., str | tuple[TaskBrief, dict[str, Any]]] | None = None
    triage: Callable[..., Any] = triage_task_brief
    write_triage: Callable[..., Path | None] = write_task_triage_snapshot
    native_workspace: Callable[..., Any] = prepare_native_write_workspace
    cleanup: Callable[..., bool] = _cleanup_aborted_prepared_task
    same_volume: Callable[[Path, Path], bool] = _same_volume
    cap_receipt: Callable[[dict[str, Any]], str] = _cap_dispatch_receipt


@_serialize_run_prepare
@_mcp_prepare_span
def prepare_task_operation(
    run_id: str, request_id: str, project_root: str, brief: TaskBrief, *, run_objective: str = "",
    review_mode: str = "auto", allow_deferred_integration: bool = False,
    allow_frozen_path_updates: list[str] | None = None, tool_budget_mode: str | None = None,
    paths: OhBrosPaths | None = None, services: PrepareServices = PrepareServices(),
    _guard: Callable[[], str | None] = _check_recursion_guard,
    _mutex: Callable[[Path], AbstractContextManager[Any]] = _file_mutex,
) -> str:
    """Prepare a validated brief, including idempotent replay and native dispatch grants."""
    assert paths is not None
    if tool_budget_mode is not None or allow_frozen_path_updates is not None:
        if tool_budget_mode is not None and tool_budget_mode not in _TOOL_BUDGET_MODES:
            return _err(_INVALID_BUDGET_MODE)
        data = brief.model_dump()
        if tool_budget_mode is not None:
            data["tool_budget_mode"] = tool_budget_mode
        if allow_frozen_path_updates is not None:
            data["allow_frozen_path_updates"] = allow_frozen_path_updates
        try:
            brief = TaskBrief.model_validate(data)
        except ValidationError as exc:
            return _err(f"Invalid task brief: {exc}")
    if brief.allow_frozen_path_updates and not (brief.override_reason or "").strip():
        return _err("override_reason is required for allow_frozen_path_updates.")
    role_enum, access_enum = brief.role, brief.access
    review_target, tier_value = brief.review_target, brief.tier
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    existing = ledger.find_task_by_request(run_id, request_id)
    policy, _, policy_err = load_routing_policy_safe(paths)
    if existing is None and policy_err:
        return _err(policy_err)

    try:
        proj = Path(project_root).expanduser().resolve()
    except (OSError, RuntimeError, ValueError) as exc:
        return _err(f"Invalid project_root: {exc}")
    is_git, git_toplevel, base_commit = (False, None, None) if existing else services.detect_git(proj)
    is_p4 = False
    client_root = None
    if existing is None and not is_git:
        try:
            is_p4, client_root, _ = services.detect_p4(proj)
        except Exception:
            is_p4 = False

    blind_pack_ref: str | None = None

    try:
        stored = TaskBrief.model_validate_json(existing["brief_json"]) if existing else None
    except ValidationError as exc:
        return _err(f"Invalid stored brief: {exc}")
    if stored and role_enum == TaskRole.VERIFY_REVIEW and review_target:
        brief = brief.model_copy(update={
            "upstream_refs": list(stored.upstream_refs),
            "exclude_families": list(dict.fromkeys([*stored.exclude_families, *brief.exclude_families])),
        })

    if existing and stored:
        if (
            existing["revision"] == 1
            and stored.idempotency_view() != brief.idempotency_view()
        ) or _spec_view(stored) != _spec_view(brief):
            return _err(f"Idempotency conflict: request_id '{request_id}' already exists with a different brief.")
        # A replay is only valid when the caller is in the SAME project the run is bound to.
        # Project B replaying Project A's `(run_id, request_id)` must never receive A's task ID
        # or worktree (which would let B's worker edit A's isolated workspace).
        bound_run = ledger.get_run(run_id)
        if bound_run is not None:
            try:
                bound_root = normalize_project_root(str(bound_run["project_root"]))
                requested_root = normalize_project_root(str(proj))
            except (OSError, RuntimeError, TypeError, ValueError) as exc:
                return _err(f"project_root_mismatch: {exc}")
            if bound_root != requested_root:
                return _err(
                    f"project_root_mismatch: run '{run_id}' is bound to "
                    f"{bound_run['project_root']!r}, not {project_root!r}."
                )
        if (existing["agent_id"] == "native:self" and stored.access == AccessMode.WRITE
                and existing["prompt_path"] and not existing["worktree_path"]):
            return _err("Native workspace preparation is incomplete; use continue to retry.",
                        task_id=existing["task_id"], revision=existing["revision"])
        try:
            _ensure_replay_triage_snapshot(
                existing,
                stored,
                ledger=ledger,
                project_root=proj,
                policy=policy,
                run_dir=paths.runs_dir / run_id,
                write_triage=services.write_triage,
            )
        except OSError as exc:
            return _err(
                f"Failed to persist task triage snapshot: {exc}",
                task_id=existing["task_id"],
                revision=existing["revision"],
            )
        existing_receipt = _replay_dispatch_receipt(existing, stored, bound_run, ledger=ledger, paths=paths)
        if isinstance(existing_receipt, str):
            return existing_receipt
        existing_receipt.update(
            compute_task_risk_meta(
                existing,
                ledger=ledger,
                project_root=proj if proj.is_dir() else None,
                min_lane=policy.min_lane,
                run_dir=paths.runs_dir / run_id,
            )
        )
        return cap_mcp_json(existing_receipt)

    if brief.stage_round is not None:
        try:
            host_state = load_host_state_readonly(paths.runs_dir / run_id)
        except ValueError as exc:
            return _err(f"invalid_host_state: {exc}")
        if host_state is not None:
            if host_state.run_id != run_id:
                return _err("invalid_host_state: host state run_id mismatch")
            if brief.stage_round > host_state.max_rounds:
                return _err(f"round_cap_exceeded: stage_round {brief.stage_round} exceeds {host_state.max_rounds}")
            if host_state.status == "finalized":
                return _err("host_state_finalized: cannot prepare another round")

    safety_override = (brief.safety_override_reason or "").strip()

    # Gate 1 (after idempotency): same-run write_scope overlap check (preserves write_scope_conflict precedence)
    if brief.access == AccessMode.WRITE:
        if pre_conflicts := _same_run_scope_conflicts(ledger, run_id, brief):
            return cap_mcp_json({
                "ok": False, "error": "write_scope_conflict",
                "message": f"write_scope overlaps active write task(s) without `depends_on`: {pre_conflicts}"[:600],
                "conflicts": _shorten(pre_conflicts, 160),
            })

    # Gate 2: normalized whole-repo write_scope ban (safety_override_reason only; routing override_reason never bypasses)
    if brief.access == AccessMode.WRITE and not safety_override and _has_invalid_write_scope(brief.write_scope):
        return _err("invalid_write_scope", detail="Write tasks require a scoped non-empty write_scope.")

    existing_run = ledger.get_run(run_id)
    desired_run_objective = str(run_objective or "").strip() or brief.goal
    # Never mutate runs.objective before project-root ownership and every prepare gate has passed:
    # a rejected prepare must leave the run row byte-for-byte untouched. The blank-objective
    # backfill happens only after `ledger.prepare_task` succeeds.
    contract_root = (
        Path(existing_run["project_root"]).expanduser().resolve()
        if existing_run is not None and existing_run.get("project_root")
        else proj
    )
    contract = services.contract(contract_root)

    # A matching project check can supply a missing mode during the merge.
    if access_enum == AccessMode.WRITE and normalize_task_profile(brief.task_profile) in {"bugfix", "refactor"}:
        missing = [ac.id for ac in brief.acceptance_criteria if (ac.check or "").strip() and ac.mode is None]
        if missing:
            return _err(
                "missing_check_mode",
                check_ids=missing,
                detail=(
                    f"Bugfix and refactor write tasks require an explicit mode for checks {', '.join(missing)}. "
                    "Choose red_to_green, must_pass, expect_red, or no_regression."
                ),
            )

    # A safety override can waive required checks, but never implicitly unfreeze tests.
    try:
        lane_checks, inherited = merge_effective_checks(
            brief.acceptance_criteria, contract, scope_paths=brief.write_scope,
            include_project_checks=access_enum == AccessMode.WRITE,
            allow_frozen_path_updates=brief.allow_frozen_path_updates,
        )
    except ValueError as exc:
        return _err(str(exc))
    has_effective_checks = any((ac.check or "").strip() for ac in lane_checks)
    if access_enum == AccessMode.WRITE:
        conflicts = find_frozen_scope_conflicts(
            brief.write_scope, [*brief.frozen_paths, *inherited], allowed_updates=brief.allow_frozen_path_updates,
        )
        if conflicts:
            return _err(
                "frozen_path_scope_conflict", conflicting_paths=conflicts,
                detail="write_scope overlaps frozen_paths (including inherited project checks). "
                       "Remove the frozen test file from write_scope or explicitly pass "
                       "allow_frozen_path_updates=[...] with an override_reason.",
            )
        req_policy = contract.verification.require_checks
        if not safety_override and not has_effective_checks and (
            req_policy == "all" or (
                req_policy == "medium_high" and brief.risk in (RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
            )
        ):
            return _err(
                "missing_verification_checks",
                detail=(
                    "Write tasks require at least one executable verification check. "
                    "Put the executable command in `check` on an acceptance_criteria item "
                    "with keys `id`, `text`, `check`, `mode`, `kind`."
                ),
                expected_item_schema=EXPECTED_AC_ITEM_SCHEMA,
            )

    # Reuse the entry's cached probes. The ledger resolves isolation bindings inside the write transaction.
    detected_root = (git_toplevel if is_git else client_root if is_p4 else None) or proj
    review_info: dict[str, Any] = {}
    if role_enum == TaskRole.VERIFY_REVIEW and review_target:
        if parse_competing_group_target(review_target) is not None and brief.files:
            return _err("Competing-group judges require an anonymous arena view. Omit files and prepare again.")
        if services.review is None:
            return _err("Targeted review preparation requires a review pack provider.")
        reviewed = services.review(run_id, review_target, brief, contract_root, contract, ledger, paths,
                                   existing_run, base_commit, proj, review_mode, allow_deferred_integration,
                                   detected_root=detected_root)
        if isinstance(reviewed, str):
            return reviewed
        brief, review_info = reviewed
        blind_pack_ref = review_info["blind_review_pack"]
        if parse_competing_group_target(review_target) is not None and "spec_redacted" not in review_info:
            review_info["spec_redacted"] = pack_spec_redacted(
                blind_pack_ref, run_dir=paths.runs_dir / run_id,
                objective=str((ledger.get_run(run_id) or {}).get("objective") or ""),
            )

    # Phase 2 static pre-triage (S1-S7) & decoupled process-lane selection
    triage_root = contract_root if contract_root.is_dir() else None
    triage = services.triage(brief, project_root=triage_root, contract=contract)
    risk_effective = triage.risk_static
    if brief.risk == RiskLevel.CRITICAL or risk_effective == RiskLevel.CRITICAL:
        if tier_value is not None and tier_value not in ("auto", ModelTier.FLAGSHIP.value):
            return _err(
                f"RiskLevel.CRITICAL cannot be downgraded to tier '{tier_value}'; "
                "flagship tier with xhigh effort is strictly required."
            )
        if (
            brief.effort is not None
            and brief.effort.strip().lower() not in ("", "default")
            and EFFORT_RANK.get(brief.effort.strip().lower(), -1) < EFFORT_RANK["xhigh"]
        ):
            return _err(
                f"RiskLevel.CRITICAL cannot be downgraded to effort '{brief.effort}'; "
                "flagship tier with xhigh effort is strictly required."
            )

    routed_brief = brief.model_copy(update={"risk": risk_effective})
    lane_plan = select_lane(
        risk_effective=risk_effective,
        brief=routed_brief,
        has_checks=has_effective_checks,
        min_lane=policy.min_lane,
    )

    agents = services.discover(ledger, paths)
    decision = Router(ledger, paths=paths).route(routed_brief, agents)
    if decision.selected_agent is None:
        return _err(
            _route_failure(decision, routed_brief, "No eligible agent available."),
            filtered_out=_shorten(dict(list((decision.filtered_out or {}).items())[:8]), 100),
        )

    chosen = decision.selected_agent
    if chosen.agent_id == "native:self" and brief.access == AccessMode.READ_ONLY:
        return _err("Read-only tasks cannot be assigned to native:self (inherits write/shell tools).")
    meta = _route_meta(decision)
    if brief.risk == RiskLevel.CRITICAL or risk_effective == RiskLevel.CRITICAL:
        if error := _critical_route_error(chosen, decision.selected_model, decision.selected_effort, meta, policy):
            return _err(error)

    if existing_run is not None:
        snap_is_git, _, snap_head = services.detect_git(contract_root)
        stored_base = existing_run.get("base_commit")
        snap_base: str | None = str(stored_base) if stored_base else snap_head
    else:
        snap_is_git, snap_base = is_git, base_commit

    skip_snapshot_preflight = bool(
        role_enum == TaskRole.VERIFY_REVIEW and review_target == "workspace_diff"
    ) or bool(is_p4 and review_target == "workspace_diff")
    if (
        not skip_snapshot_preflight
        and not (snap_is_git and snap_base)
        and access_enum == AccessMode.WRITE
    ):
        snap_contract = services.contract(contract_root)
        has_baseline = (paths.runs_dir / run_id / "baseline_snapshot").is_dir()
        wt_copies = 1 if chosen.agent_id == "native:self" else 2
        try:
            wt_root = resolve_worktree_root(contract_root, paths=paths)
            if services.same_volume(paths.runs_dir, wt_root):
                preflight_snapshot_budget(
                    contract_root,
                    wt_root,
                    extra_excludes=snap_contract.snapshot_exclude,
                    max_bytes=snap_contract.max_snapshot_bytes,
                    max_files=snap_contract.max_snapshot_files,
                    copies=(0 if has_baseline else 1) + wt_copies,
                )
            else:
                if not has_baseline:
                    preflight_snapshot_budget(
                        contract_root,
                        paths.runs_dir,
                        extra_excludes=snap_contract.snapshot_exclude,
                        max_bytes=snap_contract.max_snapshot_bytes,
                        max_files=snap_contract.max_snapshot_files,
                        copies=1,
                    )
                preflight_snapshot_budget(
                    contract_root,
                    wt_root,
                    extra_excludes=snap_contract.snapshot_exclude,
                    max_bytes=snap_contract.max_snapshot_bytes,
                    max_files=snap_contract.max_snapshot_files,
                    copies=wt_copies,
                )
        except WorkspaceSnapshotError as exc:
            return _err(str(exc))

    stale_base_warning = None
    uses_run_base = access_enum == AccessMode.WRITE or (
        role_enum in (TaskRole.EXPLORE, TaskRole.DESIGN) and not review_target
    )
    if (uses_run_base and not brief.depends_on and existing_run
            and existing_run.get("base_commit") and existing_run.get("integration_branch")):
        integrated = [t["task_id"] for t in ledger.list_tasks(run_id)
                      if t.get("integrated") and t.get("access") != AccessMode.READ_ONLY]
        if integrated:
            # Tasks are listed in creation order, which can differ from the merge sequence.
            latest = next((entry["task_id"] for entry in reversed(ledger.list_integrations(run_id))
                           if entry["status"] == "merged" and entry["task_id"] in integrated), integrated[-1])
            stale_base_warning = (
                f"Run already has {len(integrated)} integrated task(s) on {existing_run['integration_branch']} "
                f"(latest: {latest}). Because depends_on was omitted, this task starts from base_commit "
                f"{existing_run['base_commit'][:12]} instead of the integration tip. "
                f"Pass depends_on=['{latest}'] to build on the integration tip."
            )

    cross_run_warnings: list[Any] = []
    if access_enum == AccessMode.WRITE and hasattr(ledger, "find_cross_run_scope_overlaps"):
        try:
            cross_run_warnings = list(
                ledger.find_cross_run_scope_overlaps(
                    run_id=run_id, project_root=proj, write_scope=brief.write_scope
                )
            )
        except Exception:  # warnings must never block isolated preparation
            cross_run_warnings = []

    dirty_workspace_warning: str | None = None
    if is_git and git_toplevel is not None and review_target != "workspace_diff":
        try:
            st = _run_git(git_toplevel, ["--no-optional-locks", "status", "--porcelain=v1", "--untracked-files=normal"])
            dirty_lines = [line for line in (st.stdout or "").splitlines() if line.strip()]
            if dirty_lines:
                dirty_workspace_warning = (
                    f"Main Git workspace has {len(dirty_lines)} uncommitted change(s); "
                    "isolated worktrees branch from HEAD and will not include uncommitted edits."
                )
        except Exception:
            dirty_workspace_warning = None

    brief = brief.model_copy(update={"prepared_adapter": chosen.adapter or chosen.agent_id})
    try:
        task_row, created_new = ledger.prepare_task(
            run_id=run_id,
            request_id=request_id,
            project_root=str(proj),
            brief=brief,
            agent_id=chosen.agent_id,
            family=meta["family"] or chosen.family,
            model=decision.selected_model,
            effort=decision.selected_effort,
            base_commit=base_commit,
            **_supported_kwargs(
                ledger.prepare_task,
                agent_family=chosen.family,
                logical_workspace_root=resolve_logical_workspace_root(proj, detected_root=detected_root),
                objective=desired_run_objective,
                provider=meta["provider"],
                provider_channel=meta["channel"],
                account_fingerprint=meta["account"],
                tier=meta["tier"],
                _native_tasks_dir=(paths.runs_dir / run_id / "tasks" if (
                    (chosen.agent_id == "native:self" and access_enum == AccessMode.WRITE)
                    or (chosen.agent_id.startswith("native:") and is_arena_review(brief))
                ) else None),
            ),
        )
    except ScopeConflictError as exc:
        return cap_mcp_json(
            {
                "ok": False,
                "error": "write_scope_conflict",
                "message": str(exc)[:600],
                "conflicts": _shorten(exc.conflicts, 160),
            }
        )
    except (ConflictError, ValueError, KeyError) as exc:
        return _err(str(exc))

    if desired_run_objective:
        # Post-gate/post-commit best-effort backfill: an existing run row -- or a `workspace_diff`
        # run row created by the pre-gate above -- can still carry a blank objective because
        # `prepare_task` only seeds a brand-new run. `set_run_objective` preserves a non-empty
        # objective, so this can never overwrite a run-level goal.
        try:
            ledger.set_run_objective(run_id, desired_run_objective)
        except (KeyError, TypeError, ValueError, sqlite3.Error):
            pass

    if not created_new:
        stored_brief = TaskBrief.model_validate_json(task_row["brief_json"])
        try:
            _ensure_replay_triage_snapshot(
                task_row,
                stored_brief,
                ledger=ledger,
                project_root=proj,
                policy=policy,
                run_dir=paths.runs_dir / run_id,
                write_triage=services.write_triage,
            )
        except OSError as exc:
            return _err(
                f"Failed to persist task triage snapshot: {exc}",
                task_id=task_row["task_id"],
                revision=task_row["revision"],
            )
        replay_receipt = _replay_dispatch_receipt(
            task_row, stored_brief, ledger.get_run(run_id), ledger=ledger, paths=paths,
        )
        if isinstance(replay_receipt, str):
            return replay_receipt
        replay_receipt.update(
            compute_task_risk_meta(
                task_row,
                ledger=ledger,
                project_root=triage_root,
                contract=contract,
                min_lane=policy.min_lane,
                run_dir=paths.runs_dir / run_id,
            )
        )
        return cap_mcp_json(replay_receipt)

    try:
        running_risk = triage.caller_risk
        for sig in sorted(
            (s for s in triage.signals if _RISK_RANK[s.risk] > _RISK_RANK[triage.caller_risk]),
            key=lambda s: _RISK_RANK[s.risk],
        ):
            ledger.append_risk_ratchet(
                run_id,
                task_row["task_id"],
                sig.signal_id,
                running_risk.value,
                sig.risk.value,
                sig.evidence,
                sig.reason,
            )
            if _RISK_RANK[sig.risk] > _RISK_RANK[running_risk]:
                running_risk = sig.risk
    except Exception as exc:  # post-commit writes must not strand a PREPARED row/scope lease
        task_id = str(task_row["task_id"])
        cleanup_errors: list[str] = []
        deleted = services.cleanup(
            ledger,
            task_id,
            paths.runs_dir / run_id,
            runs_root=paths.runs_dir,
            errors=cleanup_errors,
        )
        if not deleted:
            # The row was claimed between commit and rollback (CLI `exec` won the race):
            # `_cleanup_aborted_prepared_task` correctly refuses to delete it. Cancel it explicitly
            # so a ratchet failure can never leave a RUNNING/PREPARED task holding the scope lease.
            remaining = ledger.get_task(task_id)
            if remaining is not None and str(remaining.get("state")) != TaskState.CANCELLED.value:
                try:
                    ledger.record_decision(
                        run_id=run_id,
                        task_id=task_id,
                        expected_revision=int(remaining["revision"]),
                        decision=DecisionKind.CANCEL,
                        override_reason="prepare_ratchet_rollback",
                    )
                except (ConflictError, KeyError, TypeError, ValueError) as cancel_exc:
                    return _err(
                        f"Failed to persist risk ratchet: {exc}; rollback_incomplete: "
                        f"{task_id}: cancel failed: {cancel_exc}"
                    )
                remaining = ledger.get_task(task_id)
                if remaining is not None and str(remaining.get("state")) != TaskState.CANCELLED.value:
                    return _err(
                        f"Failed to persist risk ratchet: {exc}; rollback_incomplete: "
                        f"{task_id}: task still active (state={remaining.get('state')})"
                    )
        detail = f" ({'; '.join(cleanup_errors)})" if cleanup_errors else ""
        return _err(f"Failed to persist risk ratchet: {exc}{detail}")

    friction_removed_dump = [f.model_dump(mode="json") for f in lane_plan.friction_removed]
    try:
        services.write_triage(
            paths.runs_dir / run_id,
            str(task_row["task_id"]),
            {
                "risk_static": triage.risk_static.value,
                "lane": lane_plan.lane.value,
                "has_checks": bool(has_effective_checks),
                "min_lane": policy.min_lane,
                "friction_removed": friction_removed_dump,
            },
        )
    except OSError as exc:
        services.cleanup(
            ledger, str(task_row["task_id"]), paths.runs_dir / run_id, runs_root=paths.runs_dir
        )
        return _err(f"Failed to persist task triage snapshot: {exc}")

    credentials = _native_credentials(task_row)
    if task_row["agent_id"].startswith("native:") and (
        (task_row["agent_id"] == "native:self" and brief.access == AccessMode.WRITE)
        or (brief.access == AccessMode.READ_ONLY and (brief.depends_on or is_arena_review(brief)))
    ):
        try:
            run_row = ledger.get_run(run_id)
            if run_row is None:
                raise RuntimeError(f"Run '{run_id}' not found")
            prepare_workspace = prepare_native_read_workspace if brief.access == AccessMode.READ_ONLY else services.native_workspace
            task_row = prepare_workspace(task_row, run_row, brief, ledger=ledger, paths=paths)
        except (sqlite3.Error, ValueError, OSError, RuntimeError, SubprocessError) as exc:
            # A failed native workspace setup must not strand a PREPARED row or its write-scope leases.
            services.cleanup(
                ledger, str(task_row["task_id"]), paths.runs_dir / run_id, runs_root=paths.runs_dir
            )
            return _err(f"Native workspace preparation failed: {exc}")

    persisted_ratchet = ledger.get_risk_ratchet(task_row["task_id"])
    effective_risk_str = ledger.get_effective_risk(task_row["task_id"], default_risk=triage.risk_static.value)
    whitebox_meta: dict[str, Any] = {
        "lane": lane_plan.lane.value,
        "risk_static": triage.risk_static.value,
        "risk_effective": effective_risk_str,
        "ratchet_events": compact_ratchet_events(persisted_ratchet),
        "friction_removed": friction_removed_dump,
    }

    run_row_now = ledger.get_run(run_id)
    if run_row_now is not None:
        try:
            all_tasks = ledger.list_tasks(run_id)
            risk_meta_map = build_run_task_risk_meta(
                all_tasks,
                ledger=ledger,
                project_root=triage_root,
                contract=contract,
                min_lane=policy.min_lane,
                run_dir=paths.runs_dir / run_id,
            )
            risk_meta_map[str(task_row["task_id"])] = whitebox_meta
            mission_breakers = _mission_breaker_kwargs(ledger, paths)
            update_mission_file(
                paths.runs_dir / run_id,
                run=run_row_now,
                tasks=all_tasks,
                breakers=mission_breakers["breakers"],
                task_risk_meta=risk_meta_map,
                disabled_agents=mission_breakers["disabled_agents"],
                write_recovery=True,
            )
        except OSError:
            pass

    response = _prepare_receipt(task_row, created=True)
    if stale_base_warning:
        response["stale_base_warning"] = stale_base_warning
    response.update(credentials)
    response.update(
        alternatives=decision.alternatives,
        degraded=decision.degraded_reason,
        blind_review_pack=blind_pack_ref,
        **whitebox_meta,
    )
    if decision.policy_override:
        response["policy_override"] = True
    response.update(review_info)
    if cross_run_warnings:
        response["cross_run_warning"] = _shorten(cross_run_warnings[:3], 160)
    if dirty_workspace_warning:
        response["dirty_workspace_warning"] = dirty_workspace_warning
    return services.cap_receipt(response)


@_serialize_run_prepare
def prepare_dag_operation(
    plan: dict[str, Any], slice_order: list[str], *, paths: OhBrosPaths | None = None,
    prepare: Callable[..., str] | None = None,
    rollback: Callable[..., list[str]] = _rollback_created_tasks,
    _guard: Callable[[], str | None] = _check_recursion_guard,
    _mutex: Callable[[Path], AbstractContextManager[Any]] = _file_mutex,
    dag_defaults: dict[str, Any] | None = None,
    coalesced_slices: Mapping[str, Sequence[str]] | None = None,
) -> str:
    """Materialize a validated partition under one lock, including publication and rollback.

    `dag_defaults` are the DAG-level tool-budget knobs; a slice keeps its own value unless it is `None`.
    """
    assert paths is not None
    run_id, project_root, objective = plan["run_id"], plan["project_root"], plan["objective"]
    ledger = Ledger(paths.db_path)
    existing_run = ledger.get_run(run_id)
    try:
        root = Path(project_root).expanduser().resolve()
        if existing_run and normalize_project_root(existing_run["project_root"]) != normalize_project_root(project_root):
            return _err(f"project_root_mismatch: run '{run_id}' is bound to {existing_run['project_root']!r}.")
    except (TypeError, ValueError, OSError, RuntimeError) as exc:
        return _err(f"invalid_project_root: {exc}")

    stage = plan.get("stage0_contract")
    modules = {module["slice_id"]: module for module in plan["stage1_slices"]}
    for sid, module in modules.items():
        if module["access"] == AccessMode.WRITE and _has_invalid_write_scope(module["write_scope"]):
            return _err(f"prepare_dag_failed: invalid_write_scope: {sid}")
    specs = ({stage["slice_id"]: stage} if stage else {}) | modules
    # Pre-creation aggregate credential-core budget preflight (R2-02 / S2-14): fail with ZERO
    # created tasks if the aggregate credential core for this DAG would exceed the 4 KiB cap.
    from oh_bros.storage.artifacts import MCP_MAX_BYTES

    est_plan_ref = str(paths.runs_dir / run_id / "dag_plan.json")
    est_tasks = [
        {
            "slice_id": sid,
            "task_id": "t-0000000000",
            "lease_token": "x" * 43,
            "expected_attempt": 1,
            "expected_revision": 1,
        }
        for sid in slice_order
    ]
    est_envelope = {
        "ok": True,
        "run_id": run_id,
        "plan_ref": est_plan_ref,
        "tasks": est_tasks,
    }
    if len(json.dumps(est_envelope, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) > MCP_MAX_BYTES:
        return _err(
            "prepare_dag_failed: native_credential_budget_exceeded: aggregate credential core exceeds 4 KiB; split DAG into smaller batches"
        )
    created: list[str] = []
    budget_defaults = dag_defaults or {}
    task_map: dict[str, str] = {}
    tasks = []
    levels: dict[str, int] = {}
    plan_ref = paths.runs_dir / run_id / "dag_plan.json"
    token = _CREATED_TASK_SINK.set(created)
    try:
        for sid in slice_order:
            spec = specs[sid]
            parents = spec.get("depends_on", [])
            depends_on = [task_map[parent] for parent in parents]
            levels[sid] = max((levels[parent] + 1 for parent in parents), default=0)
            kwargs = dict(run_id=run_id, project_root=project_root, run_objective=objective, request_id=sid,
                          goal=spec["goal"], summary=spec["summary"], risk=spec["risk"], depends_on=depends_on,
                          acceptance_criteria=spec["acceptance_criteria"])
            if stage is not None and spec is stage:
                kwargs.update(role=TaskRole.IMPLEMENT.value, access=AccessMode.WRITE.value,
                              write_scope=spec["contract_paths"])
            else:
                kwargs.update({key: spec[key] for key in ("role", "access", "write_scope", "frozen_paths")})
            kwargs.update(_tool_budget_prepare_kwargs(_merge_slice_tool_budget(spec, budget_defaults)))
            if prepare is None:
                brief = TaskBrief.model_validate({**kwargs, "max_inner_heal": 2 if kwargs["access"] == "write" else 0})
                raw = prepare_task_operation(run_id, sid, project_root, brief, paths=paths, run_objective=objective)
            else:
                raw = prepare(created_out=created, **kwargs)
            try:
                receipt = json.loads(raw)
            except (TypeError, ValueError, RecursionError) as exc:
                raise ValueError(f"invalid prepare receipt: {exc}") from exc
            if not isinstance(receipt, dict):
                raise ValueError("invalid prepare receipt: not a JSON object")
            if not receipt.get("ok"):
                raise ValueError(receipt.get("error"))
            tid = str(receipt["task_id"])
            row = ledger.get_task(tid)
            if row is not None:
                if row["state"] == TaskState.CANCELLED:
                    raise ValueError(f"slice_cancelled: task {tid} for slice {sid!r} is cancelled and cannot be reused")
                # A replay may supply a new label. Publish the summary the ledger kept, and mirror the
                # persisted budget knobs (including inherited TaskBrief defaults) so `dag_plan.json` is
                # replay-stable: a budget override applied via `decide` must survive a replay that still
                # carries the original request values.
                stored_brief = json.loads(row["brief_json"])
                spec["summary"] = stored_brief.get("summary", "")
                for field_name in TOOL_BUDGET_FIELDS:
                    if field_name in stored_brief:
                        spec[field_name] = stored_brief[field_name]
            task_map[sid] = tid
            tasks.append(dict(slice_id=sid, task_id=tid, goal=spec["goal"], stage=int(spec is not stage),
                              depends_on=depends_on, **_native_credentials(receipt)))
        waves: list[list[str]] = [[] for _ in range(max(levels.values(), default=-1) + 1)]
        for sid in specs:
            waves[levels[sid]].append(sid)
        common = dict(run_id=run_id, objective=objective, wave_count=plan["wave_count"],
                      max_parallelism=plan["max_parallelism"], waves=waves, slice_task_map=task_map)
        if coalesced_slices:
            common["coalesced_slices"] = {k: list(v) for k, v in coalesced_slices.items()}
        receipt_json = cap_mcp_json(_fit_prepare_dag_payload(dict(ok=True, plan_ref=str(plan_ref), tasks=tasks, **common)))
        plan_json = json.dumps(dict(project_root=project_root, plan=plan, **common), ensure_ascii=False)
        if coalesced_slices:
            session_key = f"dag:{run_id}"
            for owner_sid, orig_sids in coalesced_slices.items():
                task_id = task_map[owner_sid]
                # The run prepare lock covers both this lookup and all subsequent appends.
                with ledger._tx() as conn:
                    recorded = {row[0] for row in conn.execute(
                        """SELECT source_digest FROM evidence_delivery
                           WHERE run_id=? AND task_id=? AND session_key=? AND strategy='S8-B-plan'""",
                        (run_id, task_id, session_key),
                    )}
                for orig_sid in orig_sids:
                    digest = hashlib.sha256(f"{owner_sid}:{orig_sid}".encode()).hexdigest()
                    if digest in recorded:
                        continue
                    ledger.record_evidence_delivery(
                        run_id=run_id, task_id=task_id, attempt=0, role="implement",
                        session_key=session_key, strategy="S8-B-plan", delivered_mode="merged", source_digest=digest,
                        transport_confirmed=True,
                        metadata={"original_slice_id": orig_sid, "owner_slice_id": owner_sid,
                                  "coalesced_count": len(orig_sids)},
                    )
                    recorded.add(digest)
        # Publish last so a failed receipt append cannot replace a previously valid plan.
        write_text_atomic(plan_ref, plan_json)
        return receipt_json
    except Exception as exc:
        problems = rollback(ledger, created, run_id=run_id, project_root=root, paths=paths)
        detail = {"rollback_incomplete": problems[:10]} if problems else {}
        return _err(f"prepare_dag_failed: {exc}", **detail)
    finally:
        _CREATED_TASK_SINK.reset(token)


def _unsafe_write_scope_entry(entry: object, contract: ProjectContract | None) -> str | None:
    """Reject scope entries that are unsafe to *add* to an already prepared write task.

    `oh_bros_prepare` keeps the cheap ``_has_invalid_write_scope`` gate for backwards
    compatibility; expansion happens after a task has already been routed, so it additionally
    rejects absolute/parent-traversal paths, secret-bearing names, and contract-protected paths.
    """
    if not isinstance(entry, str) or not entry.strip():
        return "write_scope entries must be non-empty strings"
    raw = entry.strip()
    normalized = normalize_pattern(raw)
    if _has_invalid_write_scope([normalized]):
        return f"unsafe whole-repo or recursive write_scope pattern {entry!r}"
    candidate = raw.replace("\\", "/")
    if candidate.startswith(("/", "//")) or re.match(r"^[A-Za-z]:", candidate):
        return f"absolute write_scope path {entry!r} is not allowed"
    parts = normalized.replace("\\", "/").split("/")
    if ".." in parts:
        return f"parent-traversal write_scope path {entry!r} is not allowed"
    lowered = [part.casefold() for part in parts if part]
    if any(part.startswith(".env") for part in lowered) or (
        lowered and is_sensitive_artifact(Path(lowered[-1]))
    ):
        return f"secret-bearing write_scope path {entry!r} is not allowed"
    if contract is not None and contract.protected_paths:
        protected = [str(pattern) for pattern in contract.protected_paths]
        if path_matches_any(normalized, protected, basename_fallback=True):
            return f"protected write_scope path {entry!r} is not allowed"
        norm_protected = [
            norm_p for pattern in protected if (norm_p := normalize_pattern(pattern))
        ]
        # Never prefix slash-less protected files with `**/`: that makes them overlap EVERY
        # directory scope (`src/`, `tests/`, ...). Directory scopes remain allowed because the
        # runtime scope_guard still protects lockfiles inside them.
        if norm_protected and scopes_overlap([normalized], norm_protected):
            return f"protected write_scope path {entry!r} is not allowed"
        # Catch nested file-like leaf patterns (`packages/*.lock`, `sub/uv.*`) against slash-less
        # protected files without re-introducing the directory-scope false positive above.
        slashless_protected = [p for p in norm_protected if "/" not in p]
        if slashless_protected and not normalized.endswith("/"):
            leaf = normalized.rsplit("/", 1)[-1]
            stem, dot, ext = leaf.rpartition(".")
            file_like_leaf = (
                "." in leaf
                and leaf not in ("*", "**")
                and (not leaf.startswith(".") or bool(stem and ext))
            )
            if file_like_leaf and scopes_overlap([leaf], slashless_protected):
                return f"protected write_scope path {entry!r} is not allowed"
    return None


def _expand_write_scope(
    existing: list[str],
    additions: list[str],
    contract: ProjectContract | None,
) -> tuple[list[str], list[str], str | None]:
    """Return `(expanded_scope, added_normalized_patterns, error)` preserving caller order."""
    expanded = [str(pattern) for pattern in existing]
    seen = {normalize_pattern(pattern) for pattern in expanded}
    added: list[str] = []
    for entry in additions:
        error = _unsafe_write_scope_entry(entry, contract)
        if error is not None:
            return expanded, added, error
        normalized = normalize_pattern(str(entry))
        if normalized in seen:
            continue
        seen.add(normalized)
        expanded.append(normalized)
        added.append(normalized)
    return expanded, added, None


def _expanded_scope_conflicts(
    ledger: Ledger,
    run_id: str,
    task_id: str,
    brief: TaskBrief,
    write_scope: list[str],
) -> list[dict[str, Any]]:
    """Fail-closed preflight using the same overlap logic as `_refresh_scope_leases`."""
    check = getattr(ledger, "_check_same_run_overlaps", None)
    tx = getattr(ledger, "_tx", None)
    if callable(check) and callable(tx):
        try:
            with tx() as conn:
                check(
                    conn,
                    run_id=run_id,
                    write_scope=write_scope,
                    depends_on=brief.depends_on,
                    competing_group=(brief.competing_group or "").strip(),
                    self_task_id=task_id,
                )
        except ScopeConflictError as exc:
            return list(exc.conflicts)
        return []
    candidate = brief.model_copy(update={"write_scope": write_scope})
    return _same_run_scope_conflicts(ledger, run_id, candidate, exclude_task_id=task_id)


def _normalized_adjudications(items: list[dict[str, Any]] | None) -> tuple[list[dict[str, str]], str | None]:
    """Validate every adjudication BEFORE the decision CAS commit (all-or-nothing)."""
    if not items:
        return [], None
    normalized: list[dict[str, str]] = []
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            return [], f"adjudicate_findings[{index}] must be an object"
        finding_key = str(item.get("finding_key") or "").strip()
        if not finding_key:
            return [], f"adjudicate_findings[{index}].finding_key must not be empty"
        disposition = str(item.get("disposition") or "").strip().casefold()
        if disposition not in _ADJUDICATION_DISPOSITIONS:
            allowed = ", ".join(sorted(_ADJUDICATION_DISPOSITIONS))
            return [], f"adjudicate_findings[{index}].disposition must be one of: {allowed}"
        rationale = str(item.get("rationale") or "").strip()
        if not rationale:
            return [], f"adjudicate_findings[{index}].rationale must not be empty"
        severity = str(item.get("severity") or "medium").strip().casefold()
        if severity not in _ADJUDICATION_SEVERITIES:
            allowed = ", ".join(_ADJUDICATION_SEVERITIES)
            return [], f"adjudicate_findings[{index}].severity must be one of: {allowed}"
        decided_by = str(item.get("decided_by") or "user").strip() or "user"
        normalized.append({"finding_key": finding_key, "disposition": disposition,
                           "rationale": rationale, "severity": severity, "decided_by": decided_by})
    return normalized, None


def _previous_failure_kind(task_row: dict[str, Any]) -> str:
    try:
        res = json.loads(task_row.get("result_json") or "{}")
        return str(res.get("observed", {}).get("failure_kind") or FailureKind.NONE.value)
    except (ValueError, TypeError, AttributeError, RecursionError):
        return FailureKind.NONE.value


def _run_retry_budget(ledger: Ledger, run_id: str) -> dict[str, int | None] | None:
    with suppress(KeyError, sqlite3.Error, AttributeError):
        return ledger.get_run_retry_budget(run_id)
    return None


def _decision_tool_budget_hint(task_row: dict[str, Any]) -> dict[str, Any] | None:
    """Compact read-only advisory when the stored attempt hit its tool-call budget.

    Never mutates `brief`; `oh_bros_decide` only applies a budget change when the caller
    explicitly passes `max_tool_calls` / `reset_max_tool_calls` / timeouts.
    """
    try:
        result = json.loads(task_row.get("result_json") or "{}")
    except (TypeError, ValueError, RecursionError):
        return None
    if not isinstance(result, dict):
        return None
    observed = result.get("observed")
    if not isinstance(observed, dict):
        return None
    budget = observed.get("tool_budget")
    budget_dict = budget if isinstance(budget, dict) else {}
    failure_detail = str(observed.get("failure_detail") or "")
    if budget_dict.get("live_aborted") is not True and not failure_detail.startswith(
        "tool_call_budget_exceeded:"
    ):
        return None

    def _nonneg_int(key: str) -> int:
        value = budget_dict.get(key)
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            return value
        return 0

    used_raw_calls = _nonneg_int("raw_calls")
    previous_raw_limit = _nonneg_int("raw_limit")
    suggested = min(
        300,
        max(60, int(max(previous_raw_limit, used_raw_calls, 45) * 1.5)),
    )
    previous_mode = str(budget_dict.get("mode") or "")
    return {
        "previous_mode": previous_mode,
        "suggested_mode": "strict" if previous_mode in ("strict", "legacy") else "adaptive",
        "used_raw_calls": used_raw_calls,
        "used_work_units": round(_nonneg_int("work_quarters") / 4, 2),
        "previous_step_limit": _nonneg_int("step_limit"),
        "previous_raw_limit": previous_raw_limit,
        "abort_reason": str(
            budget_dict.get("abort_reason") or failure_detail or "tool_call_budget_exceeded"
        )[:200],
        "suggested_max_tool_calls": suggested,
    }


def _reroute_spec_changed(
    task_row: dict[str, Any],
    new_brief: TaskBrief | None,
    *,
    new_tier: str | None,
    rework_reason: str,
    escalated_from: str | None,
) -> bool:
    """True when a reroute is a *revised* attempt (rework reason, tier escalation, or brief/AC/scope change).

    A verbatim reroute (same tier, same spec, no rework reason) is NOT a change: after the same deterministic
    failure twice the ledger blocks it with `same_root_cause_x2`.
    """
    if rework_reason.strip() or escalated_from:
        return True
    prev_tier = _normalize_tier(task_row.get("tier"))
    if prev_tier and _normalize_tier(new_tier) and _normalize_tier(new_tier) != prev_tier:
        return True
    if new_brief is None:
        return False
    try:
        old_brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except (ValidationError, TypeError, ValueError):
        return False
    return _spec_view(new_brief) != _spec_view(old_brief)


def _discard_handoff(
    handoff: Any, precomputed_carry_patch_path: Path | None = None, *, prepared_patch: Path | None = None,
) -> None:
    """Remove unpublished request-owned artifacts after a downgrade or a failed revision CAS."""
    patch = getattr(handoff, "carry_patch_path", None)
    artifacts = [getattr(handoff, "handoff_doc_path", None)]
    for owned in {Path(patch) if patch else None, prepared_patch}:
        if owned is not None and owned != precomputed_carry_patch_path:
            artifacts.extend([owned, carry_patch_meta_path(owned)])
    for raw in artifacts:
        if not raw:
            continue
        try:
            path = Path(raw)
            if path != precomputed_carry_patch_path and not _has_link_in_ancestors(path.parent):
                path.unlink(missing_ok=True)
        except OSError:
            pass


def _reroute_carry_binding(cpath: Path, task_row: dict[str, Any]) -> dict[str, Any] | None:
    """Validate existing provenance before a builder can replace it, or bind new bytes."""
    try:
        meta_path = carry_patch_meta_path(cpath)
        consumed = carry_patch_consumed_path(cpath)
        if any(_is_link(path) for path in (cpath.parent, cpath, meta_path, consumed)) or consumed.exists():
            return None
        task_id = str(task_row["task_id"])
        if not meta_path.exists():
            return write_carry_patch_binding(
                cpath, task_id=task_id, attempt=int(task_row.get("attempt") or 0),
                author_families=extract_task_author_families(task_row),
            )
        ok, _, meta = verify_carry_patch_binding(cpath, task_id=task_id, require_meta=True)
        return meta if ok else None
    except (OSError, ValueError):
        return None


def _has_any_reparse_component(path: Path) -> bool:
    """True if `path` is relative, contains `..`, or has ANY symlink/reparse component from root to leaf."""
    if not path.is_absolute():
        return True
    parts = path.parts
    if not parts or ".." in parts:
        return True
    cur = Path(path.anchor)
    for part in parts[1:]:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return True
    return False


_MAX_AUTO_HANDOFF_PATCH_BYTES = 64 * 1024 * 1024


def _read_fd_all_bounded(fd: int, max_bytes: int = _MAX_AUTO_HANDOFF_PATCH_BYTES) -> bytes | None:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = os.read(fd, 65536)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            return None
        chunks.append(chunk)
    return b"".join(chunks)


def _has_reparse_under_base(base: Path, target: Path) -> bool | None:
    """Return True if `target` has any symlink/reparse component under `base`, False if clean, None if outside."""
    if not target.is_absolute() or ".." in target.parts:
        return True
    if not base.is_absolute() or ".." in base.parts:
        return True
    base_norm = Path(os.path.normpath(str(base)))
    target_norm = Path(os.path.normpath(str(target)))
    try:
        rel = target_norm.relative_to(base_norm)
    except ValueError:
        return None
    cur = base_norm
    for part in rel.parts:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return True
    return False


def _read_auto_handoff_bytes_safe(
    runs_dir: Path,
    rel_parts: tuple[str, ...],
    expected_raw: Path,
    diff_path: Path,
    *,
    data_dir: Path | None = None,
) -> bytes | None:
    """Open + read `diff.patch` ONCE with descriptor-bound containment proof (eliminates double-read TOCTOU)."""
    if sys.platform != "win32":
        if not rel_parts or any(not seg or seg in (".", "..") or "/" in seg or "\\" in seg for seg in rel_parts):
            return None
        if ".." in runs_dir.parts or is_reparse_or_symlink(runs_dir):
            return None
        if data_dir is not None and (".." in data_dir.parts or is_reparse_or_symlink(data_dir)):
            return None
        if not diff_path.is_absolute() or ".." in diff_path.parts or ".." in expected_raw.parts:
            return None
        runs_abs_str = os.path.normpath(os.path.abspath(str(runs_dir)))
        expected_abs_str = os.path.normpath(os.path.abspath(str(expected_raw)))
        diff_abs_str = os.path.normpath(os.path.abspath(str(diff_path)))
        if diff_abs_str != expected_abs_str:
            return None
        runs_abs = Path(runs_abs_str)
        expected_abs = Path(expected_abs_str)
        if expected_abs != Path(os.path.normpath(str(runs_abs.joinpath(*rel_parts)))):
            return None
        anchor_raw = runs_abs.parent
        if data_dir is not None:
            data_abs = Path(os.path.normpath(os.path.abspath(str(data_dir))))
            if runs_abs.is_relative_to(data_abs):
                anchor_raw = data_abs.parent
        try:
            rel_from_anchor = expected_abs.relative_to(anchor_raw).parts
        except ValueError:
            return None
        if not rel_from_anchor or any(seg in ("", ".", "..") for seg in rel_from_anchor):
            return None
        if _has_reparse_under_base(anchor_raw, expected_abs) is not False:
            return None
        try:
            base_anchor = anchor_raw.resolve()
        except OSError:
            return None
        if not base_anchor.is_absolute() or not base_anchor.parts or ".." in base_anchor.parts:
            return None
        expected_walk_path = base_anchor.joinpath(*rel_from_anchor)
        cloexec = getattr(os, "O_CLOEXEC", 0)
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        nonblock = getattr(os, "O_NONBLOCK", 0)
        o_dir = getattr(os, "O_DIRECTORY", 0)
        root_flags = os.O_RDONLY | o_dir | cloexec
        dir_flags = os.O_RDONLY | o_dir | nofollow | cloexec
        file_flags = os.O_RDONLY | nofollow | nonblock | cloexec
        cur_fd: int | None = None
        fd: int | None = None
        try:
            cur_fd = os.open("/", root_flags)
            for part in (*base_anchor.parts[1:], *rel_from_anchor[:-1]):
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
                os.close(cur_fd)
                cur_fd = next_fd
            fd = os.open(rel_from_anchor[-1], file_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = None
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                return None
            if _has_reparse_under_base(anchor_raw, expected_abs) is not False:
                return None
            if not os.path.samestat(st, os.lstat(str(expected_walk_path))):
                return None
            return _read_fd_all_bounded(fd)
        except OSError:
            return None
        finally:
            if cur_fd is not None:
                try:
                    os.close(cur_fd)
                except OSError:
                    pass
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass

    # Walk EVERY component of BOTH expected and supplied paths BEFORE opening on Windows.
    if _has_any_reparse_component(expected_raw) or _has_any_reparse_component(diff_path):
        return None
    if diff_path.resolve() != expected_raw.resolve():
        return None

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(expected_raw, flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        handle_final_path = _win32_final_path_for_fd(fd)
        if not handle_final_path:
            return None
        expected_resolved = expected_raw.resolve()
        if Path(handle_final_path).resolve() != expected_resolved:
            return None
        if _has_any_reparse_component(expected_raw) or _has_any_reparse_component(diff_path):
            return None
        if not os.path.samestat(st, os.lstat(expected_raw)):
            return None
        if not os.path.samestat(st, os.lstat(diff_path)):
            return None
        return _read_fd_all_bounded(fd)
    except (OSError, ValueError):
        return None
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _resolve_auto_handoff_bytes(
    task_row: dict[str, Any], *, paths: OhBrosPaths | None = None
) -> tuple[Literal["clean_base", "carry_diff"], Path | None, bytes | None]:
    """Resolve `handoff_mode='auto'` from the previous attempt's observed evidence in a single verified read.

    Fails closed (`clean_base`) unless the evidence is from THIS attempt, every safety field is explicitly
    present and clean, and the diff artifact is opened ONCE as a regular non-reparse file at the exact
    attempt path with descriptor-bound containment proof.
    """
    raw_task_attempt = task_row.get("attempt")
    if not isinstance(raw_task_attempt, int) or isinstance(raw_task_attempt, bool):
        return "clean_base", None, None
    task_attempt = raw_task_attempt
    if task_attempt < 1:
        return "clean_base", None, None
    raw = task_row.get("result_json")
    if not isinstance(raw, str) or not raw.strip():
        return "clean_base", None, None
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return "clean_base", None, None
    if not isinstance(parsed, dict):
        return "clean_base", None, None
    raw_parsed_attempt = parsed.get("attempt")
    if not isinstance(raw_parsed_attempt, int) or isinstance(raw_parsed_attempt, bool):
        return "clean_base", None, None
    if raw_parsed_attempt != task_attempt:
        return "clean_base", None, None
    if "task_id" in parsed and parsed.get("task_id") != task_row.get("task_id"):
        return "clean_base", None, None
    obs = parsed.get("observed")
    if not isinstance(obs, dict):
        return "clean_base", None, None
    if (
        obs.get("test_tampering_detected") is not False
        or obs.get("head_moved") is not False
        or obs.get("reparse_violations") != []
        or obs.get("revert_failures") != []
        or obs.get("scope_violations") != []
    ):
        return "clean_base", None, None
    diff_ref = obs.get("diff_artifact_ref")
    if not isinstance(diff_ref, str) or not diff_ref.strip():
        return "clean_base", None, None
    eff_paths = paths or resolve_paths()
    try:
        run_id_seg = str(task_row["run_id"])
        task_id_seg = str(task_row["task_id"])
        for seg in (run_id_seg, task_id_seg):
            if not seg or seg in (".", "..") or "/" in seg or "\\" in seg:
                return "clean_base", None, None
        rel_parts = (run_id_seg, "tasks", task_id_seg, f"a{task_attempt}", "diff.patch")
        expected_raw = eff_paths.runs_dir.joinpath(*rel_parts)
        diff_path = Path(diff_ref)
        raw_bytes = _read_auto_handoff_bytes_safe(
            eff_paths.runs_dir,
            rel_parts,
            expected_raw,
            diff_path,
            data_dir=eff_paths.data_dir,
        )
    except (KeyError, OSError, ValueError):
        return "clean_base", None, None
    if raw_bytes is None or not raw_bytes.strip():
        return "clean_base", None, None
    return "carry_diff", diff_path, raw_bytes


def _resolve_auto_handoff(
    task_row: dict[str, Any], *, paths: OhBrosPaths | None = None
) -> tuple[Literal["clean_base", "carry_diff"], Path | None]:
    """Backward-compatible 2-tuple wrapper over `_resolve_auto_handoff_bytes`."""
    mode, diff_path, _raw_bytes = _resolve_auto_handoff_bytes(task_row, paths=paths)
    return mode, diff_path


def _is_handoff_artifact_ref(raw: Any, *, run_dir: Path | None = None, task_id: str | None = None) -> bool:
    """Recognize only the current task's generated filenames in this run, without following links."""
    if run_dir is None or not task_id or not isinstance(raw, (str, Path)):
        return False
    path = Path(raw)
    if path.parent != run_dir / "handoffs":
        return False
    return path.name == "old.md" or re.fullmatch(
        rf"{re.escape(task_id)}-a(?:0|[1-9][0-9]*)-[A-Za-z0-9_-]{{1,32}}\.md", path.name,
    ) is not None


_HANDOFF_OPEN = "[oh-bros-handoff:v1]\n"
_HANDOFF_CLOSE = re.compile(r"\[/oh-bros-handoff:v1 bytes=([1-9][0-9]{0,18}) sha256=([0-9a-f]{64})\]")
_LEGACY_HANDOFF = re.compile(r"\[Reroute Handoff \| mode=(?:clean_base|carry_diff)(?: \| [^\]\n]*)?\]")


def _strip_legacy_handoff(background: str, prior_ref: str) -> str:
    """Match an old summary by its exact final ref, even when feedback spans paragraphs."""
    blocks = background.split("\n\n")
    start = None
    old = Path(prior_ref).parts[-2:] == ("handoffs", "old.md")
    for i, block in enumerate(blocks):
        if old and re.fullmatch(r"\[Handoff old\](?: [^\r\n]*)?", block):
            return "\n\n".join(blocks[:i] + blocks[i + 1:])
        if _LEGACY_HANDOFF.match(block):
            start = i
        if start is not None and "Full handoff ref: " in block:
            if block.endswith(f"Full handoff ref: {prior_ref}"):
                return "\n\n".join(blocks[:start] + blocks[i + 1:])
            start = None
    return background


def _handoff_digest(ref: str, body: bytes) -> str:
    return hashlib.sha256(ref.encode("utf-8") + b"\0" + body).hexdigest()


def _strip_prior_handoff(background: str, prior_ref: str | None) -> str:
    """Remove only a verified terminal envelope bound to the unique prior artifact."""
    if not prior_ref:
        return background
    if "[oh-bros-handoff:" not in background and "[/oh-bros-handoff:" not in background:
        return _strip_legacy_handoff(background, prior_ref)

    # Work backwards by byte length. Feedback may contain arbitrary markers and blank lines.
    content, _, footer = background.rpartition("\n")
    match = _HANDOFF_CLOSE.fullmatch(footer)
    if not match:
        return background
    size = int(match[1])
    raw = content.encode("utf-8")
    prefix, body = raw[:-size], raw[-size:]
    if len(body) != size or _handoff_digest(prior_ref, body) != match[2]:
        return background
    opening = _HANDOFF_OPEN.encode("utf-8")
    if prefix == opening:
        return ""
    if prefix.endswith(b"\n\n" + opening):
        return prefix[:-(len(opening) + 2)].decode("utf-8")
    return background


def _replace_handoff_background(
    background: str, summary: str, *, prior_ref: str | None = None, new_ref: str | None = None,
) -> str:
    kept = _strip_prior_handoff(background, prior_ref)
    if not summary.strip():
        return kept
    body = summary.encode("utf-8")
    digest = _handoff_digest(new_ref or "", body)
    footer = f"[/oh-bros-handoff:v1 bytes={len(body)} sha256={digest}]"
    envelope = f"{_HANDOFF_OPEN}{summary}\n{footer}"
    return f"{kept}\n\n{envelope}" if kept else envelope


def _apply_reroute_context(
    brief: TaskBrief, summary: str, rework_reason: str, *, prior_ref: str | None = None, new_ref: str | None = None,
) -> None:
    judge = brief.role == TaskRole.VERIFY_REVIEW and parse_competing_group_target(brief.review_target) is not None
    if judge:
        # The background is the rubric. Keep the handoff last so its footer remains verifiable.
        brief.extra_instructions = _strip_prior_handoff(brief.extra_instructions, prior_ref)
    else:
        brief.background = _replace_handoff_background(brief.background, summary, prior_ref=prior_ref, new_ref=new_ref)
    if rework_reason.strip():
        brief.extra_instructions = replace_rework_reason_block(brief.extra_instructions, rework_reason)
    if judge:
        brief.extra_instructions = _replace_handoff_background(brief.extra_instructions, summary, new_ref=new_ref)


def _request_carry_patch_path(paths: OhBrosPaths, run_id: str, task_id: str, attempt: int, token: str) -> Path:
    safe_token = re.sub(r"[^A-Za-z0-9_-]", "", token)[:32] or uuid.uuid4().hex[:8]
    return paths.runs_dir / run_id / "handoffs" / f"{task_id}-a{attempt}-{safe_token}-carry.patch"


def _prepare_reroute_carry_patch(
    task_row: dict[str, Any],
    *,
    run_id: str,
    base_commit: str | None,
    paths: OhBrosPaths,
    token: str,
    verified_bytes: bytes | None = None,
) -> Path | None:
    """Materialize and verify the carry patch BEFORE the handoff text is rendered.

    `auto` supplies the already descriptor-verified bytes from the previous attempt; explicit
    `carry_diff` re-exports the live task worktree through the same scope-filtered integrator path.
    A missing/empty/unexportable patch resolves the handoff to `clean_base`, never a contradictory doc.
    """
    task_id = str(task_row.get("task_id") or "")
    try:
        attempt = int(task_row.get("attempt") or 0)
    except (TypeError, ValueError):
        return None
    if not task_id:
        return None
    patch_path = _request_carry_patch_path(paths, run_id, task_id, attempt, token)
    try:
        if _has_link_in_ancestors(patch_path, boundary=paths.runs_dir):
            return None
    except OSError:
        return None
    if verified_bytes is not None:
        if not verified_bytes.strip():
            return None
        try:
            write_bytes_atomic(patch_path, verified_bytes)
        except OSError:
            return None
        return patch_path

    worktree = task_row.get("worktree_path")
    patch_base = task_row.get("base_commit_used") or base_commit
    if not isinstance(worktree, str) or not worktree or not patch_base:
        return None
    try:
        wt = Path(worktree)
        if not wt.exists():
            return None
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
        from oh_bros.workspace import integrator as _integrator

        excluded = _integrator._worker_artifacts(task_row, paths.runs_dir / run_id)
        if _integrator.export_task_patch_git(
            wt,
            str(patch_base),
            patch_path,
            write_scope=brief.write_scope,
            exclude_paths=excluded,
        ):
            return patch_path
    except (OSError, ValueError, RuntimeError, KeyError):
        pass
    try:
        patch_path.unlink(missing_ok=True)
    except OSError:
        pass
    return None


@dataclass(frozen=True)
class DecideServices:
    """Entry-specific discovery, routing, handoff, verification and receipt bindings."""

    discovery: type[DiscoveryEngine] = DiscoveryEngine
    router: type[Router] = Router
    contract: Callable[[Path], ProjectContract] = load_project_contract
    cached_contract: Callable[[Path], ProjectContract] = _load_project_contract_cached
    triage: Callable[..., Any] = triage_task_brief
    resolve_handoff: Callable[..., tuple[Literal["clean_base", "carry_diff"], Path | None, bytes | None]] = _resolve_auto_handoff_bytes
    build_handoff: Callable[..., Any] = build_reroute_handoff
    release_gate: Callable[..., dict[str, Any]] = _evaluate_release_gate
    ready_tasks: Callable[[list[dict[str, Any]]], list[str]] = compute_ready_task_ids
    native_workspace: Callable[..., Any] = prepare_native_write_workspace
    cap_receipt: Callable[[dict[str, Any]], str] = _cap_dispatch_receipt


def record_intent_amendment_operation(
    ledger: Ledger, *, paths: OhBrosPaths, run_id: str, source: str, action: str, text: str,
    target: str = "run", old_ref: str | None = None, reason: str = "",
) -> dict[str, Any]:
    """Commit the amendment first. Derived views can be rebuilt if their refresh fails."""
    try:
        run_dir = paths.runs_dir / _validated_run_id(run_id, paths)
        result = ledger.append_intent_amendment(
            run_id, run_dir=run_dir, source=source, action=action, text=text,
            target=target, old_ref=old_ref, reason=reason,
        )
    except ValueError as exc:
        return json.loads(_err("invalid_intent_amendment", detail=str(exc)))
    except KeyError as exc:
        return json.loads(_err("run_not_found", detail=str(exc)))
    except OSError as exc:
        return json.loads(_err("intent_log_error", detail=str(exc)))

    try:
        run_after = ledger.get_run(run_id)
        if run_after is not None:
            mission_breakers = _mission_breaker_kwargs(ledger, paths)
            update_mission_file(
                run_dir, run=run_after, tasks=ledger.list_tasks(run_id),
                breakers=mission_breakers["breakers"], disabled_agents=mission_breakers["disabled_agents"],
                active_amendments=result["active_amendments"], write_recovery=True,
            )
    except (OSError, KeyError, TypeError, ValueError):
        pass
    if result["stopping_action"] and result["stale_running_task_ids"]:
        result["recommended_action"] = "stop_or_await_stale_running_tasks"
    return {**result, "recovery_ref": str(recovery_view_path(run_dir))}


def _record_decision_liveness_strike(
    tx_ledger: Ledger, *, key: str, task_id: str, failure_kind: FailureKind, reason: str,
) -> None:
    CircuitBreakerManager(tx_ledger).record_liveness_strike(key, task_id, failure_kind=failure_kind, reason=reason)


def _refresh_decision_recovery(ledger: Ledger, paths: OhBrosPaths, run_id: str) -> None:
    try:
        run = ledger.get_run(run_id)
        if run is not None:
            run_dir = paths.runs_dir / run_id
            write_recovery_view_file(
                run_dir, run=run, tasks=ledger.list_tasks(run_id),
                runtime_checkpoint=load_runtime_checkpoint_readonly(run_dir),
            )
    except (OSError, KeyError, TypeError, ValueError):
        pass


@_serialize_task_mutation
@_decide_span
def decide_task_operation(
    run_id: str,
    task_id: str,
    revision: int,
    decision: str,
    feedback: str = "",
    reroute_agent: str = "auto",
    handoff_mode: str = "clean_base",
    rework_reason: str = "",
    escalate_tier: bool = False,
    override_reason: str = "",
    defer_integration_verify: bool = False,
    failure_attribution: str | None = None,
    verify_scope: str = "auto",
    adjudicate_findings: list[dict[str, Any]] | None = None,
    expand_write_scope: list[str] | None = None,
    max_tool_calls: StrictInt | None = None,
    reset_max_tool_calls: bool = False,
    timeout_s: StrictInt | None = None,
    tool_idle_timeout_s: StrictInt | None = None,
    reasoning_timeout_s: StrictInt | None = None,
    tool_budget_mode: str | None = None,
    *,
    integration_mode: Literal["sync", "async"] = "sync",
    idempotency_key: str | None = None,
    superseded_by: str | None = None,
    paths: OhBrosPaths | None = None,
    services: DecideServices = DecideServices(),
    _resolve_paths: Callable[[], OhBrosPaths] = resolve_paths,
    _guard: Callable[[], str | None] = _check_recursion_guard,
    _mutex: Callable[[Path], AbstractContextManager[Any]] = _file_mutex,
    _integrate: Callable[..., IntegrationOutcome] = integrate_accepted_tasks,
) -> str:
    """Apply a guarded, request-serialized decision and return its bounded JSON receipt."""
    guard_err = _guard()
    if guard_err:
        return _err(guard_err)
    invalidate_quick_discovery_cache()

    assert paths is not None  # Resolved by the request-lock wrapper.
    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))
    dec_kind, dec_err = _parse_enum(DecisionKind, decision, "decision")
    if dec_err:
        return _err(dec_err)
    if superseded_by is not None and dec_kind != DecisionKind.SUPERSEDE:
        return _err("superseded_by is only allowed with decision='supersede'")
    if tool_budget_mode is not None and tool_budget_mode not in _TOOL_BUDGET_MODES:
        return _err(_INVALID_BUDGET_MODE)
    budget_requested = (
        tool_budget_mode is not None
        or max_tool_calls is not None
        or timeout_s is not None
        or tool_idle_timeout_s is not None
        or reasoning_timeout_s is not None
        or bool(reset_max_tool_calls)
    )
    if budget_requested and dec_kind not in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
        return _err(
            "tool_budget_mode/max_tool_calls/reset_max_tool_calls/timeout overrides are only allowed with "
            f"decision='continue' or 'reroute' (got {dec_kind.value!r})."
        )
    if reset_max_tool_calls and max_tool_calls is not None:
        return _err("reset_max_tool_calls=True cannot be combined with an explicit max_tool_calls.")
    validated_budget, budget_err = _validated_tool_budget_args(
        max_tool_calls=max_tool_calls,
        timeout_s=timeout_s,
        tool_idle_timeout_s=tool_idle_timeout_s,
        reasoning_timeout_s=reasoning_timeout_s,
    )
    if budget_err is not None:
        return _err(budget_err)
    if expand_write_scope is not None:
        if dec_kind != DecisionKind.CONTINUE:
            return _err("expand_write_scope is only allowed with decision='continue'.")
        if not isinstance(expand_write_scope, list):
            return _err("invalid_write_scope", detail="expand_write_scope must be a list of paths.")
    norm_verify_scope = str(verify_scope or "auto").strip().lower()
    if norm_verify_scope not in ("auto", "full", "incremental"):
        return _err(
            f"Invalid verify_scope '{verify_scope}'. Allowed: auto, full, incremental."
        )
    normalized_adjudications, adjudication_err = _normalized_adjudications(adjudicate_findings)
    if adjudication_err is not None:
        return _err("invalid_finding_adjudication", detail=adjudication_err)
    try:
        expected_revision = int(revision)
    except (TypeError, ValueError):
        return _err(f"Invalid revision '{revision}'.")

    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    task_row = ledger.get_task(task_id)
    if task_row is None or task_row["run_id"] != run_id:
        return _err(f"Task '{task_id}' not found in run '{run_id}'.")
    async_request = None
    if integration_mode not in ("sync", "async"):
        return _err("invalid_integration_mode")
    if integration_mode == "async" or idempotency_key is not None:
        if not isinstance(idempotency_key, str) or not idempotency_key.strip():
            return _err("idempotency_key_required")
        request_fields = [run_id, task_id, expected_revision, dec_kind.value, feedback, reroute_agent, handoff_mode,
                   rework_reason, escalate_tier, override_reason, defer_integration_verify, failure_attribution,
                   norm_verify_scope, normalized_adjudications, integration_mode]
        digest = hashlib.sha256(json.dumps(request_fields, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        try:
            if prior := ledger.decision_receipt(run_id, idempotency_key, digest):
                return prior
        except ConflictError as exc:
            return _err(str(exc))
        if integration_mode != "async" or dec_kind != DecisionKind.ACCEPT or defer_integration_verify or task_row["access"] != "write":
            return _err("invalid_async_accept")
        rollout, diag = load_perf_rollout_config_with_diagnostics(paths)
        if diag or not rollout.async_integration:
            return _err("async_integration_disabled", detail=diag or "PerfRolloutConfig.async_integration is false.")
        if not ledger.is_feature_capability_compatible("async_integration"):
            return _err(
                "async_integration_capability_mismatch",
                detail="feature_capabilities entry for async_integration is missing or incompatible.",
            )
        async_request = (idempotency_key, digest, norm_verify_scope)
    if int(task_row["revision"]) != expected_revision:
        # Cheap pre-CAS check: stale requests never build (or overwrite) handoff artifacts.
        return _err(
            f"Revision mismatch for task '{task_id}': expected {expected_revision}, actual {task_row['revision']}."
        )
    run_row = ledger.get_run(run_id)

    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except ValidationError as exc:
        return _err(f"Stored brief is invalid: {str(exc)[:200]}")
    new_brief: TaskBrief | None = None
    new_agent_id: str | None = None
    new_family: str | None = None
    new_agent_family: str | None = None
    new_model: str | None = None
    new_effort: str | None = None
    new_meta: dict[str, Any] = {}
    handoff_ref: str | None = None
    handoff: Any = None
    handoff_unique = False
    prepared_patch: Path | None = None
    precomputed_carry_patch_path: Path | None = None

    def discard_unpublished_handoff() -> None:
        _discard_handoff(
            handoff if handoff_unique else None, precomputed_carry_patch_path, prepared_patch=prepared_patch,
        )

    escalated_from: str | None = None
    diversity_warning: str | None = None
    explicit_override = str(override_reason or "").strip()
    expanded_scope: list[str] = []
    expand_added: list[str] = []
    expand_risk: RiskLevel | None = None
    risk_ratchet_events: list[dict[str, str]] = []

    if (
        expand_write_scope is not None
        and dec_kind == DecisionKind.CONTINUE
        and brief.access != AccessMode.WRITE
    ):
        return _err(
            "expand_write_scope requires a write task; read-only tasks cannot expand write scope."
        )

    if dec_kind == DecisionKind.CONTINUE:
        eff_risk = RiskLevel(ledger.get_effective_risk(task_id, default_risk=brief.risk.value))
        if brief.risk == RiskLevel.CRITICAL:
            eff_risk = RiskLevel.CRITICAL
        if expand_write_scope:
            if run_row is None:
                return _err(f"Run '{run_id}' not found.")
            contract_root = _resolve_run_project_root(run_row)
            if contract_root is None:
                return _err(f"Run '{run_id}' has no usable project_root for write-scope triage.")
            contract = services.cached_contract(contract_root)
            expanded_scope, expand_added, scope_err = _expand_write_scope(
                brief.write_scope, expand_write_scope, contract
            )
            if scope_err is not None:
                return _err("invalid_write_scope", detail=scope_err)
            if expand_added:
                conflicts = _expanded_scope_conflicts(
                    ledger, run_id, task_id, brief, expanded_scope
                )
                if conflicts:
                    return cap_mcp_json(
                        {
                            "ok": False,
                            "error": "write_scope_conflict",
                            "message": (
                                "expanded write_scope overlaps active write task(s) without "
                                f"`depends_on`: {conflicts}"
                            )[:600],
                            "conflicts": _shorten(conflicts, 160),
                        }
                    )
                candidate_brief = brief.model_copy(update={"write_scope": expanded_scope})
                triage_root = contract_root if contract_root.is_dir() else None
                triage = services.triage(
                    candidate_brief, project_root=triage_root, contract=contract
                )
                # Only the highest signal can raise the risk in descending order.
                signal = max(triage.signals, key=lambda item: _RISK_RANK[item.risk], default=None)
                if signal is not None and _RISK_RANK[signal.risk] > _RISK_RANK[eff_risk]:
                    risk_ratchet_events.append({
                        "trigger_id": signal.signal_id, "old_risk": eff_risk.value, "new_risk": signal.risk.value,
                        "evidence_ref": signal.evidence, "detail": signal.reason,
                    })
                expanded_risk = triage.risk_static
                if _RISK_RANK[expanded_risk] > _RISK_RANK[eff_risk]:
                    eff_risk = expanded_risk
                expand_risk = eff_risk
            else:
                expand_risk = eff_risk
        if eff_risk == RiskLevel.CRITICAL:
            cur_agent_id = str(task_row.get("agent_id") or "")
            discovered_agents = services.discovery(ledger, paths=paths).discover(mode="quick")
            cur_agent = next((a for a in discovered_agents if a.agent_id == cur_agent_id), None)
            if cur_agent is None and cur_agent_id and hasattr(ledger, "get_agent_record"):
                cur_agent = ledger.get_agent_record(cur_agent_id)
            stored_model = str(task_row.get("model") or "").strip()
            stored_channel = task_row.get("provider_channel")
            if cur_agent is None:
                return _err(
                    f"Task '{task_id}' ratcheted to RiskLevel.CRITICAL (requires flagship + xhigh), "
                    f"but current agent '{cur_agent_id or 'unknown'}' was not found in discovery or ledger; "
                    "use decision='reroute'."
                )
            if stored_model:
                cur_opt = _exact_model_option(cur_agent, stored_model, stored_channel)
            else:
                cur_opt = (
                    _exact_model_option(cur_agent, cur_agent.default_model, stored_channel)
                    if cur_agent.default_model
                    else None
                )
                if cur_opt is None and len(cur_agent.model_options) == 1:
                    cur_opt = cur_agent.model_options[0]
            if cur_opt is None:
                return _err(
                    f"Task '{task_id}' ratcheted to RiskLevel.CRITICAL (requires flagship + xhigh), "
                    f"but stored model '{stored_model or cur_agent_id}' is not present in "
                    f"'{cur_agent_id}' model_options; use decision='reroute'."
                )
            if cur_opt.tier != ModelTier.FLAGSHIP:
                return _err(
                    f"Task '{task_id}' ratcheted to RiskLevel.CRITICAL (requires flagship + xhigh), "
                    f"but current model '{cur_opt.slug}' has tier '{cur_opt.tier.value}'; "
                    "use decision='reroute'."
                )
            allowed_efforts = list(cur_opt.efforts or cur_agent.efforts or [])
            native_exempt = False
            if cur_agent_id == "native:self":
                policy, _, policy_err = load_routing_policy_safe(paths)
                if policy_err:
                    return _err(policy_err)
                if cur_agent.executor != ExecutorKind.NATIVE:
                    return _err(_NATIVE_EFFORT_HINT)
                native_exempt = policy.native_critical_eligible
            resolved_effort, effort_ok = resolve_effort_for_option(
                allowed_efforts, "xhigh", "xhigh", native_exempt=native_exempt
            )
            if not effort_ok:
                if cur_agent_id == "native:self":
                    return _err(_NATIVE_EFFORT_HINT)
                return _err(
                    f"Task '{task_id}' ratcheted to RiskLevel.CRITICAL (requires flagship + xhigh), "
                    f"but current model '{cur_opt.slug}' cannot run at 'xhigh'; "
                    "use decision='reroute'."
                )
            new_effort = resolved_effort
            brief.effort = new_effort
        brief.session_mode = "resume"
        brief.resume_session_id = task_row.get("session_id")
        if expand_added:
            brief.write_scope = expanded_scope
            if expand_risk is not None:
                # Upward-only: `expand_risk` is `max(previous_effective, expanded_static)`.
                brief.risk = expand_risk
        new_brief = brief
    elif dec_kind == DecisionKind.REROUTE:
        policy, _, policy_err = load_routing_policy_safe(paths)
        if policy_err:
            return _err(policy_err)
        discovery = services.discovery(ledger, paths=paths)
        router = services.router(ledger, paths=paths)
        agents = discovery.discover(mode="quick")

        prev_kind = _previous_failure_kind(task_row)
        channel_failure = prev_kind in _CHANNEL_FAILURES
        timeout_failure = prev_kind in _TIMEOUT_FAILURES
        infra_failure = prev_kind in _INFRA_FAILURES
        is_review = brief.role == TaskRole.VERIFY_REVIEW
        target = brief.review_target if is_review else None
        live_authors = collect_target_author_families(
            ledger.list_tasks(run_id), target=target,
            merged_log_ids=(r["task_id"] for r in ledger.list_integrations(run_id) if r["status"] == "merged"),
            host_native_family=resolve_host_native_family(paths)[0] if target == "workspace_diff" else None,
        ) if target else frozenset()
        plan = plan_reroute_exclusions(
            task_row=task_row, brief=brief, prev_failure_kind=prev_kind,
            live_author_families=live_authors, reroute_agent=reroute_agent or "auto",
        )

        verified_auto_bytes: bytes | None = None
        norm_handoff = str(handoff_mode or "clean_base").strip().lower()
        safe_handoff_mode: Literal["clean_base", "carry_diff"]
        if norm_handoff == "auto":
            safe_handoff_mode, _auto_diff_path, verified_auto_bytes = services.resolve_handoff(
                task_row, paths=paths
            )
        elif norm_handoff == "carry_diff":
            safe_handoff_mode = "carry_diff"
        else:
            safe_handoff_mode = "clean_base"
        token = uuid.uuid4().hex[:8]
        handoff_kwargs = _supported_kwargs(services.build_handoff, unique_token=token)
        handoff_unique = "unique_token" in handoff_kwargs
        handoff_task_row = task_row
        if norm_handoff == "auto":
            # Prevent `build_reroute_handoff` from re-reading `diff_artifact_ref` on disk:
            # `_resolve_auto_handoff_bytes` already performed the single descriptor-bound read.
            handoff_task_row = dict(task_row)
            raw_res = handoff_task_row.get("result_json")
            if isinstance(raw_res, str) and raw_res.strip():
                try:
                    parsed_res = json.loads(raw_res)
                    if isinstance(parsed_res, dict) and isinstance(parsed_res.get("observed"), dict):
                        obs_copy = dict(parsed_res["observed"])
                        obs_copy.pop("diff_artifact_ref", None)
                        parsed_res["observed"] = obs_copy
                        handoff_task_row["result_json"] = json.dumps(parsed_res)
                except (TypeError, ValueError, RecursionError):
                    pass
        final_handoff_mode: Literal["clean_base", "carry_diff"] = safe_handoff_mode
        prepared_binding = None
        carried_families: set[str] = set()
        if final_handoff_mode == "carry_diff":
            # Resolve and materialize the patch first; the handoff doc must describe the state that
            # the next worker will actually inherit.
            prepared_patch = _prepare_reroute_carry_patch(
                task_row,
                run_id=run_id,
                base_commit=run_row.get("base_commit") if run_row else None,
                paths=paths,
                token=token,
                verified_bytes=verified_auto_bytes if norm_handoff == "auto" else None,
            )
            if prepared_patch is not None:
                # Only the token-scoped export belongs to this request. Preserve supplied patches.
                if prepared_patch != _request_carry_patch_path(
                    paths, run_id, task_id, int(task_row.get("attempt") or 0), token,
                ):
                    precomputed_carry_patch_path = prepared_patch
                prepared_binding = _reroute_carry_binding(prepared_patch, task_row)
            if prepared_binding is None:
                discard_unpublished_handoff()
                prepared_patch = None
                final_handoff_mode = "clean_base"
            else:
                carried_families.update(extract_task_author_families(task_row))
                carried_families.update(prepared_binding.get("author_families") or [])
                handoff_task_row = {**handoff_task_row, "author_families_json": json.dumps(sorted(carried_families))}
        precomputed_kwargs: dict[str, Any] = {}
        if final_handoff_mode == "carry_diff" and prepared_patch is not None:
            precomputed_kwargs["precomputed_carry_patch_path"] = prepared_patch
        try:
            handoff = services.build_handoff(
                run_id=run_id,
                task_row=handoff_task_row,
                feedback=feedback,
                handoff_mode=final_handoff_mode,
                effective_handoff_mode=final_handoff_mode,
                base_commit=run_row.get("base_commit") if run_row else None,
                paths=paths,
                **handoff_kwargs,
                **precomputed_kwargs,
            )
        except (OSError, ValueError, RuntimeError) as exc:
            discard_unpublished_handoff()
            return _err(f"Failed to build reroute handoff: {exc}")
        if final_handoff_mode == "carry_diff":
            if prepared_patch is not None and (norm_handoff == "auto" or not handoff.carry_patch_path):
                # `auto` MUST publish the single-FD verified bytes; never trust the builder's own
                # worktree re-export (which could observe a post-verification disk swap).
                handoff.carry_patch_path = str(prepared_patch)
            binding = None
            if handoff.carry_patch_path:
                cpath = Path(handoff.carry_patch_path)
                binding = _reroute_carry_binding(cpath, task_row)
                if binding and prepared_binding and binding["patch_sha256"] != prepared_binding["patch_sha256"]:
                    binding = None
            if binding is not None:
                carried_families.update(binding.get("author_families") or [])
            else:
                # The builder could not attach the preflight patch (e.g. worktree raced away). Rebuild
                # a truthful clean-base handoff instead of returning carry_diff text with no patch.
                _discard_handoff(handoff, precomputed_carry_patch_path, prepared_patch=prepared_patch)
                prepared_patch = None
                final_handoff_mode = "clean_base"
                try:
                    handoff = services.build_handoff(
                        run_id=run_id,
                        task_row=handoff_task_row,
                        feedback=feedback,
                        handoff_mode="clean_base",
                        effective_handoff_mode="clean_base",
                        base_commit=run_row.get("base_commit") if run_row else None,
                        paths=paths,
                        **handoff_kwargs,
                    )
                except (OSError, ValueError, RuntimeError) as exc:
                    discard_unpublished_handoff()
                    return _err(f"Failed to build reroute handoff: {exc}")
        if final_handoff_mode == "clean_base":
            handoff.carry_patch_path = None
        safe_handoff_mode = final_handoff_mode
        handoff_ref = str(handoff.handoff_doc_path)

        brief.session_mode = "fresh"
        brief.resume_session_id = None
        brief.handoff_mode = safe_handoff_mode
        brief.carry_patch_path = handoff.carry_patch_path
        # Carry-diff inherits historical bytes, so every prior author family stays excluded from a
        # later blind review. Clean-base starts from the verified base and drops that history.
        brief.carried_author_families = sorted(carried_families) if safe_handoff_mode == "carry_diff" else []
        brief.agent = reroute_agent or "auto"
        if brief.agent != str(task_row["agent_id"]):
            # Model/provider pins belong to the previous agent; let the router pick anew.
            brief.model = None
            brief.provider = None
            brief.provider_channel = None

        # Quality rework -> optional tier escalation (never for lease/channel/infra outages).
        if (escalate_tier or rework_reason.strip()) and not infra_failure:
            current = (
                _normalize_tier(brief.tier)
                or _normalize_tier(task_row.get("tier"))
                or _infer_tier_from_slug(task_row.get("model"), paths)
            )
            if current is not None:
                escalated = _escalate(current)
                if escalated != current:
                    escalated_from = current
                brief.tier = escalated
                brief.model = None
        if explicit_override:
            brief.override_reason = explicit_override
        if brief.agent == "auto" and not (brief.override_reason or "").strip():
            floor = policy.effective_min_tier(brief.role)
            if brief.tier in _TIER_ORDER and _TIER_ORDER.index(brief.tier) > _TIER_ORDER.index(floor):
                brief.tier = floor.value
            min_effort = policy.effective_min_effort(brief.role)
            if min_effort and brief.effort in EFFORT_RANK and EFFORT_RANK[brief.effort] < EFFORT_RANK[min_effort]:
                brief.effort = min_effort

        brief.exclude_families = sorted(plan.persisted_exclude_families)
        owned_refs: list[str] = []
        kept_refs: list[str] = []
        for ref in brief.upstream_refs:
            if _is_handoff_artifact_ref(ref, run_dir=paths.runs_dir / run_id, task_id=task_id):
                owned_refs.append(ref)
            else:
                kept_refs.append(ref)
        prior_ref = owned_refs[0] if len(owned_refs) == 1 else None
        _apply_reroute_context(brief, handoff.handoff_summary, rework_reason, prior_ref=prior_ref, new_ref=handoff_ref)
        brief.upstream_refs = [*kept_refs, handoff_ref]

        effective_reroute_risk = RiskLevel(
            ledger.get_effective_risk(task_id, default_risk=brief.risk.value)
        )
        # Reroutes must satisfy hard exclusions even if the original route used a safety waiver.
        reroute_brief = brief.model_copy(update={"risk": effective_reroute_risk, "safety_override_reason": None})
        probe_exclusions = sorted(plan.hard_exclude | plan.soft_avoid)

        if brief.agent == "auto" and timeout_failure:
            orig_tier = (
                _normalize_tier(task_row.get("tier"))
                or _infer_tier_from_slug(task_row.get("model"), paths)
                or _normalize_tier(brief.tier)
            )
            brief_tier_norm = _normalize_tier(brief.tier)
            route_brief = (
                reroute_brief.model_copy(update={"tier": orig_tier})
                if (
                    not escalate_tier
                    and orig_tier is not None
                    and brief_tier_norm is not None
                    and _TIER_RANK.get(brief_tier_norm, -1) > _TIER_RANK.get(orig_tier, 99)
                )
                else reroute_brief
            )
            probe_routed = None
            if plan.soft_avoid:
                probe_brief = route_brief.model_copy(update={"exclude_families": probe_exclusions})
                probe_routed = router.route(probe_brief, agents)
            probe_tier = (
                _normalize_tier(_route_meta(probe_routed).get("tier"))
                if probe_routed is not None and probe_routed.selected_agent is not None
                else None
            )
            probe_acceptable = (
                probe_routed is not None
                and probe_routed.selected_agent is not None
                and (escalate_tier or orig_tier is None or probe_tier == orig_tier)
            )
            baseline_routed = None
            if probe_acceptable and orig_tier is None and not escalate_tier:
                # Even without a recorded tier, never silently upgrade above what the original brief would pick.
                baseline_routed = router.route(route_brief, agents)
                baseline_tier = (
                    _normalize_tier(_route_meta(baseline_routed).get("tier"))
                    if baseline_routed.selected_agent is not None
                    else None
                )
                if (
                    baseline_tier is not None
                    and probe_tier is not None
                    and _TIER_RANK.get(probe_tier, 99) > _TIER_RANK.get(baseline_tier, 99)
                ):
                    probe_acceptable = False
            if probe_acceptable and probe_routed is not None:
                routed = probe_routed
            else:
                routed = baseline_routed if baseline_routed is not None else router.route(route_brief, agents)
                if routed.selected_agent is not None:
                    sel_meta = _route_meta(routed)
                    sel_family = sel_meta["family"] or routed.selected_agent.family
                    sel_tier = _normalize_tier(sel_meta.get("tier"))
                    if (
                        not escalate_tier
                        and orig_tier is not None
                        and sel_tier is not None
                        and _TIER_RANK.get(sel_tier, 99) > _TIER_RANK.get(orig_tier, 99)
                    ):
                        discard_unpublished_handoff()
                        return _err(
                            f"No healthy candidate at tier '{orig_tier}' after {prev_kind}; "
                            "pass escalate_tier=True to upgrade."
                        )
                    if normalize_family(sel_family) in plan.soft_avoid:
                        reason_note = (
                            f"no alternate healthy family at tier '{orig_tier}'"
                            if orig_tier and probe_tier and probe_tier != orig_tier
                            else "no alternate healthy family available"
                        )
                        diversity_warning = (
                            f"Reroute after {prev_kind}: {reason_note}; "
                            f"retrying on remaining healthy family '{sel_family}'"
                            + (f" at tier '{sel_tier}'." if sel_tier else ".")
                        )
        elif plan.soft_avoid:
            routed = router.route(reroute_brief.model_copy(update={"exclude_families": probe_exclusions}), agents)
            if routed.selected_agent is None:
                routed = router.route(reroute_brief, agents)
                diversity_warning = "No alternate healthy family available. Retrying the previous family."
        else:
            routed = router.route(reroute_brief, agents)
        if routed.selected_agent is not None and brief.agent == "auto" and channel_failure and not is_review:
            meta_try = _route_meta(routed)
            same_agent = routed.selected_agent.agent_id == str(task_row["agent_id"])
            prev_channel = task_row.get("provider_channel")
            same_channel = prev_channel is None or meta_try["channel"] in (None, prev_channel)
            if same_agent and same_channel:
                discard_unpublished_handoff()
                return _err("No alternate healthy channel available for reroute.")

        if routed.selected_agent is not None:
            sel_family = _route_meta(routed)["family"] or routed.selected_agent.family
            verdict = evaluate_reviewer_independence(
                task_family=sel_family, observed_family=sel_family, author_families=plan.hard_exclude,
                agent_family=routed.selected_agent.family,
                observed_independence=getattr(routed, "review_independence", "independent"),
                require_non_empty_authors=bool(target),
            )
            if (is_review or plan.hard_exclude) and not verdict.independent:
                discard_unpublished_handoff()
                return _err(
                    f"No independent agent available for reroute (selected family '{sel_family}' is excluded).",
                    exclude_families=brief.exclude_families[:6],
                )
        if routed.selected_agent is None:
            discard_unpublished_handoff()
            return _err(_route_failure(routed, reroute_brief, "No alternate agent available for reroute."))
        new_meta = _route_meta(routed)
        if effective_reroute_risk == RiskLevel.CRITICAL or brief.risk == RiskLevel.CRITICAL:
            if error := _critical_route_error(
                routed.selected_agent, routed.selected_model, routed.selected_effort, new_meta, policy,
            ):
                discard_unpublished_handoff()
                return _err(error)
        new_agent_id = routed.selected_agent.agent_id
        new_agent_family = routed.selected_agent.family
        new_brief = brief.model_copy(update={"prepared_adapter": routed.selected_agent.adapter or new_agent_id})
        new_family = new_meta["family"] or routed.selected_agent.family
        new_model = routed.selected_model
        new_effort = routed.selected_effort

    rebind: tuple[str, str] | None = None
    if new_brief is not None and dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
        # Apply the P5 tool-budget overrides to the persisted brief. These fields are deliberately
        # OUTSIDE `_spec_view()`: a budget-only reroute is not a revised spec attempt.
        budget_update: dict[str, Any] = {}
        if tool_budget_mode is not None:
            budget_update["tool_budget_mode"] = tool_budget_mode
        if reset_max_tool_calls:
            budget_update["max_tool_calls"] = None
        elif "max_tool_calls" in validated_budget:
            budget_update["max_tool_calls"] = validated_budget["max_tool_calls"]
        for _budget_field in ("timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s"):
            if _budget_field in validated_budget:
                budget_update[_budget_field] = validated_budget[_budget_field]
        if budget_update:
            new_brief = TaskBrief.model_validate(
                {**new_brief.model_dump(mode="python"), **budget_update}
            )
        group_name = parse_competing_group_target(new_brief.review_target)
        if new_brief.role == TaskRole.VERIFY_REVIEW and group_name is not None:
            if new_brief.files:
                discard_unpublished_handoff()
                return _err("Competing-group judges require an anonymous arena view. Omit files and prepare again.")
            try:
                pack, _ = build_competing_group_blind_pack(
                    run_id, group_name=group_name, ledger=ledger, paths=paths, rubric=_arena_rubric(new_brief),
                    update_latest_pointer=False,
                )
                rebind = group_name, pack.arena_binding_sha256
            except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error, SubprocessError):
                discard_unpublished_handoff()
                return _err("arena_rebind_failed")
            new_brief.upstream_refs = [
                ref for ref in new_brief.upstream_refs
                if not Path(ref).name.startswith(f"blind-arena-{group_name}-")
            ] + [str(pack.pack_path)]
            new_brief.exclude_families = sorted(set(new_brief.exclude_families) | set(pack.implementer_families))

    extra_kwargs: dict[str, Any] = {}
    if dec_kind == DecisionKind.REROUTE:
        clear_session = (
            new_meta.get("channel") != task_row.get("provider_channel")
            or new_agent_id != task_row.get("agent_id")
        )
        extra_kwargs = _supported_kwargs(
            ledger.record_decision,
            new_agent_family=new_agent_family,
            new_provider=new_meta.get("provider"),
            new_provider_channel=new_meta.get("channel"),
            new_account_fingerprint=new_meta.get("account"),
            new_tier=new_meta.get("tier"),
            clear_session=clear_session,
            spec_changed=_reroute_spec_changed(
                task_row, new_brief, new_tier=new_meta.get("tier"), rework_reason=rework_reason,
                escalated_from=escalated_from,
            ),
        )
    if dec_kind == DecisionKind.ACCEPT and run_row is not None:
        contract = services.contract(Path(run_row["project_root"]))
        extra_kwargs.update(
            _supported_kwargs(
                ledger.record_decision,
                regression_test_paths=list(contract.verification.regression_test_paths),
            )
        )
    if dec_kind == DecisionKind.CONTINUE and expand_added:
        extra_kwargs.update(
            _supported_kwargs(ledger.record_decision, spec_changed=True, expanded_write_scope=expand_added)
        )
    if explicit_override:
        extra_kwargs.update(_supported_kwargs(ledger.record_decision, override_reason=explicit_override))
    if async_request:
        extra_kwargs["async_request"] = async_request

    liveness_strike = None
    if dec_kind == DecisionKind.CANCEL and str(failure_attribution or "").strip().casefold() == "hang":
        agent_id = str(task_row.get("agent_id") or "")
        agent_record = ledger.get_agent_record(agent_id) if agent_id else None
        model = task_row.get("model")
        version: str | None = None
        if agent_record is not None:
            version = agent_record.version
            model = model or agent_record.default_model
        liveness_strike = {
            "key": liveness_breaker_key(agent_id, version, model, task_row.get("effort")),
            "failure_kind": FailureKind.IDLE_TIMEOUT,
            "reason": "Explicit cancel with failure_attribution='hang'.",
        }
        extra_kwargs.update(_supported_kwargs(
            ledger.record_decision, liveness_strike_recorder=_record_decision_liveness_strike,
        ))

    try:
        updated = ledger.record_decision(
            run_id=run_id,
            task_id=task_id,
            expected_revision=expected_revision,
            decision=dec_kind,
            feedback=feedback,
            new_brief=new_brief,
            new_agent_id=new_agent_id,
            new_family=new_family,
            new_model=new_model,
            new_effort=new_effort,
            adjudications=normalized_adjudications or None,
            risk_ratchet_events=risk_ratchet_events or None,
            liveness_strike=liveness_strike,
            superseded_by=superseded_by,
            **extra_kwargs,
        )
    except (ConflictError, KeyError, ValueError) as exc:
        discard_unpublished_handoff()
        if isinstance(exc, ConflictError) and str(exc).startswith("run_retry_budget_exhausted"):
            budget = _run_retry_budget(ledger, run_id)
            if budget is not None:
                return _err(str(exc), error_code="run_retry_budget_exhausted", run_retry_budget=budget)
            return _err(str(exc), error_code="run_retry_budget_exhausted")
        return _err(str(exc))
    invalidate_quick_discovery_cache()

    marker_error = None
    if rebind is not None:
        try:
            publish_latest_arena_binding(paths.runs_dir / run_id, *rebind)
        except (OSError, ValueError) as exc:
            marker_error = str(exc)[:200]
    if dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE) and (
        task_row.get("competing_group") or brief.competing_group or ""
    ).strip():
        try:
            mark_arena_snapshots_superseded(
                paths.runs_dir / run_id, task_id, attempt=int(task_row["attempt"]), at=utc_now_iso(),
            )
        except OSError as exc:
            # The decision is committed. Live membership/attempt checks still fence the old binding.
            marker_error = str(exc)[:200]

    adjudications_recorded = len(normalized_adjudications)
    if adjudications_recorded:
        _clear_prepare_caches()

    if dec_kind in (DecisionKind.ACKNOWLEDGE_FINDINGS, DecisionKind.SUPERSEDE):
        try:
            run_after = ledger.get_run(run_id) or run_row
            if run_after is not None:
                mission_breakers = _mission_breaker_kwargs(ledger, paths)
                update_mission_file(
                    paths.runs_dir / run_id,
                    run=run_after,
                    tasks=ledger.list_tasks(run_id),
                    breakers=mission_breakers["breakers"],
                    disabled_agents=mission_breakers["disabled_agents"],
                    write_recovery=True,
                )
        except (OSError, KeyError, TypeError, ValueError):
            pass
    elif dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE, DecisionKind.CANCEL):
        _refresh_decision_recovery(ledger, paths, run_id)

    integration_info: dict[str, Any] | None = None
    if async_request:
        from oh_bros.execution.integration_jobs import spawn_integration_drain

        receipt = str(updated["async_receipt"])
        if "task_id" in updated:
            spawn_integration_drain(run_id, json.loads(receipt)["job_id"], paths=paths)
        return receipt
    if dec_kind == DecisionKind.ACCEPT:
        try:
            int_res = _integrate(
                run_id,
                ledger=ledger,
                paths=paths,
                defer_verification=defer_integration_verify,
                **_supported_kwargs(_integrate, verify_scope=norm_verify_scope),
            )
        except Exception as exc:  # decision already committed; never trigger CAS retries
            payload = {
                "ok": True,
                "task_id": task_id,
                "decision": "accept",
                "state": updated["state"],
                "revision": updated["revision"],
                "ready_tasks": services.ready_tasks(ledger.list_tasks(run_id)),
                "integration_error": str(exc)[:600],
            }
            if adjudications_recorded:
                payload["adjudications_recorded"] = adjudications_recorded
            return cap_mcp_json(payload)
        finally:
            _refresh_decision_recovery(ledger, paths, run_id)
        integration_info = {
            "merged": int_res.merged_tasks,
            "pending_deps": int_res.pending_deps_tasks,
            "branch": int_res.integration_branch,
            "conflicts": int_res.conflicts,
            "verification_passed": int_res.verification_passed,
            "verification_detail": int_res.verification_detail,
            "verification_runs_count": int_res.verification_runs_count,
            "verification_deferred": int_res.verification_deferred,
            "verification_level": str(getattr(int_res, "verification_level", "full")),
        }
        # A read-only accept after an earlier `defer_integration_verify=True` write accept performs no
        # verification itself, so `IntegrationOutcome.verification_passed` defaults to True. Never report
        # that as proof for already-integrated write tasks that still lack a passing ledger proof row.
        if (
            int_res.verification_passed
            and not int_res.verification_deferred
            and int_res.verification_runs_count == 0
        ):
            integrated_writes = False
            for task in ledger.list_tasks(run_id):
                if not task.get("integrated"):
                    continue
                try:
                    brief_now = TaskBrief.model_validate_json(str(task.get("brief_json") or ""))
                except (ValidationError, TypeError, ValueError):
                    continue
                if brief_now.access == AccessMode.WRITE:
                    integrated_writes = True
                    break
            if integrated_writes:
                run_after = ledger.get_run(run_id)
                try:
                    proof_ok = bool(
                        services.release_gate(run_after, paths.runs_dir / run_id, ledger)["proof_ok"]
                    ) if run_after is not None else False
                except (OSError, ValueError, RuntimeError, KeyError):
                    proof_ok = False
                if not proof_ok:
                    integration_info["verification_passed"] = False
                    integration_info["verification_detail"] = (
                        "Verification pending: integrated write tasks lack a passing integration verification proof."
                    )

    exec_cmd = (
        _resolve_exec_command(task_id)
        if dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE)
        else None
    )
    response: dict[str, Any] = {
        "ok": True,
        "task_id": task_id,
        "decision": dec_kind.value,
        "state": updated["state"],
        "revision": updated["revision"],
        "agent": updated["agent_id"],
        "handoff_ref": handoff_ref,
        "integration": integration_info,
        "exec_command": exec_cmd,
        "ready_tasks": services.ready_tasks(ledger.list_tasks(run_id)),
    }
    if dec_kind == DecisionKind.SUPERSEDE and updated.get("superseded_by"):
        response["superseded_by"] = updated["superseded_by"]
        if updated.get("replacement_revision") is not None:
            response["replacement_revision"] = updated["replacement_revision"]
    if adjudications_recorded:
        response["adjudications_recorded"] = adjudications_recorded
    if dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
        budget = _run_retry_budget(ledger, run_id)
        if budget and int(budget.get("max_run_retries") or 0) > 0:
            response["run_retry_budget"] = budget
    if rebind is not None:
        response["spec_redacted"] = pack.spec_redacted
    if marker_error:
        response["arena_marker_error"] = marker_error
    tool_budget_hint = _decision_tool_budget_hint(task_row)
    if tool_budget_hint is not None:
        response["tool_budget_hint"] = tool_budget_hint
    if dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE) and updated["agent_id"].startswith("native:"):
        response.update(_native_credentials(updated))
        if updated["agent_id"] == "native:self" and brief.access == AccessMode.WRITE:
            meta = paths.runs_dir / run_id / "tasks" / task_id / "native_workspace.json"
            if (dec_kind == DecisionKind.REROUTE or updated.get("prompt_path") != str(meta)
                    or not meta.is_file() or not updated.get("worktree_path") or not Path(updated["worktree_path"]).is_dir()):
                if run_row is None:
                    return _err(f"Run '{run_id}' not found", task_id=task_id, revision=updated["revision"])
                try:
                    updated = services.native_workspace(updated, run_row, brief, ledger=ledger, paths=paths)
                except (sqlite3.Error, ValueError, OSError, RuntimeError, SubprocessError) as exc:
                    return _err(f"Native workspace preparation failed: {exc}", task_id=task_id, revision=updated["revision"])
        elif brief.access == AccessMode.READ_ONLY and run_row is not None:
            try:
                updated = native_verify.prepare_native_read_workspace(
                    updated, run_row, new_brief or brief, ledger=ledger, paths=paths,
                )
            except (sqlite3.Error, ValueError, OSError, RuntimeError) as exc:
                return _err(f"Native read workspace preparation failed: {exc}", task_id=task_id, revision=updated["revision"])
        response.update(_dispatch_fields(updated))
    if run_row and task_row.get("worktree_path") and dec_kind in (
        DecisionKind.CONTINUE, DecisionKind.REROUTE, DecisionKind.CANCEL,
    ):
        try:
            native_verify.cleanup_native_read_workspace(task_row, run_row, paths)
        except OSError as exc:
            ledger.enqueue_cleanup(task_row["worktree_path"], "dir_snapshot", str(exc))
    if dec_kind == DecisionKind.CONTINUE and new_effort is not None:
        response["effort"] = updated.get("effort")
        if updated.get("tier") is not None:
            response["tier"] = updated.get("tier")
    if dec_kind == DecisionKind.REROUTE:
        response["tier"] = new_meta.get("tier")
        response["model"] = new_model
        response["effort"] = new_effort
        if routed.policy_override:
            response["policy_override"] = True
        if routed.degraded_reason is not None:
            response["degraded"] = routed.degraded_reason
        response["provider_channel"] = new_meta.get("channel")
        if escalated_from:
            response["escalated_from"] = escalated_from
        if diversity_warning:
            response["diversity_warning"] = diversity_warning
    if expand_write_scope:
        response["expanded_write_scope"] = list(expanded_scope)
        if expand_added:
            response["added_write_scope"] = list(expand_added)
        if expand_risk is not None:
            response["risk_effective"] = expand_risk.value
    return services.cap_receipt(response)
