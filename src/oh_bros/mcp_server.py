"""Stateless 9-tool MCP server (`oh-bros-mcp`) with strict <=4 KiB UTF-8 payload cap.

Tools:
1. oh_bros_discover      - <200ms incremental L0 + L0-L3 probes + 3-state circuit breakers,
                           compact `models_by_tier` + family->channel index, full roster via `roster_ref`
2. oh_bros_prepare       - idempotent task registration, tier/channel routing, write-scope lock,
                           cross-run warnings, blind review pack builder (`integration|workspace_diff|task_id`)
3. oh_bros_status        - compact ledger digest + MISSION.md sync
4. oh_bros_decide        - accept (auto topological integration!) | continue | reroute (clean_base default) | cancel
5. oh_bros_artifact      - bounded, escape-aware UTF-8 file pagination (runs directory only)
6. oh_bros_report_submit - unified ledger & telemetry ingestion for native subagents
7. oh_bros_prepare_dag   - register a dependency graph
8. oh_bros_native_ack    - acknowledge native subagent work
9. oh_bros_queue         - inspect and manage the mission queue

MCP App (`oh_bros.ui.app_tools`): `oh_bros_dashboard` opens `ui://oh-bros/dashboard.html`; its 10 `oh_bros_ui_*`
tools are app-only (`_meta.ui.visibility=["app"]`) and are not part of the model-facing contract above.

Security invariants:
- Every mutating / active tool is blocked inside worker processes (`OH_BROS_DEPTH != 0`) AND when the
  server process runs inside an Oh-Bros worker worktree (defense-in-depth for MCP stdio env whitelists).
- Every `run_id` is validated before it is joined into a filesystem path.
- Every enum conversion returns a clean JSON error instead of raising.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil as shutil
import sqlite3
import stat
import sys as sys
import threading
import time as time
from collections import Counter
from contextlib import suppress
from pathlib import Path
from subprocess import CalledProcessError, SubprocessError, TimeoutExpired
from typing import Any, Callable, Literal, cast

import yaml
from pydantic import StrictBool, StrictInt, ValidationError

from oh_bros.adapters.base import env_override_has_value
from oh_bros.adapters.registry import agent_adapter_supports_read_only_offline, resolve_custom_env_overrides
from oh_bros.check_rules import compute_ready_task_ids as _compute_ready_tasks, dep_is_write, parse_task_dependency_ids
from oh_bros.check_rules import normalize_family, path_matches_any
from oh_bros import native_verify, runner, task_ops
from oh_bros.task_ops import (
    _validated_run_id as _validated_run_id,
    _parse_enum as _parse_enum,
    _resolve_run_project_root as _resolve_run_project_root,
    _agent_options as _agent_options,
    routable_options as _routable_options,
    compact_probe as _compact_probe,
    _git_repo_cache as _git_repo_cache,
    _p4_repo_cache as _p4_repo_cache,
    _contract_cache as _contract_cache,
    _clear_prepare_caches as _clear_prepare_caches,
    invalidate_quick_discovery_cache as _invalidate_quick_discovery_cache,
    _quick_discovery_cache_key as _quick_discovery_cache_key,
    _git_head_stamp as _git_head_stamp,
    _p4_config_stamp as _p4_config_stamp,
    _contract_file_stamp as _contract_file_stamp,
    _escalate as _escalate,
    _infer_tier_from_slug as _infer_tier_from_slug,
    _exact_model_option as _exact_model_option,
    _channel_breaker_keys as _channel_breaker_keys,
    _unsafe_write_scope_entry as _unsafe_write_scope_entry,
    _expand_write_scope as _expand_write_scope,
    _expanded_scope_conflicts as _expanded_scope_conflicts,
    _normalized_adjudications as _normalized_adjudications,
    _previous_failure_kind as _previous_failure_kind,
    _decision_tool_budget_hint as _decision_tool_budget_hint,
    _reroute_spec_changed as _reroute_spec_changed,
    _discard_handoff as _discard_handoff,
    _has_any_reparse_component as _has_any_reparse_component,
    _read_fd_all_bounded as _read_fd_all_bounded,
    _has_reparse_under_base as _has_reparse_under_base,
    _read_auto_handoff_bytes_safe as _read_auto_handoff_bytes_safe,
    _resolve_auto_handoff_bytes as _resolve_auto_handoff_bytes,
    _resolve_auto_handoff as _resolve_auto_handoff,
    _is_handoff_artifact_ref as _is_handoff_artifact_ref,
    _replace_handoff_background as _replace_handoff_background,
    _prepare_reroute_carry_patch as _prepare_reroute_carry_patch,
    _unresolved_abs as _unresolved_abs,
    _has_reparse_component_upto as _has_reparse_component_upto,
    _json_bytes as _json_bytes,
    _err as _err,
    _supported_kwargs as _supported_kwargs,
    _shorten as _shorten,
    _same_volume as _same_volume,
    _resolve_exec_command as _resolve_exec_command,
    _native_credentials as _native_credentials,
    _dispatch_fields as _dispatch_fields,
    _optional_int_arg as _optional_int_arg,
    _validated_tool_budget_args as _validated_tool_budget_args,
    _prepare_receipt as _prepare_receipt,
    _normalize_tier as _normalize_tier,
    _selected_option as _selected_option,
    _route_meta as _route_meta,
    _has_invalid_write_scope as _has_invalid_write_scope,
    _transitive_dependency_ancestors as _transitive_dependency_ancestors,
    _same_run_scope_conflicts as _same_run_scope_conflicts,
    _spec_view as _spec_view,
    _cleanup_aborted_prepared_task as _cleanup_aborted_prepared_task,
    _ensure_replay_triage_snapshot as _ensure_replay_triage_snapshot,
    _fit_prepare_dag_payload as _fit_prepare_dag_payload,
    _run_prepare_lock as _run_prepare_lock,
    _serialize_run_prepare as _serialize_run_prepare,
    EXPECTED_AC_ITEM_SCHEMA as EXPECTED_AC_ITEM_SCHEMA,
    _parse_acceptance_criteria as _parse_acceptance_criteria,
    preference_disabled_agents as preference_disabled_agents,
    _mission_breaker_kwargs as _mission_breaker_kwargs,
)
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    BreakerState,
    CircuitBreakerRecord,
    ContextBudgetConfig,
    CredentialStatus,
    FailureKind,
    ModelOption,
    ModelTier,
    NetworkPolicy,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    load_context_budget_config,
    utc_now_iso,
    validate_competing_group_name,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.hooks_cmd import load_host_read_files
from oh_bros.host_family import resolve_host_native_family_status
from oh_bros.native_verify import prepare_native_write_workspace, verify_native_write_submission
from oh_bros.ports import share_legacy_bindings
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, resolve_worktree_root
from oh_bros.quality.arena_delivery import is_arena_review, resolve_bound_arena_pack
from oh_bros.quality.blind_review import (
    ReviewPlan,
    _arena_file,
    _arena_rubric,
    _contract_spec_digest,
    _resolve_git_state_ref,
    _workspace_diff_git,
    arena_group_brief,
    arena_pack_ref,
    arena_pending_judges,
    arena_ref_binding,
    build_blind_review_pack,
    build_competing_group_blind_pack,
    build_git_delta_review_pack_bundle,
    compute_contract_sha256,
    compute_spec_digest,
    is_arena_binding,
    parse_blind_review_pack_metadata,
    parse_competing_group_target,
    plan_review_shards,
    read_arena_snapshot,
    resolve_latest_arena_binding,
)
from oh_bros.quality.handoff import build_reroute_handoff
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.quality.review_pack_meta import (
    _sanitize_spec_text, ac_read_confirmed, ac_sidecar_path, has_delta_pack, legacy_ac_missing, pack_ac_catalog_flag,
    pack_diff_truncated, review_declarative_criteria, verified_ac_body,
)
from oh_bros.quality.review_orchestrator import (
    ConvergenceDecision,
    check_delta_rereview_eligibility,
    evaluate_review_convergence,
    evaluate_review_evidence,
    review_evidence_trusted,
    review_plan_page,
    resolve_expected_read_roots,
    should_dispatch_blind_review,
)
from oh_bros.quality.review_replay import parse_pack_file_list, replay_cited_frozen_checks
from oh_bros.quality.verifier import merge_effective_checks
from oh_bros.recursion_guard import (
    _check_recursion_guard as _check_recursion_guard,
    _cwd_inside_worker_worktree as _cwd_inside_worker_worktree,
    check_recursion_guard as check_recursion_guard,
)
from oh_bros.routing.circuit_breaker import (
    account_breaker_key, channel_breaker_key, liveness_breaker_key, mode_breaker_key,
    model_breaker_key, project_breakers_for_display,
)
from oh_bros.routing.policy import EFFORT_RANK, RoutingPolicy, load_routing_policy_safe, resolve_effort_for_option
from oh_bros.routing.router import Router
from oh_bros.routing.triage import triage_task_brief
from oh_bros.runner import _file_mutex
from oh_bros.runtime_primitives import resolve_model_binding
from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
from oh_bros.storage.host_context import get_run_checkpoint_epoch, record_host_projection_bytes
from oh_bros.storage.host_state import _host_state_exists, host_state_rel_ref, inspect_host_state
from oh_bros.setup_cmd import _agent_is_usable
from oh_bros.storage.artifacts import (
    ARTIFACT_MAX_BYTES,
    MCP_MAX_BYTES,
    cap_mcp_json,
    cap_native_credential_json,
    index_artifact_file,
    is_arena_unblind_artifact,
    is_sensitive_artifact as _is_sensitive_artifact,
    is_secret_bearing_artifact as _is_secret_bearing_artifact,
    read_artifact_section,
    read_artifact_slice,
    write_text_atomic,
)
from oh_bros.storage.dispatch_journal import (
    append_dispatch_event,
    has_unresolved_unknown_dispatch,
)
from oh_bros.storage.human_view import build_reader_brief, parse_current_result, runs_relative_ref, safe_file_uri
from oh_bros.storage.mission_view import (
    build_human_decisions_projection,
    build_run_task_risk_meta,
    compute_task_risk_meta,
    recovery_view_path,
    render_recovery_view,
    split_open_questions,
    update_mission_file,
    write_task_triage_snapshot,
)
from oh_bros.storage.sqlite_ledger import (
    _CREATED_TASK_SINK,
    ConflictError,
    Ledger,
    compute_task_logged_state_digest,
    normalize_project_root,
)
from oh_bros.workspace.feature_partitioner import (
    ContractStageSpec,
    ModuleSlice,
    coalesce_homogeneous_micro_slices,
    extract_coalesced_slice_map,
    validate_and_partition_feature,
)
from oh_bros.workspace import integrator
from oh_bros.workspace.integrator import _evaluate_release_gate, integrate_accepted_tasks
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError,
    _run_git,
    _win32_final_path_for_fd,
    detect_git_repo,
    is_reparse_or_symlink,
    preflight_snapshot_budget,
)
from oh_bros.workspace.perforce import (
    P4DiffParseError,
    P4WorkspaceInfo,
    build_p4_depot_map,
    detect_p4_repo,
    detect_p4_workspace,
    diff_p4_files,
    inspect_p4_concrete_paths,
    list_p4_opened,
    probe_p4_local_path,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.project_root import resolve_logical_workspace_root

_MCPServer: Any
try:
    from mcp.server.mcpserver import MCPServer as _MCPServer
except ImportError:  # pragma: no cover - fallback for mcp<2
    import importlib

    _MCPServer = getattr(importlib.import_module("mcp.server.fastmcp"), "FastMCP")


mcp = _MCPServer("oh-bros")

_TIER_ORDER: tuple[str, ...] = (ModelTier.FLAGSHIP.value, ModelTier.WORKHORSE.value, ModelTier.FAST.value)
_RISK_RANK: dict[RiskLevel, int] = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.CRITICAL: 3,
}
_ROSTER_FILE = "_roster_full.json"
_SLUG_SHORT = 32
# Pending-decision / per-task question bounds are UTF-8 BYTE budgets: CJK chars are 3 bytes, so
# char bounds silently overflow the 4 KiB envelope. Full text stays in MISSION.md.
_MAX_DECISION_DETAIL_BYTES = 300
_MAX_DECISION_QUESTION_BYTES = 240
_MAX_DECISION_QUESTIONS = 6
_MAX_DECISION_QUESTIONS_TOTAL_BYTES = 700
_MAX_DECISION_SCOPE_ITEMS = 8
_MAX_DECISION_SCOPE_ITEM_BYTES = 160
_MAX_DECISION_SCOPE_TOTAL_BYTES = 600
_MAX_TASK_QUESTION_BYTES = 240
_MAX_TASK_QUESTIONS = 4
_MAX_TASK_QUESTIONS_TOTAL_BYTES = 600

# ─────────────────────────────────────────────────────────────────────────────
# Generic helpers
# ─────────────────────────────────────────────────────────────────────────────


def _detect_git_repo_cached(project_root: Path) -> tuple[bool, Path | None, str | None]:
    return task_ops._detect_git_repo_cached(project_root, detect=detect_git_repo)


def _detect_p4_repo_cached(project_root: Path) -> tuple[bool, Path | None, str | None]:
    return task_ops._detect_p4_repo_cached(project_root, detect=detect_p4_repo)


def _load_project_contract_cached(contract_root: Path) -> ProjectContract:
    return task_ops._load_project_contract_cached(contract_root, load=load_project_contract)


def _quick_discovery_cached(ledger: Ledger, paths: OhBrosPaths) -> list[AgentRecord]:
    return task_ops._quick_discovery_cached(ledger, paths, engine=DiscoveryEngine)


_QUICK_DISCOVERY_CACHE = task_ops._QUICK_DISCOVERY_CACHE

# Preserve explicit overrides at the old import path for callers of the shared implementation.
share_legacy_bindings(__name__, task_ops, {
    "_invalidate_quick_discovery_cache": "invalidate_quick_discovery_cache",
    "_QUICK_DISCOVERY_CACHE": "_QUICK_DISCOVERY_CACHE",
    "_quick_discovery_cache": "_QUICK_DISCOVERY_CACHE",
    "is_reparse_or_symlink": "is_reparse_or_symlink",
})


def __getattr__(name: str) -> Any:
    # Read the current owner values after cache replacement or invalidation by either entry point.
    if name == "_DISCOVERY_CACHE_GEN":
        return task_ops._DISCOVERY_CACHE_GEN
    if name == "_quick_discovery_cache":
        return task_ops._QUICK_DISCOVERY_CACHE
    raise AttributeError(name)


def _serialize_task_mutation_impl(
    fn: Callable[..., str], *, check_guard: bool
) -> Callable[..., str]:
    return task_ops._serialize_task_mutation(
        fn, guard=(lambda: _check_recursion_guard()) if check_guard else None,
        get_paths=lambda: resolve_paths(), mutex=lambda path: _file_mutex(path),
    )


def _serialize_task_mutation(fn: Callable[..., str]) -> Callable[..., str]:
    return _serialize_task_mutation_impl(fn, check_guard=True)


_NATIVE_CREDENTIAL_FIELDS = ("lease_token", "expected_attempt", "expected_revision")


def _cap_dispatch_receipt(response: dict[str, Any]) -> str:
    if response.get("plan_id") and _json_bytes(response) > MCP_MAX_BYTES:
        response = {k: v for k, v in response.items() if k not in ("suggested_shards", "cursor_idx")}
        response["next_cursor"] = f"review:{response['plan_id']}:0"
    return task_ops._cap_dispatch_receipt(response, cap=cap_mcp_json)


# ─────────────────────────────────────────────────────────────────────────────
# 1. oh_bros_discover
# ─────────────────────────────────────────────────────────────────────────────


def _channel_health(r: AgentRecord, open_keys: set[str], options: list[ModelOption]) -> dict[str, str]:
    return task_ops.channel_health(r, open_keys, options, usable=_agent_is_usable(r))


def _compact_tiers(r: AgentRecord) -> dict[str, dict[str, Any]]:
    """At most one representative slug + count per tier (ordered flagship -> workhorse -> fast)."""
    source: dict[str, Any] = dict(r.models_by_tier or {})
    if not source:
        for opt in _agent_options(r):
            tier = opt.tier.value
            bucket = source.setdefault(tier, {"rep": None, "count": 0})
            bucket["count"] += 1
            if bucket["rep"] is None or opt.slug == r.default_model:
                bucket["rep"] = opt.slug
    out: dict[str, dict[str, Any]] = {}
    for tier in (*_TIER_ORDER, *[t for t in source if t not in _TIER_ORDER]):
        val = source.get(tier)
        if val is None:
            continue
        rep: Any = None
        count: Any = None
        if isinstance(val, dict):
            rep = val.get("rep") or val.get("default") or val.get("slug")
            slugs = val.get("slugs") or val.get("models")
            if rep is None and isinstance(slugs, list) and slugs:
                rep = slugs[0]
            count = val.get("count", val.get("n"))
            if count is None and isinstance(slugs, list):
                count = len(slugs)
        elif isinstance(val, list):
            rep = val[0] if val else None
            count = len(val)
        elif isinstance(val, str):
            rep, count = val, 1
        entry: dict[str, Any] = {}
        if rep is not None:
            entry["rep"] = str(rep)
        entry["n"] = int(count) if isinstance(count, int) else (1 if rep is not None else 0)
        out[str(tier)] = entry
    return out


def _degrade_discover(envelope: dict[str, Any], max_bytes: int = MCP_MAX_BYTES) -> dict[str, Any]:
    """Fit the UTF-8 budget, preserving policy floors/errors and a reference to the full roster."""
    if _json_bytes(envelope) <= max_bytes:
        return envelope
    agents: list[dict[str, Any]] = envelope["agents"]
    envelope["truncated"] = True

    # Step 1: keep policy floors/errors; drop optional details and bound breaker text.
    if summary := envelope.get("policy"):
        for key in ("roles", "on_tier_floor_unmet", "on_effort_floor_unmet", "native_policy", "denied"):
            summary.pop(key, None)
        if not summary:
            del envelope["policy"]
    for a in agents:
        for key in ("score", "caps", "probes"):
            a.pop(key, None)
        if isinstance(a.get("breaker"), dict) and isinstance(a["breaker"].get("action"), str):
            a["breaker"]["action"] = a["breaker"]["action"][:60]
    if _json_bytes(envelope) <= max_bytes:
        return envelope

    # Step 2: collapse tiers to `{tier: rep_slug_or_count}` (tier keys preserved).
    inventories = [a.get("tiers") or {} for a in agents]
    for a, tiers in zip(agents, inventories):
        a["tiers"] = {
            t: (v.get("rep") if isinstance(v, dict) and v.get("rep") else (v.get("n", 0) if isinstance(v, dict) else v))
            for t, v in tiers.items()
        }
    if _json_bytes(envelope) <= max_bytes:
        return envelope

    # Step 3: shorten long slugs.
    for a in agents:
        if isinstance(a.get("model"), str):
            a["model"] = a["model"][:_SLUG_SHORT]
        a["tiers"] = {t: (v[:_SLUG_SHORT] if isinstance(v, str) else v) for t, v in (a.get("tiers") or {}).items()}
    if _json_bytes(envelope) <= max_bytes:
        return envelope

    # Step 4: drop optional descriptive fields; breaker -> failure kind only.
    for a in agents:
        for key in ("ver", "model", "exec", "auth"):
            a.pop(key, None)
        if isinstance(a.get("breaker"), dict):
            a["breaker"] = a["breaker"].get("kind") or a["breaker"].get("state")
    if _json_bytes(envelope) <= max_bytes:
        return envelope

    # Step 5: tiers -> counts only (keys still preserved).
    for a, tiers in zip(agents, inventories):
        for tier, entry in tiers.items():
            count = entry.get("n", 0) if isinstance(entry, dict) else entry
            a["tiers"][tier] = 1 if isinstance(count, str) else count
    if _json_bytes(envelope) <= max_bytes:
        return envelope

    # The family index itself can exceed 4 KiB. Keep a prefix and its matching routes.
    families = envelope["fam"]
    envelope.update(agents=[], fam={})
    visible_refs: set[str] = set()
    for agent in agents:
        visible_refs.update(f"{agent['id']}@{channel}" for channel in agent["channels"])
        visible_families = {
            family: matches for family, refs in families.items()
            if (matches := [ref for ref in refs if ref in visible_refs])
        }
        candidate = {**envelope, "agents": [*envelope["agents"], agent], "fam": visible_families}
        if _json_bytes(candidate) > max_bytes:
            break
        envelope = candidate
    return envelope


def _s0_breaker_keys(r: AgentRecord, *, options: list[ModelOption] | None = None) -> list[str]:
    keys = {
        account_breaker_key(r.vendor, r.account_fingerprint),
        channel_breaker_key(resolve_model_binding(r)[1]),
        mode_breaker_key(r.agent_id, r.version or "unknown", "read_only"),
    }
    for option in [*_agent_options(r), *(options or [])]:
        _, channel, _ = resolve_model_binding(r, option)
        keys.add(channel_breaker_key(channel))
        keys.add(model_breaker_key(channel, option.slug))
        for effort in option.efforts or r.efforts or ["default"]:
            keys.add(liveness_breaker_key(r.agent_id, r.version, option.slug, effort))
    return sorted(keys)


def _s0_breaker_health(
    r: AgentRecord, options: list[ModelOption], states: dict[str, str], occupied: set[str],
) -> dict[str, Any]:
    account = account_breaker_key(r.vendor, r.account_fingerprint)
    mode = mode_breaker_key(r.agent_id, r.version or "unknown", "read_only")
    seen: set[tuple[str, str]] = set()
    by_option: dict[str, dict[str, Any]] = {}
    flagship: list[bool] = []
    other: list[bool] = []
    for opt in options:
        _, channel, _ = resolve_model_binding(r, opt)
        identity = (channel, opt.slug.casefold())
        if identity in seen:
            continue
        seen.add(identity)
        base = (account, mode, channel_breaker_key(channel), model_breaker_key(channel, opt.slug))
        liveness = {
            effort: liveness_breaker_key(r.agent_id, r.version, opt.slug, effort)
            for effort in opt.efforts or r.efforts or ["default"]
        }
        efforts = {
            effort: all(
                states.get(k, BreakerState.CLOSED) == BreakerState.CLOSED and k not in occupied
                for k in (*base, key)
            )
            for effort, key in liveness.items()
        }
        required = [e for e in efforts if EFFORT_RANK.get(e, -1) >= EFFORT_RANK["high"]]
        healthy = all(efforts[e] for e in required) if required else all(efforts.values())
        busy = sorted(occupied.intersection((*base, *liveness.values())))
        by_option[f"{channel}#{opt.slug}"] = {
            "slug": opt.slug, "provider_channel": channel, "tier": opt.tier.value,
            "family": opt.family or r.family, "credential": opt.credential.value, "healthy": healthy,
            "half_open_probe_busy": bool(busy), "occupied_keys": busy, "efforts": efforts,
        }
        if opt.credential in (CredentialStatus.MISSING, CredentialStatus.INVALID):
            continue
        if r.model_options and opt.credential == CredentialStatus.UNKNOWN:
            continue
        (flagship if opt.tier == ModelTier.FLAGSHIP else other).append(healthy)
    return {
        "states": states, "half_open_probe_busy": bool(occupied), "occupied_keys": sorted(occupied),
        "by_option": by_option, "healthy": any(flagship or other),
    }


def _roster_agent(
    r: AgentRecord, paths: OhBrosPaths, project_root: str | None,
    states: dict[str, str], occupied: set[str], *, routable_options: list[ModelOption] | None = None,
) -> dict[str, Any]:
    adapter = r.adapter or r.agent_id
    offline = agent_adapter_supports_read_only_offline(r.agent_id, r.adapter)
    cursor_blocked = adapter == "cursor-agent" and any(
        key.upper() == "CURSOR_CONFIG_DIR" and env_override_has_value(key, value)
        for key, value in resolve_custom_env_overrides(r.agent_id, paths).items()
    )
    blocked = None
    if project_root is not None:
        root = Path(project_root)
        blocked = (
            runner.kimi_project_config_preflight(root, paths=paths, agent_id=adapter)
            or runner.omp_project_config_preflight(root, paths=paths, agent_id=adapter)
            or runner.cursor_agent_project_config_preflight(root, paths=paths, agent_id=adapter)
        )
    agent = r.model_dump(mode="json", exclude={"credential_fingerprint"})
    agent["read_only_offline_enforced"] = offline
    agent["s0_preflight"] = {
        "offline_enforced": offline,
        "cursor_offline_config_blocked": cursor_blocked,
        "cursor_offline_config_reason": "Custom CURSOR_CONFIG_DIR prevents managed offline rules." if cursor_blocked else None,
        "project_config_blocked": blocked is not None,
        "project_config_reason": blocked[1] if blocked else None,
        "breakers": _s0_breaker_health(
            r, routable_options if routable_options is not None else _agent_options(r), states, occupied,
        ),
    }
    return agent


def _persist_full_roster(
    paths: OhBrosPaths, records: list[AgentRecord], mode: str, policy: RoutingPolicy, policy_err: str | None,
    *, ledger: Ledger, project_root: str | None = None, router: Router | None = None, prefs: dict[str, Any] | None = None,
) -> tuple[Path | None, str | None]:
    """Persist the un-truncated roster (secret-free: only `env_keys`, never env values)."""
    roster_path = paths.runs_dir / _ROSTER_FILE
    if project_root is not None:
        project_root = normalize_project_root(project_root)
        sha12 = hashlib.sha256(project_root.encode("utf-8")).hexdigest()[:12]
        roster_path = paths.runs_dir / f"_roster_full_{sha12}.json"

    # Standalone callers may omit the discovery context. A failed advisory router
    # in discover still permits raw diagnostics, but cannot certify any options.
    if router is None and prefs is None:
        router = Router(ledger, paths=paths)
    routable = [
        [opt for opt in router._options(r, prefs or {}) if not policy.is_model_denied(opt.slug)] if router else []
        for r in records
    ]
    # Shared channels should have the same snapshot across all aliases.
    by_agent = [_s0_breaker_keys(r, options=opts) for r, opts in zip(records, routable)]
    keys = sorted({key for group in by_agent for key in group})
    snapshot = ledger.breaker_snapshot(keys)
    states = {key: CircuitBreakerRecord.model_validate_json(raw).state.value for key, raw in snapshot.items()}
    occupied = ledger.active_half_open_probe_keys(keys)
    payload = {
        "generated_at": utc_now_iso(),
        "mode": mode,
        "count": len(records),
        "host": resolve_host_native_family_status(paths)._asdict(),
        "project_root": project_root,
        "routing_policy": policy.model_dump(mode="json"),
        "agents": [
            _roster_agent(
                r, paths, project_root,
                {key: states.get(key, BreakerState.CLOSED.value) for key in group},
                occupied.intersection(group), routable_options=opts,
            )
            for r, group, opts in zip(records, by_agent, routable)
        ],
    }
    if policy_err:
        payload["routing_policy_error"] = policy_err
    content = json.dumps(payload, ensure_ascii=False, indent=1)
    try:
        paths.runs_dir.mkdir(parents=True, exist_ok=True)
        write_text_atomic(roster_path, content)
    except OSError:
        if project_root is None and roster_path.exists():
            return roster_path, None
        return None, None
    return roster_path, hashlib.sha256(content.encode("utf-8", errors="replace")).hexdigest()


@mcp.tool()
def oh_bros_queue(
    action: str, item_id: str | None = None, expected_revision: StrictInt | str | None = None,
    project_root: str | None = None, prompt: str = "", owner: str = "", ttl: StrictInt = 120,
    before_id: str | None = None, blocker: str | None = None, max_concurrent: StrictInt | None = None,
    p4_staging_client: str | None = None, changelist: str | None = None,
    confirm_release: StrictBool = False, confirm_destroy: StrictBool = False,
    cursor: str | None = None, limit: StrictInt = 25, state_filter: str | None = None,
) -> str:
    """Manage the mission queue. list/status support cursor, state_filter and project_root.
    enqueue needs project_root and prompt. Pass expected_revision from the latest item or config.
    acquire/renew/cancel/save use the edit owner. reorder moves before before_id or to the end.
    Other actions: top, hold, unhold, unlock (blocker), delete, config, pause, resume, verify, merge.
    release ends cleanup protection (confirm_release). requeue destroys the conversation and work
    (confirm_destroy). The host checks first-turn permissions before invoking this shared stdio tool.
    """
    if guard := _check_recursion_guard():
        return _err(guard)
    from oh_bros.ui import service

    paths = resolve_paths()
    if action in ("list", "status"):
        payload = service.queue_snapshot(cursor, limit, state_filter, project_root, paths=paths, mcp=True)
    else:
        payload = service.queue_mutate(
            action, item_id=item_id, expected_revision=expected_revision, project_root=project_root,
            prompt=prompt, owner=owner, ttl=ttl, before_id=before_id, blocker=blocker, max_concurrent=max_concurrent,
            p4_staging_client=p4_staging_client, changelist=changelist, confirm_release=confirm_release,
            confirm_destroy=confirm_destroy, paths=paths, source="mcp",
        )
    return cap_mcp_json(payload)


@mcp.tool()
def oh_bros_discover(
    refresh: bool = False,
    probe: bool = False,
    reset_breaker: str | None = None,
    project_root: str | None = None,
) -> str:
    """Discover all available coding agents (external CLIs + Antigravity native subagents),
    their true model families, compact `tiers` (flagship/workhorse/fast rep + count), provider channels,
    a `fam` index (family -> healthy `agent@provider_channel`), L0-L3 probes, and circuit breakers.
    The full un-truncated roster (every model option) is persisted at `roster_ref` for `oh_bros_artifact`.
    With project_root and no probe or reset, run a read-only quick preflight even if refresh is set.
    """
    if probe or reset_breaker:
        guard_err = _check_recursion_guard()
        if guard_err:
            return _err(guard_err)

    paths = resolve_paths()
    read_only = project_root is not None and not probe and reset_breaker is None
    if read_only:
        ledger = Ledger(paths.db_path, read_only=True)
        mode = "quick"
        records = DiscoveryEngine(ledger, paths=paths).discover(mode=mode, reset_breaker=None, read_only=True)
    else:
        ensure_dirs(paths)
        ledger = Ledger(paths.db_path)
        engine = DiscoveryEngine(ledger, paths=paths)
        mode = "probe" if probe else ("full" if refresh else "quick")
        if refresh or probe or reset_breaker:
            _invalidate_quick_discovery_cache()
        records = engine.discover(mode=mode, reset_breaker=reset_breaker)
        if refresh or probe or reset_breaker:
            _invalidate_quick_discovery_cache()

    policy, prefs, policy_err = load_routing_policy_safe(paths)
    try:
        router: Router | None = Router(ledger, paths=paths)
    except Exception:  # advisory only
        router = None
    roster_path, roster_sha256 = _persist_full_roster(
        paths, records, mode, policy, policy_err, ledger=ledger, project_root=project_root, router=router, prefs=prefs,
    )
    try:
        open_keys = {b.key for b in ledger.list_breakers() if b.state == BreakerState.OPEN}
    except Exception:  # advisory only
        open_keys = set()

    compact_agents: list[dict[str, Any]] = []
    fam: dict[str, list[str]] = {}
    disabled_agents = prefs.get("disabled_agents")
    for r in records:
        options = _routable_options(router, r, prefs)
        channels = _channel_health(r, open_keys, options)
        tier_exempt = policy.is_native_tier_exempt(r.agent_id, r.executor)
        strict_effort = policy.on_effort_floor_unmet == "strict" and not policy.is_native_effort_exempt(
            r.agent_id, r.executor,
        )
        family_options = [] if isinstance(disabled_agents, list) and r.agent_id in disabled_agents else options
        for opt in family_options:
            ch = opt.provider_channel or "default"
            if r.model_options and opt.credential == CredentialStatus.UNKNOWN:
                continue
            if channels[ch] != "ok" or opt.credential in (CredentialStatus.INVALID, CredentialStatus.MISSING):
                continue
            below_floor = not tier_exempt and _TIER_ORDER.index(opt.tier) > _TIER_ORDER.index(policy.min_tier)
            if below_floor or policy.is_model_denied(opt.slug):
                continue
            if strict_effort and not resolve_effort_for_option(opt.efforts or r.efforts, None, policy.min_effort)[1]:
                continue
            family = opt.family if opt.family and opt.family != "unknown" else r.family
            ref = f"{r.agent_id}@{ch}"
            if ref not in fam.setdefault(family, []):
                fam[family].append(ref)

        entry: dict[str, Any] = {
            "id": r.agent_id,
            "family": r.family,
            "exec": r.executor.value,
            "health": r.health.value,
            "auth": r.auth_state.value,
            "ver": r.version,
            "model": r.default_model,
            "channel": r.provider_channel,
            "channels": channels,
            "tiers": _compact_tiers(r),
        }
        if r.breaker and r.breaker.state != BreakerState.CLOSED:
            entry["breaker"] = {
                "state": r.breaker.state.value,
                "kind": r.breaker.failure_kind.value,
                "until": r.breaker.cooldown_until,
                "action": r.breaker.remediation,
            }
        entry["caps"] = r.capabilities
        entry["probes"] = {mode: _compact_probe(probe) for mode, probe in r.mode_probes.items()}
        entry["score"] = r.scorecard
        compact_agents.append(entry)

    envelope: dict[str, Any] = {
        "ok": True,
        "mode": mode,
        "count": len(compact_agents),
        "roster_ref": str(roster_path) if roster_path else None,
        "fam": {k: v for k, v in sorted(fam.items()) if v},
        "agents": compact_agents,
    }
    if project_root is not None:
        envelope["roster_sha256"] = roster_sha256
        if roster_path is None:
            envelope["roster_write_error"] = True
    summary = {"err": policy_err[:120]} if policy_err else policy.compact_dict()
    if summary:
        envelope["policy"] = summary
    return cap_mcp_json(_degrade_discover(envelope))


# ─────────────────────────────────────────────────────────────────────────────
# 2. oh_bros_prepare
# ─────────────────────────────────────────────────────────────────────────────

def _parse_target_observed(raw_res: Any) -> ObservedReport | None:
    if not isinstance(raw_res, (str, bytes, bytearray)) or not raw_res:
        return None
    try:
        parsed = json.loads(raw_res)
    except (TypeError, ValueError, RecursionError):
        return None
    obs = parsed.get("observed") if isinstance(parsed, dict) else None
    if not isinstance(obs, dict):
        return None
    hydrated: dict[str, Any] = {
        "agent_id": "unknown",
        "family": "unknown",
        "cwd": ".",
        "exit_code": 0,
        "duration_s": 0.0,
        **obs,
    }
    try:
        return ObservedReport.model_validate(hydrated)
    except ValidationError:
        raw_checks = obs.get("checks")
        safe_checks: list[dict[str, Any]] = []
        if isinstance(raw_checks, list):
            for idx, chk in enumerate(raw_checks):
                if isinstance(chk, dict):
                    passed = chk.get("passed") is True
                    raw_rc = chk.get("exit_code")
                    rc = int(raw_rc) if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else (0 if passed else 1)
                    safe_checks.append({
                        "id": str(chk.get("id") or f"check-{idx}"),
                        "cmd": str(chk.get("cmd") or ""),
                        "passed": passed,
                        "exit_code": rc,
                    })
        return ObservedReport.model_validate({
            "agent_id": "unknown",
            "family": "unknown",
            "cwd": ".",
            "exit_code": 0,
            "duration_s": 0.0,
            "checks": safe_checks,
            "scope_violations": [str(x) for x in (obs.get("scope_violations") or []) if isinstance(x, str)],
            "reverted_violations": [str(x) for x in (obs.get("reverted_violations") or []) if isinstance(x, str)],
            "reparse_violations": [str(x) for x in (obs.get("reparse_violations") or []) if isinstance(x, str)],
            "head_moved": bool(obs.get("head_moved")),
            "test_tampering_detected": bool(obs.get("test_tampering_detected")),
        })


def _check_task_shift_left_gate(run_id: str, review_target: str, ledger: Ledger) -> str | None:
    """AC-P2.4 Shift-Left gate for task-ID blind reviews (never bypassable by safety_override_reason)."""
    if review_target in ("integration", "workspace_diff"):
        return None
    target_row = ledger.get_task(review_target)
    if target_row is None or target_row["run_id"] != run_id:
        return None
    obs_model = _parse_target_observed(target_row.get("result_json"))
    if obs_model is None:
        return None
    allowed, reason = should_dispatch_blind_review(obs_model)
    if not allowed:
        return f"Target task '{review_target}' blocked by shift-left gate: {reason}"
    return None


def _run_has_integrated_write(ledger: Ledger, run_id: str) -> bool:
    """True when at least one accepted WRITE task is integrated into the run's integration branch."""
    for task in ledger.list_tasks(run_id):
        if not task.get("integrated"):
            continue
        raw_brief = task.get("brief_json")
        if not isinstance(raw_brief, (str, bytes, bytearray)):
            continue
        try:
            if TaskBrief.model_validate_json(raw_brief).access == AccessMode.WRITE:
                return True
        except (ValidationError, TypeError, ValueError):
            continue
    return False


def _check_review_target_verified_with_state(
    run_id: str,
    review_target: str,
    proj: Path,
    ledger: Ledger,
    paths: OhBrosPaths,
    *,
    allow_deferred_integration: bool = False,
) -> tuple[str | None, str | None]:
    """Return `(error, verified_state_id)` for a review target.

    Integration reviews return the exact Gate 4b `state_id` so callers can pin the blind pack to
    the verified tree and close the H1 -> H2 window.
    """
    if review_target == "workspace_diff":
        return None, None
    if review_target == "integration":
        run_row = ledger.get_run(run_id)
        if run_row is None:
            return None, None
        gate = _evaluate_release_gate(run_row, paths.runs_dir / run_id, ledger)
        # A deferred batch verification is an explicit pending marker, never a silent bypass: preparation
        # may continue ONLY with zero active failures AND explicit opt-in. Default stays fail-closed even
        # when `effective_checks == []` (e.g. every check was deferred or an integrated writer is unproven).
        if gate["active_failures"]:
            return "Integration verification is missing or failed for current state and spec.", None
        if gate["verification_deferred"]:
            if allow_deferred_integration:
                return None, None
            return (
                "Integration verification is deferred and has not completed for current state and spec.",
                None,
            )
        if not gate["proof_ok"]:
            # Covers incremental-only proofs and any ledger row that no longer matches the full spec.
            return (
                "Full integration verification is missing or failed for current state and spec; "
                "incremental-only or stale evidence cannot authorize an integration blind review.",
                None,
            )
        return None, gate.get("state_id")
    target_row = ledger.get_task(review_target)
    if target_row is None or target_row["run_id"] != run_id:
        return None, None
    if (shift_err := _check_task_shift_left_gate(run_id, review_target, ledger)) is not None:
        return shift_err, None
    tstate = str(target_row["state"])
    if tstate in (TaskState.FAILED.value, TaskState.INTERRUPTED.value, TaskState.CANCELLED.value):
        return f"Target task '{review_target}' is in state '{tstate}'.", None
    try:
        target_brief = TaskBrief.model_validate_json(target_row["brief_json"])
        merged, _ = merge_effective_checks(
            target_brief.acceptance_criteria, load_project_contract(proj),
            scope_paths=target_brief.write_scope, include_project_checks=(target_brief.access == AccessMode.WRITE),
        )
    except (ValidationError, ValueError) as exc:
        return f"Target task '{review_target}' check validation failed: {exc}", None
    required_checks = {ac.id: (ac.check or "").strip() for ac in merged if (ac.check or "").strip()}
    raw_res = target_row.get("result_json")
    if not raw_res:
        if required_checks:
            return f"Target task '{review_target}' has not completed verification checks.", None
        return None, None
    try:
        obs = json.loads(raw_res).get("observed")
    except (TypeError, ValueError, AttributeError, RecursionError):
        return f"Target task '{review_target}' has unreadable verification evidence.", None
    if not isinstance(obs, dict):
        return f"Target task '{review_target}' has invalid observed evidence.", None
    if any(obs.get(k) for k in ("test_tampering_detected", "budget_violations", "reparse_violations", "revert_failures")):
        return f"Target task '{review_target}' has active verification violations.", None
    raw_checks = obs.get("checks")
    checks: list[Any] = raw_checks if isinstance(raw_checks, list) else []
    if any(isinstance(c, dict) and c.get("passed") is not True for c in checks):
        return f"Target task '{review_target}' has failing verification check(s).", None
    if required_checks:
        if tstate not in _COMPLETED_STATES:
            return f"Target task '{review_target}' is missing passing evidence for required check(s).", None
        passed_pairs: set[tuple[str, str]] = set()
        for c in checks:
            if isinstance(c, dict) and c.get("passed") is True:
                cid = str(c.get("id") or "")
                raw_cmd = c.get("cmd")
                if isinstance(raw_cmd, str) and raw_cmd.strip():
                    passed_pairs.add((cid, raw_cmd.strip()))
        for req_id, req_cmd in required_checks.items():
            if (req_id, req_cmd) not in passed_pairs:
                return f"Target task '{review_target}' is missing passing evidence for required check(s).", None
    return None, None


def _check_review_target_verified(
    run_id: str,
    review_target: str,
    proj: Path,
    ledger: Ledger,
    paths: OhBrosPaths,
    *,
    allow_deferred_integration: bool = False,
) -> str | None:
    """Backward-compatible wrapper for callers that only need the error message."""
    error, _ = _check_review_target_verified_with_state(
        run_id,
        review_target,
        proj,
        ledger,
        paths,
        allow_deferred_integration=allow_deferred_integration,
    )
    return error


# ── M3 Wave 2C: convergence breaker, finding adjudications, Delta re-review ──

_GIT_STATE_SHA_RE = re.compile(r"^git:([0-9a-fA-F]{7,64})$")
_FINDING_FILE_RE = re.compile(
    r"(?<![\w./\\-])((?:[A-Za-z]:)?[A-Za-z0-9_./\\-]+\.[A-Za-z0-9]{1,8})(?::\d+(?:-\d+)?)?"
)
_HIGH_SEVERITIES = frozenset({"high", "blocker"})


class _DeltaStateMismatch(ValueError):
    """The integration tree moved while a Delta pack was being built."""


def _normalize_review_path(raw: object) -> str:
    text = str(raw or "").strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text.lstrip("/")


def _task_result_parts(task: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return `(claimed, observed)` from a task's `result_json`, tolerating legacy/garbage rows."""
    raw = task.get("result_json")
    if not isinstance(raw, (str, bytes, bytearray)) or not raw:
        return {}, {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return {}, {}
    if not isinstance(parsed, dict):
        return {}, {}
    claimed = parsed.get("claimed")
    observed = parsed.get("observed")
    return claimed if isinstance(claimed, dict) else {}, observed if isinstance(observed, dict) else {}


def _completed_integration_reviews(tasks: list[dict[str, Any]]) -> list[tuple[dict[str, Any], TaskBrief, dict[str, Any], dict[str, Any]]]:
    """Completed integration reviews in chronological task order."""
    reviews: list[tuple[dict[str, Any], TaskBrief, dict[str, Any], dict[str, Any]]] = []
    for task in tasks:
        if task.get("role") != TaskRole.VERIFY_REVIEW or str(task.get("state")) not in _COMPLETED_REVIEW_STATES:
            continue
        raw_brief = task.get("brief_json")
        if not isinstance(raw_brief, (str, bytes, bytearray)) or not raw_brief:
            continue
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except (ValidationError, TypeError, ValueError):
            continue
        if brief.role != TaskRole.VERIFY_REVIEW or brief.review_target != "integration":
            continue
        claimed, observed = _task_result_parts(task)
        reviews.append((task, brief, claimed, observed))
    return reviews


def _group_review_rounds(reviews: list[tuple[dict[str, Any], TaskBrief, dict[str, Any], dict[str, Any]]]) -> list[list[tuple[dict[str, Any], TaskBrief, dict[str, Any], dict[str, Any]]]]:
    """Group consecutive reviews of the same integration state (fallback: task sequence)."""
    rounds: list[list[tuple[dict[str, Any], TaskBrief, dict[str, Any], dict[str, Any]]]] = []
    last_key: str | None = None
    for row in reviews:
        state_id = str(row[3].get("integration_state_id") or "").strip()
        key = state_id or str(row[0].get("task_id") or "")
        if not rounds or key != last_key:
            rounds.append([])
        rounds[-1].append(row)
        last_key = key
    return rounds


def _finding_file_path(finding: dict[str, Any]) -> str:
    for candidate in (finding.get("location"), finding.get("detail")):
        match = _FINDING_FILE_RE.search(str(candidate or ""))
        if match is not None:
            path = _normalize_review_path(match.group(1))
            if path:
                return path
    return ""


def _claimed_findings(claimed: dict[str, Any]) -> list[dict[str, Any]]:
    raw = claimed.get("findings")
    return [item for item in raw if isinstance(item, dict)] if isinstance(raw, list) else []


def _high_finding_files(claimed: dict[str, Any]) -> list[str]:
    files: list[str] = []
    for finding in _claimed_findings(claimed):
        path = _finding_file_path(finding)
        if (str(finding.get("severity") or "").strip().casefold() in _HIGH_SEVERITIES
                and path and path not in files):
            files.append(path)
    return files


def _prior_finding_texts(claimed: dict[str, Any]) -> list[str]:
    findings: list[str] = []
    for finding in _claimed_findings(claimed):
        severity = str(finding.get("severity") or "info").strip() or "info"
        location = str(finding.get("location") or "").strip()
        detail = str(finding.get("detail") or "").strip()
        if not (location or detail):
            continue
        findings.append(f"[{severity}] {location}: {detail}".strip()[:400])
    return findings


def _diff_artifact_path(raw: str) -> str:
    """Normalize a path from a unified-diff header (`b/...`, quotes, tab timestamp)."""
    token = str(raw).strip().split("\t", 1)[0].strip()
    if len(token) >= 2 and token[0] == '"' and token[-1] == '"':
        token = token[1:-1]
    token = token.replace("\\", "/")
    if token.startswith(("a/", "b/")):
        token = token[2:]
    return _normalize_review_path(token)


def _diff_artifact_additions(raw_ref: object) -> dict[str, int] | None:
    """Parse actual per-file `+` counts from a readable unified-diff artifact."""
    if not isinstance(raw_ref, (str, Path)) or not str(raw_ref).strip():
        return None
    try:
        artifact = Path(raw_ref)
        if not artifact.is_file():
            return None
        diff_text = artifact.read_text(encoding="utf-8", errors="replace")
    except (OSError, ValueError):
        return None
    additions: dict[str, int] = {}
    current = ""
    in_hunk = False
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            current = ""
            in_hunk = False
            split_at = line.rfind(" b/")
            if split_at >= 0:
                current = _diff_artifact_path(line[split_at + 1:])
            continue
        if line.startswith("@@"):
            in_hunk = True
            continue
        if not in_hunk and line.startswith("+++ "):
            candidate = line[4:].strip()
            current = "" if candidate == "/dev/null" else _diff_artifact_path(candidate)
            continue
        if current and line.startswith("+"):
            additions[current] = additions.get(current, 0) + 1
    return additions


def _observed_file_additions(observed: dict[str, Any]) -> dict[str, int]:
    """Per-file non-test additions, with a `diff_files`/`added_lines` fallback for legacy rows."""
    for key in ("file_additions", "added_lines_by_file", "additions_by_file", "diff_additions", "added_lines"):
        raw = observed.get(key)
        if not isinstance(raw, dict):
            continue
        additions: dict[str, int] = {}
        for raw_path, raw_count in raw.items():
            path = _normalize_review_path(raw_path)
            try:
                count = int(raw_count)
            except (TypeError, ValueError):
                continue
            if path and count > 0:
                additions[path] = additions.get(path, 0) + count
        if additions:
            return additions
    artifact_additions = _diff_artifact_additions(observed.get("diff_artifact_ref"))
    if artifact_additions is not None:
        return artifact_additions
    raw_files = observed.get("diff_files")
    files = [_normalize_review_path(item) for item in raw_files if _normalize_review_path(item)] if isinstance(raw_files, list) else []
    try:
        total = int(observed.get("added_lines") or 0)
    except (TypeError, ValueError):
        total = 0
    if not files:
        return {}
    if total <= 0:
        return {path: 1 for path in files}
    base, remainder = divmod(total, len(files))
    return {path: base + (1 if index < remainder else 0) for index, path in enumerate(files)}


def _integrated_write_tasks(tasks: list[dict[str, Any]]) -> list[tuple[dict[str, Any], TaskBrief]]:
    integrated: list[tuple[dict[str, Any], TaskBrief]] = []
    for task in tasks:
        if not task.get("integrated"):
            continue
        raw_brief = task.get("brief_json")
        if not isinstance(raw_brief, (str, bytes, bytearray)) or not raw_brief:
            continue
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except (ValidationError, TypeError, ValueError):
            continue
        if brief.access == AccessMode.WRITE:
            integrated.append((task, brief))
    return integrated


def _effective_run_write_risk(
    ledger: Ledger, run_id: str, tasks: list[dict[str, Any]] | None = None
) -> RiskLevel:
    risk = RiskLevel.MEDIUM
    for task, brief in _integrated_write_tasks(tasks if tasks is not None else ledger.list_tasks(run_id)):
        candidates = [brief.risk]
        try:
            candidates.append(
                RiskLevel(ledger.get_effective_risk(str(task["task_id"]), default_risk=brief.risk.value))
            )
        except (KeyError, TypeError, ValueError):
            pass
        for candidate in candidates:
            if _RISK_RANK.get(candidate, -1) > _RISK_RANK.get(risk, -1):
                risk = candidate
    return risk


def _evaluate_run_review_convergence(
    run_id: str, ledger: Ledger, contract: ProjectContract, tasks: list[dict[str, Any]] | None = None,
) -> ConvergenceDecision:
    """Evaluate hard stops and non-blocking repair guidance from the same snapshot."""
    if tasks is None:
        tasks = ledger.list_tasks(run_id)
    risk_effective = _effective_run_write_risk(ledger, run_id, tasks)
    reviews = _completed_integration_reviews(tasks)
    if runner.load_perf_rollout_config().review_plan_v2:
        reviews = [row for row in reviews if not row[1].review_paths]
    rounds = _group_review_rounds(reviews)

    wave1: dict[str, int] = {}
    current: dict[str, int] = {}
    first_review_at = next((str(task["created_at"]) for task, brief, _, _ in reviews
                            if not brief.review_paths and not has_delta_pack(brief.upstream_refs)), "")
    repair_net_lines = 0
    for task in tasks:
        if task.get("access") != AccessMode.WRITE:
            continue
        observed = _task_result_parts(task)[1]
        if (first_review_at and task.get("state") == TaskState.ACCEPTED
                and str(task.get("created_at") or "") > first_review_at):
            added, removed = observed.get("added_lines", 0), observed.get("removed_lines", 0)
            if isinstance(added, int) and isinstance(removed, int):
                repair_net_lines += added - removed
        if not task.get("integrated"):
            continue
        additions = _observed_file_additions(observed)
        task_stamp = str(task.get("updated_at") or task.get("created_at") or "")
        for path, count in additions.items():
            current[path] = current.get(path, 0) + count
            if not first_review_at or task_stamp <= first_review_at:
                wave1[path] = wave1.get(path, 0) + count

    recent_rounds_high_files = [sorted({path for row in rows for path in _high_finding_files(row[2])})
                                for rows in rounds]
    return evaluate_review_convergence(
        risk_effective=risk_effective, round_count=len(rounds), wave1_source_additions=wave1,
        current_source_additions=current, recent_rounds_high_files=recent_rounds_high_files,
        test_path_patterns=contract.verification.regression_test_paths, repair_net_lines=repair_net_lines,
    )


def _prior_full_integration_review(
    run_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
    tasks: list[dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    """Only the latest round can anchor a single delta. Never skip over an unverified round."""
    if tasks is None:
        tasks = ledger.list_tasks(run_id)
    rounds = _group_review_rounds(_completed_integration_reviews(tasks))
    if rounds:
        round_rows = [row for row in rounds[-1] if not row[1].review_paths]
        if not round_rows or any(has_delta_pack(row[1].upstream_refs) for row in round_rows):
            return None
        v2 = runner.load_perf_rollout_config(paths).review_plan_v2
        baseline = [task for task in tasks if task["created_at"] <= round_rows[0][0]["created_at"]]
        has_criteria = any(brief.acceptance_criteria for _, brief in _integrated_write_tasks(baseline))
        reviews_dir = (paths.runs_dir / run_id / "reviews").resolve()
        latest: dict[str, Any] = {}
        findings: list[str] = []
        prev_files: list[str] = []
        failed = False
        count = 0
        for task, brief, claimed, observed in round_rows:
            if v2 and (brief.safety_override_reason or observed.get("review_target") != "integration"):
                return None
            state_id = str(observed.get("integration_state_id") or "").strip()
            if _GIT_STATE_SHA_RE.fullmatch(state_id) is None:
                return None
            pack_ref: Path | None = None
            fallback_ref: Path | None = None
            for ref in brief.upstream_refs:
                try:
                    candidate = Path(ref)
                    if not candidate.name.startswith("blind-") or candidate.name.startswith("blind-delta-"):
                        continue
                    if candidate.parent.resolve() == reviews_dir:
                        pack_ref = candidate
                        break
                    if fallback_ref is None:
                        fallback_ref = candidate
                except (OSError, ValueError):
                    continue
            pack_ref = pack_ref or (None if v2 else fallback_ref)
            if pack_ref is None or not pack_ref.is_file():
                return None
            try:
                meta = parse_blind_review_pack_metadata(pack_ref)
            except OSError:
                return None
            if meta.get("review_target") != "integration" or meta.get("integration_state_id") != state_id:
                return None
            if any(observed.get(key) and observed[key] != meta.get(key)
                   for key in ("diff_sha256", "spec_digest", "review_policy_digest", "contract_sha256")):
                return None
            if has_criteria and ("spec_truncated" not in meta
                                 or verified_ac_body(pack_ref, meta, run_id=run_id) is None):
                return None
            if meta.get("spec_truncated") == "true" and (
                    not meta.get("ac_delivery_digest")
                    or observed.get("ac_delivery_digest") != meta["ac_delivery_digest"]
                    or observed.get("review_coverage_ok") is not True
                    or verified_ac_body(pack_ref, meta, run_id=run_id) is None):
                return None
            verdict = str(observed.get("review_verdict") or "").strip().casefold()
            if verdict not in ("pass", "fail") or observed.get("review_coverage_ok") is not True:
                if v2 or verdict == "fail":
                    return None
                continue
            if meta.get("review_shard") or meta.get("target_diff_files_truncated") == "true":
                return None
            if (pack_diff_truncated(meta) or meta.get("truncated") == "true") and verdict == "fail":
                if meta.get("p0_p1_omitted_truncated") == "true" or meta.get("p0_p1_omitted_files", "").strip() != "[]":
                    return None
            if v2 and latest and meta.get("diff_sha256") != latest["meta"].get("diff_sha256"):
                return None
            if latest and any(meta.get(key) != latest["meta"].get(key)
                              for key in ("spec_digest", "contract_spec_digest")):
                return None
            latest = {"task": task, "brief": brief, "pack_ref": pack_ref, "meta": meta, "state_id": state_id}
            failed |= verdict == "fail"
            count += len(_claimed_findings(claimed))
            for finding in _prior_finding_texts(claimed):
                if finding not in findings:
                    findings.append(finding)
            for name in parse_pack_file_list(meta, "target_diff_files") or []:
                normalized = _normalize_review_path(name)
                if normalized and normalized not in prev_files:
                    prev_files.append(normalized)
        if latest and prev_files and (failed or not v2):
            if v2:
                for item in ledger.list_review_findings(run_id):
                    evidence = json.loads(item["evidence_json"])
                    if evidence["paths"] and evidence["state_id"] == latest["state_id"]:
                        count += 1
            return {**latest, "prev_files": prev_files, "findings": findings, "baseline": baseline,
                    "failed": failed, "finding_count": count}
    return None


def _delta_loc(delta_diff: str) -> int:
    loc = 0
    hunk = False
    for line in delta_diff.splitlines():
        if line.startswith(("diff --git ", "@@ ")):
            hunk = line.startswith("@@ ")
        if not hunk and line.startswith(("+++", "---")):
            continue
        if line.startswith(("+", "-")):
            loc += 1
    return loc


def _live_contract_spec_digest(
    ledger: Ledger, run_id: str, contract: ProjectContract, contract_root: Path, tasks: list[dict[str, Any]]
) -> tuple[str, str]:
    """Return `(spec_digest, contract_spec_digest)` bound to the live contract + adjudications."""
    briefs = [brief for _task, brief in _integrated_write_tasks(tasks)]
    spec_digest = compute_spec_digest(briefs)
    rows = ledger.list_finding_adjudications(run_id)
    adjudications = [dict(row) for row in rows] if isinstance(rows, list) else []
    contract_sha = compute_contract_sha256(contract_root) or "none"
    policy_digest = compute_review_policy_digest(contract, adjudications)
    run_row = ledger.get_run(run_id) or {}
    return spec_digest, _contract_spec_digest(
        spec_digest, contract_sha, policy_digest,
        intent_revision=int(run_row.get("intent_revision") or 0),
        effective_objective_sha256=str(run_row.get("effective_objective_sha256") or ""),
    )


def _build_eligible_delta_pack(
    run_id: str, ledger: Ledger, paths: OhBrosPaths, contract: ProjectContract, contract_root: Path,
    run_row: dict[str, Any], verified_state_id: str | None, tasks: list[dict[str, Any]] | None = None,
) -> tuple[Any | None, str]:
    """Return `(delta_pack, escalation_reason)`; a `None` pack means full review is required."""
    if not run_row.get("base_commit") or not verified_state_id:
        return None, ""
    if tasks is None:
        tasks = ledger.list_tasks(run_id)
    prior = _prior_full_integration_review(run_id, ledger, paths, tasks)
    if prior is None:
        return None, ""
    # Recheck the reviewed contract against today's policy and intent. The new pack and
    # delivery gate still bind every integrated criterion, including repair evidence.
    baseline = prior["baseline"]
    repairs = _integrated_write_tasks(tasks[len(baseline):])
    risk = _effective_run_write_risk(ledger, run_id, tasks)
    if prior["meta"].get("write_risk", risk) != risk:
        return None, "Risk changed since the full review."
    if repairs:
        if not prior["failed"] or risk != _effective_run_write_risk(ledger, run_id, baseline):
            return None, "New work or increased risk requires a full review."
        original_criteria = {ac.id: ac for _, b in _integrated_write_tasks(baseline) for ac in b.acceptance_criteria}
        for row, repair in repairs:
            obs = _task_result_parts(row)[1]
            if (not repair.write_scope or repair.allow_frozen_path_updates or repair.allow_dependency_changes
                    or repair.frozen_paths or repair.non_goals or obs.get("scope_violations") or obs.get("reverted_violations")
                    or not {_normalize_review_path(p) for p in repair.write_scope}.issubset(prior["prev_files"])
                    or any(ac.id in original_criteria and original_criteria[ac.id] != ac
                           for ac in repair.acceptance_criteria)):
                return None, "Repair scope or acceptance contract changed."
    root = Path(str(run_row.get("integration_worktree") or contract_root))
    prior_ref = _resolve_git_state_ref(root, str(prior["state_id"]))
    head_res = _run_git(root, ["rev-parse", "--verify", "HEAD^{commit}"])
    if prior_ref is None or head_res.returncode != 0:
        return None, "Delta review requires resolvable prior and live Git commits."
    head_sha = head_res.stdout.strip().splitlines()[0] if head_res.stdout.strip() else ""
    live_state_id = f"git:{head_sha}" if head_sha else ""
    if live_state_id != verified_state_id:
        raise _DeltaStateMismatch("Integration state changed before Delta review pack generation: "
                                  f"expected {verified_state_id}, got {live_state_id or 'unknown'}.")
    if prior_ref == head_sha:
        return None, "No changes since the prior full review."
    if _run_git(root, ["merge-base", "--is-ancestor", prior_ref, head_sha]).returncode:
        return None, "Review baseline is not an ancestor of HEAD."

    delta_diff, delta_file_set = _workspace_diff_git(root, None, prior_ref, head_sha)
    delta_files = sorted({_normalize_review_path(name) for name in delta_file_set if _normalize_review_path(name)})
    raw = _run_git(root, ["diff", "--no-renames", "--name-only", "-z", prior_ref, head_sha])
    if raw.returncode or not delta_files or set(raw.stdout.rstrip("\0").split("\0")) != set(delta_files):
        return None, "Delta contains unreviewable paths."
    writers = repairs or _integrated_write_tasks(baseline)
    scope = {_normalize_review_path(p) for _, b in writers for p in b.write_scope}
    if any(p not in scope and not path_matches_any(p, list(scope)) for p in delta_files):
        return None, "Delta exceeds the repair write scope."
    frozen = [p for _, b in _integrated_write_tasks(tasks) for p in b.frozen_paths]
    frozen.extend(p for check in contract.verification.frozen_checks for p in check.frozen_paths)
    frozen.extend(p for gate in contract.verification.path_gates for p in gate.frozen_paths)
    new_high = any(str(f.get("severity", "")).strip().casefold() in _HIGH_SEVERITIES
                   for t in tasks[len(baseline):] if _task_result_parts(t)[1].get("integration_state_id") != prior["state_id"]
                   for f in _claimed_findings(_task_result_parts(t)[0]))
    spec_digest, contract_spec_digest = _live_contract_spec_digest(ledger, run_id, contract, contract_root, baseline)
    decision = check_delta_rereview_eligibility(
        round_index=1,  # First delta since the latest complete baseline.
        prev_spec_digest=str(prior["meta"].get("spec_digest") or ""),
        cur_spec_digest=spec_digest,
        prev_files=prior["prev_files"],
        delta_files=delta_files,
        delta_loc=_delta_loc(delta_diff),
        prev_findings_count=prior["finding_count"],
        protected_paths=[*contract.protected_paths, *frozen],
        new_high_or_blocker_in_delta=new_high,
        prev_was_full_unsharded=True,
        delta_diff_text=delta_diff,
        prev_risk=risk,
        project_root=root,
        prev_contract_spec_digest=str(prior["meta"].get("contract_spec_digest") or "") or None,
        cur_contract_spec_digest=contract_spec_digest,
    )
    if not decision.eligible:
        return None, decision.escalation_reason

    delta_pack = build_git_delta_review_pack_bundle(
        ledger=ledger, run_id=run_id, project_root=contract_root, prior_state_id=str(prior["state_id"]),
        open_findings=prior["findings"], paths=paths,
        **_supported_kwargs(build_git_delta_review_pack_bundle, expected_state_id=verified_state_id),
    )
    if delta_pack.integration_state_id != verified_state_id:
        raise _DeltaStateMismatch("Integration state changed before Delta review pack generation: "
                                  f"expected {verified_state_id}, got {delta_pack.integration_state_id or 'unknown'}.")
    return delta_pack, ""


def _remove_created_native_worktree(
    worktree_path: object,
    project_root: Path,
    paths: OhBrosPaths,
    *,
    task_id: str | None = None,
) -> list[str]:
    return task_ops._remove_created_native_worktree(
        worktree_path, project_root, paths, task_id=task_id, worktree_root_for=resolve_worktree_root,
        detect_git=detect_git_repo, git=_run_git,
    )


def _rollback_created_tasks(
    ledger: Ledger,
    created_ids: list[str],
    *,
    run_id: str,
    project_root: Path,
    paths: OhBrosPaths,
) -> list[str]:
    return task_ops._rollback_created_tasks(
        ledger, created_ids, run_id=run_id, project_root=project_root, paths=paths,
        cleanup=_cleanup_aborted_prepared_task, remove_worktree=_remove_created_native_worktree,
    )


@mcp.tool()
def oh_bros_prepare(
    run_id: str,
    request_id: str,
    project_root: str,
    goal: str,
    role: str = "implement",
    risk: str = "medium",
    access: str = "read_only",
    agent: str = "auto",
    model: str | None = None,
    effort: str | None = None,
    background: str = "",
    files: list[str] | None = None,
    write_scope: list[str] | None = None,
    non_goals: list[str] | None = None,
    acceptance_criteria: list[dict[str, Any]] | None = None,
    exclude_families: list[str] | None = None,
    depends_on: list[str] | None = None,
    frozen_paths: list[str] | None = None,
    review_target: str | None = None,
    override_reason: str | None = None,
    timeout_s: int = 900,
    tool_idle_timeout_s: StrictInt | None = None,
    reasoning_timeout_s: StrictInt | None = None,
    extra_instructions: str = "",
    tier: str | None = None,
    pin_mode: str = "strict",
    allow_tier_downgrade: bool = False,
    provider: str | None = None,
    provider_channel: str | None = None,
    task_profile: str | None = None,
    requires_shell: bool | None = None,
    competing_group: str | None = None,
    review_paths: list[str] | None = None,
    review_mode: str = "auto",
    max_changed_lines: int = 500,
    max_changed_files: int | None = None,
    max_tool_calls: StrictInt | None = None,
    max_inner_heal: int | None = None,
    allow_dependency_changes: bool = False,
    safety_override_reason: str | None = None,
    allow_deferred_integration: bool = False,
    summary: str = "",
    run_objective: str = "",
    salvage_on_timeout: bool = True,
    allow_frozen_path_updates: list[str] | None = None,
    tool_budget_mode: str | None = None,
    network_policy: str | None = None,
    stage_round: StrictInt | None = None,
) -> str:
    """Idempotently prepare and route a task (`run_id + request_id`).
    Omit `agent`/`model`/`tier` for automatic `role x risk -> tier` routing; pin with `agent`/`model`/`tier`
    (`pin_mode="strict"` fails if unavailable, `"prefer"` falls back). Enforces parallel write-scope locks
    unless serialized via `depends_on`, and returns `cross_run_warning` when another run writes the same scope.
    For `role="verify_review"` with `review_target` (integration, workspace_diff, task_id or competing_group:<name>), builds a
    sanitized blind review pack and excludes implementer families (including the host for `workspace_diff`).
    For unsharded integration reviews, `override_reason` authorizes an additional round only.
    Require an independent flagship at high effort or above. Critical reviews retain their native policy.
    `review_mode="auto"` reuses an eligible Delta re-review pack; explicit `"delta"` fails when ineligible.
    `run_objective` binds the run-level objective independently from this task's `goal` (defaults to `goal`);
    an existing non-empty `runs.objective` is never overwritten.
    `max_tool_calls` sets the per-attempt tool-call budget (`0` disables it; omitted inherits the role
    default) and `salvage_on_timeout` keeps partial work when the attempt times out.
    Set tool_budget_mode to adaptive, strict or disabled. Editing frozen tests requires
    allow_frozen_path_updates and a non-blank override_reason.
    `network_policy` selects offline, scoped or web access. `stage_round` is a positive
    round number subject to the saved host state's round cap and finalization.
    """
    role_enum, role_err = _parse_enum(TaskRole, role, "role")
    risk_enum, risk_err = _parse_enum(RiskLevel, risk, "risk")
    access_enum, access_err = _parse_enum(AccessMode, access, "access")
    for enum_err in (role_err, risk_err, access_err):
        if enum_err:
            return _err(enum_err)
    if network_policy is not None and network_policy not in ("offline", "scoped", "web"):
        return _err("Invalid network_policy. Allowed: offline, scoped, web.")
    if stage_round is not None and (type(stage_round) is not int or stage_round < 1):
        return _err("Invalid stage_round: must be a positive integer.")
    pin = str(pin_mode or "strict").strip().lower()
    if pin not in ("strict", "prefer"):
        return _err(f"Invalid pin_mode '{pin_mode}'. Allowed: strict, prefer.")
    norm_review_mode = str(review_mode or "auto").strip().lower()
    if norm_review_mode not in ("auto", "full", "delta"):
        return _err(
            f"Invalid review_mode '{review_mode}'. Allowed: auto, full, delta."
        )
    if norm_review_mode == "delta" and (
        role_enum != TaskRole.VERIFY_REVIEW or review_target != "integration" or review_paths
    ):
        return _err("delta_rereview_ineligible", detail="Delta requires an unsharded integration review.")
    tier_value: str | None = None
    if tier is not None and str(tier).strip():
        tier_value = str(tier).strip().lower()
        if tier_value not in (*_TIER_ORDER, "auto"):
            return _err(f"Invalid tier '{tier}'. Allowed: flagship, workhorse, fast, auto.")

    ac_models, ac_err = _parse_acceptance_criteria(acceptance_criteria)
    if ac_err is not None:
        return _err(ac_err, expected_item_schema=EXPECTED_AC_ITEM_SCHEMA)
    try:
        eff_tool_idle = (
            int(tool_idle_timeout_s)
            if tool_idle_timeout_s is not None
            else int(TaskBrief.model_fields["tool_idle_timeout_s"].default)
        )
        eff_reasoning = (
            int(reasoning_timeout_s)
            if reasoning_timeout_s is not None
            else int(TaskBrief.model_fields["reasoning_timeout_s"].default)
        )
        eff_max_inner_heal = (
            (2 if access_enum == AccessMode.WRITE else 0)
            if max_inner_heal is None
            else max_inner_heal
        )
        if int(timeout_s) <= 0:
            return _err(f"Invalid timeout_s '{timeout_s}': must be > 0.")
        if eff_tool_idle <= 0:
            return _err(f"Invalid tool_idle_timeout_s '{tool_idle_timeout_s}': must be > 0.")
        if eff_reasoning <= 0:
            return _err(f"Invalid reasoning_timeout_s '{reasoning_timeout_s}': must be > 0.")
        normalized_budget, budget_err = _optional_int_arg(
            max_tool_calls, name="max_tool_calls", allow_zero=True
        )
        if budget_err is not None:
            return _err(budget_err)
        brief = TaskBrief(
            role=role_enum,
            risk=risk_enum,
            goal=goal,
            summary=summary,
            background=background,
            files=files or [],
            upstream_refs=[],
            acceptance_criteria=ac_models,
            non_goals=non_goals or [],
            access=access_enum,
            network_policy=cast(NetworkPolicy | None, network_policy),
            stage_round=stage_round,
            write_scope=write_scope or [],
            max_changed_lines=max_changed_lines,
            max_changed_files=max_changed_files,
            max_tool_calls=normalized_budget,
            max_inner_heal=eff_max_inner_heal,
            allow_dependency_changes=bool(allow_dependency_changes),
            agent=agent or "auto",
            model=model,
            effort=effort,
            tier=tier_value,
            pin_mode=pin,  # type: ignore[arg-type]
            allow_tier_downgrade=bool(allow_tier_downgrade),
            provider=provider,
            provider_channel=provider_channel,
            exclude_families=[str(f) for f in (exclude_families or [])],
            depends_on=depends_on or [],
            frozen_paths=frozen_paths or [],
            review_target=review_target,
            override_reason=override_reason,
            safety_override_reason=safety_override_reason,
            timeout_s=timeout_s,
            tool_idle_timeout_s=eff_tool_idle,
            reasoning_timeout_s=eff_reasoning,
            extra_instructions=extra_instructions,
            task_profile=task_profile,
            requires_shell=requires_shell,
            competing_group=competing_group,
            review_paths=review_paths or [],
            salvage_on_timeout=(
                bool(salvage_on_timeout) if salvage_on_timeout is not None else True
            ),
        )
    except (ValidationError, TypeError, ValueError) as exc:
        if isinstance(exc, ValidationError) and exc.errors():
            return _err(f"Invalid task brief: {exc.errors()[0].get('msg', 'validation error')}")
        return _err(f"Invalid task brief: {exc}")

    group_name = parse_competing_group_target(brief.review_target)
    if group_name is not None:
        if brief.role != TaskRole.VERIFY_REVIEW or brief.access != AccessMode.READ_ONLY:
            return _err("competing_group review_target requires role='verify_review' and access='read_only'.")
        brief.review_target = f"competing_group:{group_name}"

    return task_ops.prepare_task_operation(
        run_id, request_id, project_root, brief, run_objective=run_objective, review_mode=norm_review_mode,
        allow_frozen_path_updates=allow_frozen_path_updates, tool_budget_mode=tool_budget_mode,
        allow_deferred_integration=allow_deferred_integration, _guard=_check_recursion_guard, _mutex=_file_mutex,
        services=task_ops.PrepareServices(
            detect_git=_detect_git_repo_cached, detect_p4=_detect_p4_repo_cached,
            contract=_load_project_contract_cached, discover=_quick_discovery_cached,
            review=_prepare_targeted_review, triage=triage_task_brief, write_triage=write_task_triage_snapshot,
            native_workspace=prepare_native_write_workspace, cleanup=_cleanup_aborted_prepared_task,
            same_volume=_same_volume, cap_receipt=_cap_dispatch_receipt,
        ),
    )


def _safe_review_pack_error(exc: BaseException) -> str:
    """Return a pack-build error that never includes command lines, env, or stdout."""
    if isinstance(exc, KeyError):
        return str(exc.args[0]) if exc.args else str(exc)
    if isinstance(exc, TimeoutExpired):
        return "command timed out"
    if isinstance(exc, CalledProcessError):
        return f"exit code {exc.returncode}"
    if isinstance(exc, P4DiffParseError):
        return str(exc)[:400]
    if isinstance(exc, SubprocessError):
        return type(exc).__name__
    return str(exc)


def _prepare_targeted_review(
    run_id: str, review_target: str, brief: TaskBrief, contract_root: Path, contract: ProjectContract,
    ledger: Ledger, paths: OhBrosPaths, existing_run: dict[str, Any] | None, base_commit: str | None,
    proj: Path, norm_review_mode: str, allow_deferred_integration: bool,
    *, detected_root: Path | None = None,
) -> str | tuple[TaskBrief, dict[str, Any]]:
    excl = list(brief.exclude_families)
    upstream_refs = list(brief.upstream_refs)
    safety_override = (brief.safety_override_reason or "").strip()
    group_name = parse_competing_group_target(review_target)
    # Gate 4a: AC-P2.4 Shift-Left Pre-Gate for task-ID reviews (never bypassed by safety_override_reason)
    if group_name is None and review_target not in ("integration", "workspace_diff"):
        if (shift_block := _check_task_shift_left_gate(run_id, review_target, ledger)) is not None:
            return _err("review_blocked_unverified", detail=shift_block)

    # Gate 4b: Verification-Before-Review Lock (blocks unverified or failed review targets)
    verified_state_id: str | None = None
    if group_name is None and not safety_override:
        review_block, verified_state_id = _check_review_target_verified_with_state(
            run_id,
            review_target,
            contract_root,
            ledger,
            paths,
            allow_deferred_integration=bool(allow_deferred_integration),
        )
        if review_block is not None:
            return _err("review_blocked_unverified", detail=review_block)

    # Auto-build sanitized blind review pack & auto-exclude implementer families
    review_pack_mode = "full"
    plan_v2 = review_target == "integration" and runner.load_perf_rollout_config(paths).review_plan_v2
    convergence = None
    arena_meta_path = None
    delta_escalation_reason = ""
    suggested_shards: list[list[str]] = []
    oversized_single_files: list[str] = []

    # Decision 3: never open an unbounded review loop (round_count == 0 is always allowed).
    if review_target == "integration" and not brief.review_paths:
        tasks = ledger.list_tasks(run_id)
        convergence = _evaluate_run_review_convergence(run_id, ledger, contract, tasks)
        same_open_round = False
        if verified_state_id and convergence.should_halt:
            rounds = _group_review_rounds([row for row in _completed_integration_reviews(tasks)
                                           if not plan_v2 or not row[1].review_paths])
            same_open_round = bool(rounds) and any(
                str(row[3].get("integration_state_id") or "").strip() == verified_state_id
                for row in rounds[-1]
            )
        if (
            convergence.round_count > 0
            and convergence.should_halt
            and not (same_open_round and convergence.trigger.startswith("round_cap"))
            and not (brief.override_reason or "").strip()
            and not safety_override
        ):
            return _err(
                "review_convergence_needs_decision",
                detail=convergence.reason,
                convergence=convergence.model_dump(mode="json"),
            )

    try:
        if review_target == "workspace_diff":
            # Create/check the run row WITHOUT binding the objective yet: every later
            # CRITICAL/routing/pack/prepare_task gate must pass before `runs.objective`
            # can be mutated. The post-prepare backfill below fills a still-blank objective.
            ledger.ensure_run(
                run_id, str(proj), objective="", base_commit=base_commit,
                logical_workspace_root=resolve_logical_workspace_root(proj, detected_root=detected_root),
            )
        pack = None
        if group_name is not None:
            pack, arena_meta_path = build_competing_group_blind_pack(
                run_id, group_name=group_name, ledger=ledger, paths=paths, rubric=_arena_rubric(brief),
            )
            review_pack_mode = "arena"
        elif (
            review_target == "integration"
            and not brief.review_paths
            and norm_review_mode in ("auto", "delta")
            and existing_run is not None
        ):
            try:
                pack, delta_escalation_reason = _build_eligible_delta_pack(
                    run_id,
                    ledger,
                    paths,
                    contract,
                    contract_root,
                    existing_run,
                    verified_state_id,
                    tasks,
                )
            except _DeltaStateMismatch as exc:
                return _err(str(exc))
            except (KeyError, ValueError, RuntimeError, OSError, SubprocessError) as exc:
                if norm_review_mode == "delta":
                    return _err("delta_rereview_ineligible", detail=str(exc)[:400])
                pack = None
                delta_escalation_reason = f"Delta pack build failed: {exc}"
            if pack is not None:
                review_pack_mode = "delta"
            elif norm_review_mode == "delta":
                return _err(
                    "delta_rereview_ineligible",
                    detail=delta_escalation_reason
                    or "No eligible prior full unsharded integration review.",
                )
        if pack is None:
            state_pin_kwargs = (
                _supported_kwargs(build_blind_review_pack, expected_state_id=verified_state_id)
                if verified_state_id is not None
                else {}
            )
            if not plan_v2 and convergence and convergence.round_count and norm_review_mode == "auto":
                latest = _group_review_rounds(_completed_integration_reviews(tasks))[-1]
                findings = [finding for _, previous, claimed, observed in latest
                            if not previous.review_paths and observed.get("review_verdict") == "fail"
                            and observed.get("review_coverage_ok") is True
                            for finding in _prior_finding_texts(claimed)]
                if findings:
                    state_pin_kwargs.update(_supported_kwargs(
                        build_blind_review_pack, prior_findings=findings[:10], include_context_pack=False,
                    ))
            pack = build_blind_review_pack(
                run_id,
                target=review_target,
                ledger=ledger,
                paths=paths,
                review_paths=brief.review_paths or None,
                **state_pin_kwargs,
            )
            review_pack_mode = "full"
    except (KeyError, ValueError, RuntimeError, OSError, SubprocessError) as exc:
        return _err(_safe_review_pack_error(exc))
    blind_pack_ref = str(pack.pack_path)
    upstream_refs.append(blind_pack_ref)
    live = runner._live_review_authors(ledger, run_id, review_target, paths)
    excl.extend(sorted((live | set(pack.implementer_families)).difference(excl)))
    brief = brief.model_copy(update={"upstream_refs": upstream_refs, "exclude_families": excl})
    info: dict[str, Any] = {"blind_review_pack": blind_pack_ref, "review_pack_mode": review_pack_mode}
    pack_state_id = getattr(pack, "integration_state_id", "")
    if (
        plan_v2
        and not brief.review_paths
        and review_pack_mode == "full"
        and isinstance(pack_state_id, str)
        and pack_state_id
    ):
        plan = ReviewPlan.from_pack(pack)
        plan_id = ledger.save_review_plan(run_id, pack_state_id, pack.spec_digest,
                                          plan.manifest, plan.shards, plan.cross_domain_shard)
        # Keep the immutable plan reachable even if a receipt or a single rename unit exceeds 4 KiB.
        plan_ref = paths.runs_dir / run_id / "reviews" / f"plan-{plan_id}.json"
        write_text_atomic(plan_ref, json.dumps(dict(plan_id=plan_id, state_id=pack_state_id,
                          spec_digest=pack.spec_digest, manifest=plan.manifest, shards=plan.shards,
                          cross_domain_shard=plan.cross_domain_shard), ensure_ascii=False))
        info["plan_ref"] = str(plan_ref)
        info.update(review_plan_page(ledger, run_id, plan_id))
    elif not plan_v2 and group_name is None and getattr(pack, "truncated", False):
        shard_plan = plan_review_shards(
            pack.target_diff_files,
            pack.omitted_files,
            file_patch_bytes=getattr(pack, "file_patch_bytes", None) or None,
            renames=getattr(pack, "renames", None) or None,
        )
        suggested_shards = shard_plan.shards[:6]
        oversized_single_files = shard_plan.oversized_single_files[:6]

    if convergence and convergence.trigger in ("checkpoint", "simplify"):
        info["review_convergence"] = convergence.model_dump(exclude={"oscillating_files", "recommended_options"})
    if arena_meta_path is not None:
        info["arena_meta_ref"] = str(arena_meta_path)
        info["spec_redacted"] = pack.spec_redacted
    if delta_escalation_reason:
        info["delta_escalation_reason"] = _shorten(delta_escalation_reason, 400)
    if suggested_shards:
        info["suggested_shards"] = suggested_shards
    if oversized_single_files:
        info["oversized_single_files"] = oversized_single_files
    if review_target == "workspace_diff" and group_name is None:
        try:
            pack_meta = parse_blind_review_pack_metadata(pack.pack_path)
        except OSError:
            pack_meta = {}
        flag = pack_ac_catalog_flag(pack_meta)
        decl = review_declarative_criteria(brief, pack_has_ac_catalog=flag)
        if decl:
            info["declarative_checklist"] = [
                {"id": ac.id.strip(), "text": _sanitize_spec_text(" ".join(ac.text.split()))}
                for ac in decl
            ]
    return brief, info


def _oh_bros_prepare_impl(*, created_out: list[str], **kwargs: Any) -> str:
    """Internal prepare entrypoint used by `oh_bros_prepare_dag`.

    `created_out` is the SAME list the batch rollback walks. It is installed *before* the real
    prepare runs (including on the ledger creation sink, so monkeypatched/in-process prepares are
    still tracked) so a task created just before a post-commit failure can never be stranded.
    """
    ledger_token = _CREATED_TASK_SINK.set(created_out)
    try:
        return oh_bros_prepare(**kwargs)
    finally:
        _CREATED_TASK_SINK.reset(ledger_token)


_MAX_DAG_PLAN_FILE_BYTES = 8 * 1024 * 1024
_DAG_PLAN_OUTSIDE_ROOT = "plan_file must reside inside project_root, the run directory, or plans directory."


def _open_dag_plan_fd(root: Path, candidate: Path) -> int:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    if sys.platform == "win32":
        return os.open(candidate, flags)

    # Pin each directory so an ancestor swapped after validation cannot redirect the open.
    flags |= getattr(os, "O_NONBLOCK", 0)
    directory_flags = flags | getattr(os, "O_DIRECTORY", 0)
    directory_fd = os.open(root, directory_flags)
    try:
        for part in candidate.relative_to(root).parts[:-1]:
            child_fd = os.open(part, directory_flags, dir_fd=directory_fd)
            os.close(directory_fd)
            directory_fd = child_fd
        return os.open(candidate.name, flags, dir_fd=directory_fd)
    finally:
        os.close(directory_fd)


def _read_dag_plan_file(root: Path, candidate: Path) -> str:
    if _has_reparse_under_base(root, candidate) is not False:
        raise ValueError("plan_file cannot traverse a symlink or reparse point.")
    resolved = candidate.resolve(strict=True)
    if root.resolve(strict=True) not in resolved.parents:
        raise ValueError(_DAG_PLAN_OUTSIDE_ROOT)
    before = candidate.lstat()
    if not stat.S_ISREG(before.st_mode):
        raise ValueError("plan_file must be a regular file.")
    fd = _open_dag_plan_fd(root, candidate)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(before, opened):
            raise ValueError("plan_file changed during open.")
        if sys.platform == "win32":
            final_path = _win32_final_path_for_fd(fd)
            if not final_path or os.path.normcase(final_path) != os.path.normcase(resolved):
                raise ValueError("plan_file handle does not match the validated path.")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            contents = stream.read(_MAX_DAG_PLAN_FILE_BYTES + 1)
    finally:
        os.close(fd)
    if len(contents) > _MAX_DAG_PLAN_FILE_BYTES:
        raise ValueError(f"plan_file exceeds {_MAX_DAG_PLAN_FILE_BYTES} bytes.")
    try:
        return contents.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("plan_file must be valid UTF-8.") from exc


def _load_dag_plan_file(
    plan_file: str, project_root: str, run_id: str, paths: OhBrosPaths, objective: str,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None, str]:
    """Load a local plan after run_id validation, without creating any state."""
    if not isinstance(plan_file, str) or not (raw := plan_file.strip()) or "\x00" in raw:
        raise ValueError("plan_file must be a non-empty path without NUL bytes.")
    if raw.startswith(("\\\\", "//")):
        raise ValueError("plan_file cannot be a UNC path.")
    raw_path = Path(raw)
    if ".." in raw_path.parts:
        raise ValueError("plan_file cannot contain '..'.")
    if raw_path.anchor and not raw_path.is_absolute():
        raise ValueError(_DAG_PLAN_OUTSIDE_ROOT)
    if not isinstance(project_root, str) or not project_root.strip():
        raise ValueError("project_root must be a non-empty string.")
    project = Path(project_root).expanduser().absolute()
    if is_reparse_or_symlink(project) or not project.is_dir():
        raise ValueError("project_root must be an existing directory without a symlink or reparse point.")

    candidate = raw_path if raw_path.is_absolute() else project / raw_path
    for root in (project, paths.runs_dir / run_id, paths.data_dir / "plans"):
        if root in candidate.parents and not is_reparse_or_symlink(root):
            break
    else:
        raise ValueError(_DAG_PLAN_OUTSIDE_ROOT)
    suffix = candidate.suffix.casefold()
    if suffix not in {".json", ".yaml", ".yml"}:
        raise ValueError("plan_file must have a .json, .yaml or .yml suffix.")
    contents = _read_dag_plan_file(root, candidate)
    try:
        data = json.loads(contents) if suffix == ".json" else yaml.safe_load(contents)
    except (ValueError, yaml.YAMLError, RecursionError, OverflowError) as exc:
        raise ValueError("Invalid JSON or YAML in plan_file.") from exc
    if not isinstance(data, dict):
        raise ValueError("plan_file must contain an object.")
    if data.keys() - {"slices", "contract_stage", "objective"}:
        raise ValueError("Unknown top-level field in plan_file. Allowed fields are slices, contract_stage and objective.")
    slices = data.get("slices")
    if not isinstance(slices, list):
        raise ValueError("plan_file requires a slices list.")
    stage = data.get("contract_stage")
    if stage is not None and not isinstance(stage, dict):
        raise ValueError("plan_file contract_stage must be an object or null.")
    file_objective = data.get("objective")
    if file_objective is not None and not isinstance(file_objective, str):
        raise ValueError("plan_file objective must be a string or null.")
    if not isinstance(objective, str):
        raise ValueError("objective must be a string.")
    inline = objective.strip()
    from_file = (file_objective or "").strip()
    if inline and from_file and inline != from_file:
        raise ValueError("Conflicting objective provided inline and in plan_file.")
    return slices, stage, inline or from_file


@mcp.tool()
def oh_bros_prepare_dag(
    run_id: str,
    project_root: str,
    objective: str = "",
    slices: list[dict[str, Any]] | None = None,
    contract_stage: dict[str, Any] | None = None,
    max_tool_calls: StrictInt | None = None,
    timeout_s: StrictInt | None = None,
    tool_idle_timeout_s: StrictInt | None = None,
    reasoning_timeout_s: StrictInt | None = None,
    task_profile: str | None = None,
    salvage_on_timeout: bool | None = None,
    plan_file: str | None = None,
) -> str:
    """Validate and prepare an entire contract-first DAG in a single MCP round-trip.

    Provide inline slices or a local JSON/YAML plan_file with slices and optional contract_stage
    and objective. Relative paths start at project_root. The file size limit is 8 MiB.

    Validation runs *before* any SQLite mutation, so duplicate / empty / unknown / cyclic /
    overlapping plans never leave partial task rows behind. Stage 0 is prepared first, then
    Stage 1 slices in topological order with their slice dependencies mapped to real task IDs.
    Both stages reject undeclared fields. Use `oh_bros_prepare` for `non_goals` or `competing_group`.
    Stage 0 writes `contract_paths`. Stage 1 defaults to write access and alone accepts `frozen_paths`.
    With evidence delivery enabled, eligible Stage 1 peers marked `micro-doc` or `micro-config`
    with positive `estimated_lines` can merge up to 500 lines per group. The receipt maps each
    merged task's owner slice to its original slice IDs in `coalesced_slices`.

    The `max_tool_calls` / timeout / `task_profile` / `salvage_on_timeout` arguments are
    DAG-level defaults applied to every slice whose own field is `None` (a slice `0` / `False`
    override wins). They are validated before any task row is created.
    """
    guard_err = _check_recursion_guard()
    if guard_err:
        return _err(guard_err)

    if slices is not None and plan_file is not None:
        return _err("Provide either slices or plan_file, not both.")
    if slices is None and plan_file is None:
        return _err("Provide either slices or plan_file.")
    if plan_file is not None and contract_stage is not None:
        return _err("Provide contract_stage inside plan_file, not as an inline argument.")

    # Validate every batch-level budget knob BEFORE touching SQLite or the filesystem.
    dag_defaults, budget_err = _validated_tool_budget_args(
        max_tool_calls=max_tool_calls,
        timeout_s=timeout_s,
        tool_idle_timeout_s=tool_idle_timeout_s,
        reasoning_timeout_s=reasoning_timeout_s,
    )
    if budget_err is not None:
        return _err(budget_err)
    dag_defaults["task_profile"] = task_profile
    dag_defaults["salvage_on_timeout"] = (
        bool(salvage_on_timeout) if salvage_on_timeout is not None else None
    )

    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
        if plan_file is not None:
            slices, contract_stage, objective = _load_dag_plan_file(plan_file, project_root, run_id, paths, objective)
    except OSError as exc:
        return _err(f"Cannot access plan_file or run directory: {exc}")
    except (ValueError, TypeError, RuntimeError) as exc:
        return _err(str(exc))
    if not isinstance(slices, list):
        return _err("invalid_slice: expected an object", expected_item_schema=EXPECTED_AC_ITEM_SCHEMA)

    def _normalize_dag_acceptance(raw: Any, *, label: str) -> dict[str, Any] | str:
        if isinstance(raw, (ModuleSlice, ContractStageSpec)):
            payload = raw.model_dump(mode="json")
        elif isinstance(raw, dict):
            payload = dict(raw)
        else:
            return f"{label}: expected an object"
        parsed, parse_err = _parse_acceptance_criteria(payload.get("acceptance_criteria"))
        if parse_err is not None:
            return parse_err
        payload["acceptance_criteria"] = [item.model_dump(mode="json") for item in parsed]
        return payload

    normalized_slices: list[dict[str, Any]] = []
    for raw in slices:
        normalized = _normalize_dag_acceptance(raw, label="invalid_slice")
        if isinstance(normalized, str):
            return _err(normalized, expected_item_schema=EXPECTED_AC_ITEM_SCHEMA)
        normalized_slices.append(normalized)
    try:
        module_slices = [ModuleSlice.model_validate(raw) for raw in normalized_slices]
    except (ValidationError, TypeError, ValueError) as exc:
        return _err(f"invalid_slice: {exc}")
    try:
        if contract_stage is None:
            stage: ContractStageSpec | None = None
        else:
            normalized_stage = _normalize_dag_acceptance(contract_stage, label="invalid_contract_stage")
            if isinstance(normalized_stage, str):
                return _err(normalized_stage, expected_item_schema=EXPECTED_AC_ITEM_SCHEMA)
            stage = ContractStageSpec.model_validate(normalized_stage)
    except (ValidationError, TypeError, ValueError) as exc:
        return _err(f"invalid_contract_stage: {exc}")

    try:
        coalesced_map: dict[str, list[str]] = {}
        if runner.load_perf_rollout_config(paths).evidence_delivery:
            est = {s.slice_id.strip(): s.estimated_lines for s in module_slices if s.estimated_lines is not None}
            if est:
                for module in module_slices:
                    if module.task_profile is None:
                        module.task_profile = dag_defaults["task_profile"]
                merged = coalesce_homogeneous_micro_slices(module_slices, estimated_lines=est, contract_stage=stage)
                module_slices, coalesced_map = extract_coalesced_slice_map(merged)
        plan = validate_and_partition_feature(
            run_id=run_id,
            project_root=project_root,
            objective=objective,
            slices=module_slices,
            contract_stage=stage,
        )
    except (ValueError, TypeError) as exc:
        return _err(str(exc))

    # prepare_dag_operation also checks write scopes, but only after opening the ledger.
    if plan_file is not None:
        contract = plan.stage0_contract
        if contract is not None and _has_invalid_write_scope(contract.contract_paths):
            return _err(f"prepare_dag_failed: invalid_write_scope: {contract.slice_id}")
        for module in plan.stage1_slices:
            if module.access == AccessMode.WRITE and _has_invalid_write_scope(module.write_scope):
                return _err(f"prepare_dag_failed: invalid_write_scope: {module.slice_id}")

    from oh_bros.runtime import AutonomousDagRuntime

    return task_ops.prepare_dag_operation(
        plan.model_dump(mode="json"), [sid for sid, _ in AutonomousDagRuntime._ordered_slices(plan)],
        paths=paths, prepare=_oh_bros_prepare_impl, rollback=_rollback_created_tasks,
        _guard=_check_recursion_guard, _mutex=_file_mutex, dag_defaults=dag_defaults,
        coalesced_slices=coalesced_map,
    )


# ─────────────────────────────────────────────────────────────────────────────
# 3. oh_bros_status
# ─────────────────────────────────────────────────────────────────────────────

_COMPLETED_STATES = (TaskState.SUCCEEDED.value, TaskState.ACCEPTED.value)
# Review tasks can terminalize through `acknowledge_findings` (`findings_logged`); they still count
# as completed for convergence rounds, Delta prior-review lookup, and pending-review tracking.
_COMPLETED_REVIEW_STATES = (*_COMPLETED_STATES, TaskState.FINDINGS_LOGGED.value)


_review_pending = integrator._has_pending_native_review


_dep_is_write = dep_is_write


def _task_dependency_ids(task: dict[str, Any]) -> list[str] | None:
    return parse_task_dependency_ids(task, allow_legacy_accepted_projection=True)[0]


def _truncate_utf8_bytes(text: str, max_bytes: int) -> tuple[str, bool]:
    """UTF-8-safe truncation at a BYTE budget (never splits a multi-byte char or emits U+FFFD)."""
    if max_bytes <= 0:
        return ("", bool(text))
    raw = text.encode("utf-8", errors="replace")
    if len(raw) <= max_bytes:
        return (text, False)
    clipped = raw[:max_bytes]
    while clipped:
        try:
            return (clipped.decode("utf-8"), True)
        except UnicodeDecodeError:
            clipped = clipped[:-1]
    return ("", True)


def _json_str_content_bytes(text: str) -> int:
    """Serialized JSON content bytes of `text` (JSON escapes counted, surrounding quotes excluded)."""
    return len(json.dumps(text, ensure_ascii=False).encode("utf-8", errors="replace")) - 2


def _truncate_json_bytes(text: str, max_bytes: int) -> tuple[str, bool]:
    """Truncate to a serialized-JSON content BYTE budget via binary search.

    Counts multi-byte UTF-8 AND JSON escapes (`\\x1f` -> `\\u001f`, `"`, `\\`), which can expand a
    short string 6x in the emitted envelope. Plain ASCII keeps exact character-budget parity.
    """
    if max_bytes <= 0:
        return ("", bool(text))
    text = text.encode("utf-8", errors="replace").decode("utf-8")
    if _json_str_content_bytes(text) <= max_bytes:
        return (text, False)
    lo, hi, best = 0, len(text), ""
    while lo <= hi:
        mid = (lo + hi) // 2
        if _json_str_content_bytes(text[:mid]) <= max_bytes:
            best = text[:mid]
            lo = mid + 1
        else:
            hi = mid - 1
    return (best, True)


def _bound_question_previews(
    questions: list[str], *, max_items: int, max_item_bytes: int, max_total_bytes: int
) -> tuple[list[str], bool]:
    """Bound a question preview list by COUNT and JSON CONTENT BYTES; report any loss."""
    kept: list[str] = []
    total_bytes = 0
    truncated = False
    for raw in questions:
        if len(kept) >= max_items:
            truncated = True
            break
        text, clipped = _truncate_json_bytes(str(raw), max_item_bytes)
        truncated = truncated or clipped
        text_bytes = _json_str_content_bytes(text)
        if total_bytes + text_bytes > max_total_bytes:
            truncated = True
            break
        kept.append(text)
        total_bytes += text_bytes
    return (kept, truncated)


def _bound_decision_questions(item: dict[str, Any]) -> dict[str, Any]:
    """Bound a pending decision's free text so verbose prose can never evict the whole door.

    `detail` <= 300 JSON content bytes; scope <= 8 items / 160 bytes each / 600 bytes total;
    questions <= 240 bytes each, 6 items, 700 bytes total. Full text stays in `MISSION.md`;
    `detail_truncated` / `scope_truncated` / `questions_truncated` flag any loss.
    """
    bounded = dict(item)
    detail = item.get("detail")
    if isinstance(detail, str) and detail:
        bounded_detail, detail_truncated = _truncate_json_bytes(detail, _MAX_DECISION_DETAIL_BYTES)
        bounded["detail"] = bounded_detail
        if detail_truncated:
            bounded["detail_truncated"] = True
    raw_scope = item.get("scope")
    if isinstance(raw_scope, list):
        # CJK paths are 3 bytes/char: a char cap silently overflows the 4 KiB envelope and lets
        # `cap_mcp_json` evict the whole blocking decision. Bound every scope entry by UTF-8 bytes.
        kept_scope, scope_truncated = _bound_question_previews(
            [str(raw) for raw in raw_scope],
            max_items=_MAX_DECISION_SCOPE_ITEMS,
            max_item_bytes=_MAX_DECISION_SCOPE_ITEM_BYTES,
            max_total_bytes=_MAX_DECISION_SCOPE_TOTAL_BYTES,
        )
        bounded["scope"] = kept_scope
        if scope_truncated:
            bounded["scope_truncated"] = True
    raw_questions = item.get("questions")
    if not isinstance(raw_questions, list):
        return bounded
    kept, truncated = _bound_question_previews(
        [str(raw) for raw in raw_questions],
        max_items=_MAX_DECISION_QUESTIONS,
        max_item_bytes=_MAX_DECISION_QUESTION_BYTES,
        max_total_bytes=_MAX_DECISION_QUESTIONS_TOTAL_BYTES,
    )
    bounded["questions"] = kept
    if truncated:
        bounded["questions_truncated"] = True
    return bounded


def _truncate_utf8(text: str, max_bytes: int) -> str:
    """Truncate text to at most `max_bytes` UTF-8 bytes without splitting multi-byte chars."""
    return _truncate_utf8_bytes(text, max_bytes)[0]


# Scalars must be removed explicitly before cap_mcp_json starts trimming lists.
_STATUS_OPTIONAL_KEYS = ("mission_uri", "mission_uri_omitted", "reader_brief")
_STATUS_SHEDDABLE_KEYS: frozenset[str] = frozenset(
    {*_STATUS_OPTIONAL_KEYS, "disabled_breakers", "assumptions", "tasks", "ready_tasks", "review_pending", "active_breakers"}
)


def _fit_first_pending_decision(payload: dict[str, Any], *, max_bytes: int = MCP_MAX_BYTES) -> None:
    """Guarantee `pending_human_decisions[0]` survives `cap_mcp_json` byte trimming.

    JSON-escaped previews serialize far larger than their UTF-8 text, and the cap sheds decisions
    before metadata such as `mission_ref`. Measure the untrimmable shell (identity, reason,
    options, refs) plus the first door with a trim-metadata margin; only if that is still
    oversized, drop previews in priority order: questions, scope, then detail (binary-searched).
    """
    if _json_bytes(payload) > max_bytes:
        for key in payload.keys() & _STATUS_OPTIONAL_KEYS:
            payload.pop(key)
            payload["_truncated"] = True
    pending = payload.get("pending_human_decisions")
    if not isinstance(pending, list) or not pending or not isinstance(pending[0], dict):
        return
    decision: dict[str, Any] = pending[0]

    def shell(*, with_trim_meta: bool) -> dict[str, Any]:
        frame: dict[str, Any] = {}
        for key, value in payload.items():
            if key == "pending_human_decisions":
                continue
            if key in _STATUS_SHEDDABLE_KEYS and isinstance(value, list):
                # `cap_mcp_json` empties trimmable lists in place (it never pops the key).
                frame[key] = []
            else:
                frame[key] = value
        frame["pending_human_decisions"] = [decision]
        frame["_truncated"] = True  # Realistic `cap_mcp_json` metadata: per-key `_trimmed_count` too.
        if with_trim_meta:
            frame["_trimmed_count"] = {
                **{key: 99 for key in _STATUS_SHEDDABLE_KEYS if key in payload},
                "pending_human_decisions": 99,
            }
        return frame

    def shell_bytes() -> int:
        # `cap_mcp_json` checks BOTH before and after adding `_trimmed_count`; stay >= both.
        return max(_json_bytes(shell(with_trim_meta=True)), _json_bytes(shell(with_trim_meta=False)))

    def fits() -> bool:
        # An already-fitting payload is returned verbatim by `cap_mcp_json` (no trim metadata).
        return _json_bytes(payload) <= max_bytes or shell_bytes() <= max_bytes

    if fits():
        return
    if decision.get("questions"):
        decision["questions"] = []
        decision["questions_truncated"] = True
        if fits():
            return
    if decision.get("scope"):
        decision["scope"] = []
        decision["scope_truncated"] = True
        if fits():
            return
    detail = decision.get("detail")
    if isinstance(detail, str) and detail:
        # The flag adds `,"detail_truncated":true` to EVERY measured shell, so set it before the search.
        decision["detail_truncated"] = True
        lo, hi, best = 0, len(detail), ""
        while lo <= hi:
            mid = (lo + hi) // 2
            decision["detail"] = detail[:mid]
            if fits():
                best = detail[:mid]
                lo = mid + 1
            else:
                hi = mid - 1
        decision["detail"] = best
        if fits():
            return
    # Last resort: compact verbose option effects and drop empty preview placeholders.
    options = decision.get("options")
    if isinstance(options, list):
        decision["options"] = [
            {"action": opt["action"]} for opt in options if isinstance(opt, dict) and opt.get("action")
        ]
    for key in ("detail", "scope", "questions"):
        if key in decision and not decision[key]:
            decision.pop(key, None)
    if fits():
        return
    # Shed non-blocking lists entirely (so the cap need not serialize empty placeholders or
    # `_trimmed_count`) and drop optional `None` metadata.
    for key in _STATUS_SHEDDABLE_KEYS:
        if key in payload:
            payload.pop(key, None)
            payload["_truncated"] = True
    for key in ("base_commit", "integration_branch"):
        if payload.get(key) is None:
            payload.pop(key, None)
    if fits():
        return
    # Both refs are preserved in MISSION.md (`mission_ref`): a real 40-char commit or integration
    # branch must never push the ONE surviving door over the cap. Drop them before `*_truncated`.
    for key in ("base_commit", "integration_branch"):
        if key in payload:
            payload.pop(key, None)
            payload["_truncated"] = True
    if fits():
        return
    # Absolute final step: drop the door's truncation flags (the cap may not add them anyway).
    for key in [key for key in decision if key.endswith("_truncated")]:
        decision.pop(key, None)
    if fits():
        return
    # Pigeonhole: an oversized `mission_ref` (~4 KiB) alone can consume the envelope. The one
    # surviving door is authoritative, so omit the redundant ref (derivable from the run dir)
    # instead of letting `cap_mcp_json` shed the only blocking decision.
    if "mission_ref" in payload:
        payload.pop("mission_ref")
        payload["mission_ref_omitted"] = True
        payload["_truncated"] = True
    for key in ("mission_artifact_ref", "pending_decision_count"):
        if fits():
            return
        payload.pop(key, None)


_MISSION_REFRESH_SIG: dict[Path, str] = {}


def _projection_output(
    paths: OhBrosPaths, run_id: str, channel: str, out: str, cfg: ContextBudgetConfig
) -> str:
    if cfg.mode != "off" or os.environ.get("OH_BROS_OBSERVE_HOST_PROJECTION") == "1":
        try:
            record_host_projection_bytes(paths, run_id, channel=channel, byte_count=len(out.encode("utf-8")))
        except Exception:
            pass  # Accounting must never prevent reading the projection.
    return out


def _snapshot_digest(value: Any) -> str:
    canonical = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8", errors="surrogatepass")).hexdigest()


def _run_breakers(tasks: list[dict[str, Any]], breakers: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # "default" is a shared placeholder, not evidence that two providers share an account.
    names = {
        str(task[field]).strip().lower()
        for task in tasks
        for field in ("provider_channel", "provider", "family", "account_fingerprint", "agent_id")
        if task.get(field)
    } - {"", "default", "unknown"}
    scoped = []
    for breaker in breakers:
        key = ":" + breaker["key"].lower().replace("#", ":") + ":"
        if any(f":{name}:" in key for name in names):
            scoped.append(breaker)
    return sorted(scoped, key=lambda breaker: breaker["key"])


def _focus_priority(entry: dict[str, Any], blocking: set[str]) -> int:
    state = entry["state"]
    if state == "needs_decision" or entry.get("cs") == "needs_decision" or entry["id"] in blocking:
        return 0
    if (
        state in ("failed", "interrupted") or entry.get("halt") == "same_cause"
        or "test_tampering" in entry or entry.get("reverted")
    ):
        return 1
    if state == "running":
        return 2
    if state in ("queued", "prepared"):
        return 3
    if state == "succeeded":
        return 4
    if state in ("accepted", "findings_logged", "cancelled", "superseded"):
        return 5
    return 6


def _focus_delta_output(
    capped: str, *, compact_tasks: list[dict[str, Any]], pending_changes: list[dict[str, Any]],
    prev_seq: int, latest_seq: int, cursor_at: Callable[[int], str],
) -> str:
    """Acknowledge only the contiguous prefix represented by the final wire payload."""
    page = json.loads(capped)
    tasks_by_id = {entry["id"]: entry for entry in compact_tasks}
    rows = page.get("tasks", [])
    first_pending = next((
        change["entity_id"] for change in pending_changes
        if change["entity_kind"] == "task" and change["entity_id"] in tasks_by_id
    ), None)
    if rows and first_pending and not any(row["id"] == first_pending for row in rows):
        # Blockers alone filled the page. Keep their decision projection and give the
        # last available task slot to the oldest unseen change to avoid a stuck cursor.
        rows[-1] = _focus_task_index(tasks_by_id[first_pending])
        while len(rows) > 1 and _json_bytes(page) > MCP_MAX_BYTES:
            rows.pop(-2)
        page = json.loads(cap_mcp_json(page, trim_tasks_from_front=False))

    returned_task_ids = {entry["id"] for entry in page.get("tasks", [])}
    returned_seq = prev_seq
    for change in pending_changes:
        if (
            change["entity_kind"] == "task" and change["entity_id"] in tasks_by_id
            and change["entity_id"] not in returned_task_ids
        ):
            break
        returned_seq = int(change["seq"])
    page["cursor"] = cursor_at(returned_seq)
    if returned_seq == latest_seq:
        page.pop("has_more_changes", None)
    return cap_mcp_json(page, trim_tasks_from_front=False)


def _focus_task_index(entry: dict[str, Any]) -> dict[str, Any]:
    index = {key: entry[key] for key in ("id", "role", "state", "int", "rev", "att")}
    if entry["role"] == "verify_review" and "arena_cov" in entry:
        index.update(digest=_truncate_utf8(entry.get("digest") or "", 160),
                     arena_cov=entry["arena_cov"], arena_verdict=entry["arena_verdict"])
    return index


@mcp.tool()
def oh_bros_status(
    run_id: str | None = None,
    view: Literal["legacy", "focus", "recovery"] = "legacy",
    cursor: str | None = None,
    task_id: str | None = None,
    limit: int | None = None,
) -> str:
    """List runs or return a <=4 KiB digest. Pass a review plan's next_cursor to fetch its next shard page."""
    if view not in ("legacy", "focus", "recovery"):
        return _err("view must be legacy, focus or recovery.")
    if limit is not None and (type(limit) is not int or limit <= 0):
        return _err("limit must be a positive integer.")
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    if run_id is None:
        runs = ledger.list_runs(limit=10)
        return cap_mcp_json(
            {
                "ok": True,
                "runs": [
                    {
                        "run_id": r["run_id"],
                        "status": r["status"],
                        "applied": r.get("applied_state", "unapplied"),
                        "branch": r.get("integration_branch"),
                        "objective": (r.get("objective") or "")[:90],
                        "updated_at": r["updated_at"],
                    }
                    for r in runs
                ],
            }
        )

    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))

    if page := re.fullmatch(r"review:([0-9a-f]{64}):([0-9]{1,10})", cursor or ""):
        try:
            payload_page = {"ok": True, **review_plan_page(ledger, run_id, page[1], int(page[2]))}
            if _json_bytes(payload_page) > MCP_MAX_BYTES:
                del payload_page["suggested_shards"]
                payload_page["shard_index"] = int(page[2])
                payload_page["plan_ref"] = str(paths.runs_dir / run_id / "reviews" / f"plan-{page[1]}.json")
            return cap_mcp_json(payload_page)
        except (KeyError, ValueError):
            return _err("Invalid review plan cursor")
    if view == "legacy":
        run_row = ledger.get_run(run_id)
        latest_seq = 0
        tasks = ledger.list_tasks(run_id) if run_row else []
    else:
        run_row, latest_seq, tasks, missing_task_ids = ledger._status_snapshot(run_id)
    if run_row is None:
        return _err(f"Run '{run_id}' not found.")

    run_dir = paths.runs_dir / run_id
    try:
        checkpoint_stat = (run_dir / "runtime_state.json").stat()
        checkpoint_stamp = (checkpoint_stat.st_mtime_ns, checkpoint_stat.st_size)
    except OSError:
        checkpoint_stamp = None
    # Strictly read-only: viewing status must never mutate the runtime checkpoint or authorize apply.
    runtime_checkpoint = load_runtime_checkpoint_readonly(run_dir)
    decisions = build_human_decisions_projection(
        run=run_row,
        tasks=tasks,
        runtime_checkpoint=runtime_checkpoint,
    )
    status_policy, status_prefs, _ = load_routing_policy_safe(paths)
    disabled_agents = preference_disabled_agents(paths)
    if not disabled_agents:
        raw_disabled = status_prefs.get("disabled_agents")
        if isinstance(raw_disabled, list):
            disabled_agents = [str(agent_id) for agent_id in raw_disabled]
    raw_breakers = [b.model_dump(mode="json") for b in ledger.list_breakers()]
    active_breakers, disabled_breakers = project_breakers_for_display(
        raw_breakers, disabled_agents=disabled_agents,
    )
    status_root = _resolve_run_project_root(run_row)
    status_contract = load_project_contract(status_root) if status_root is not None else ProjectContract()
    risk_meta_map = build_run_task_risk_meta(
        tasks,
        ledger=ledger,
        project_root=status_root,
        contract=status_contract,
        min_lane=status_policy.min_lane,
        run_dir=run_dir,
    )
    cfg = load_context_budget_config(paths)
    pending = decisions["pending_human_decisions"]
    breaker_entries = [
        {"key": b["key"], "state": b["state"], "kind": b.get("failure_kind")}
        for b in active_breakers
    ]
    snapshot_cursor = ""
    reset = False
    pending_changes: list[dict[str, Any]] = []
    changed_task_first_seq: dict[str, int] = {}
    prev_seq = latest_seq
    arena_trust_by_task: dict[str, tuple[bool, str]] = {}
    if view != "legacy":
        epoch = get_run_checkpoint_epoch(paths, run_id)
        intent_rev = int(run_row.get("intent_revision") or 0)
        eff_obj_sha = str(run_row.get("effective_objective_sha256") or "")
        breaker_entries = _run_breakers(tasks, breaker_entries)
        breaker_digest = _snapshot_digest(breaker_entries)
        task_versions = []
        unlogged_tasks = []
        for task in tasks:
            if view == "focus" and task["role"] == "verify_review":
                judge = _task_brief_or_none(task.get("brief_json"))
                if judge and parse_competing_group_target(judge.review_target) is not None:
                    judge_obs, _, _ = parse_current_result(task)
                    arena_trust_by_task[task["task_id"]] = review_evidence_trusted(
                        brief=judge, task_row=task, observed=judge_obs, run_row=run_row, ledger=ledger, run_dir=run_dir,
                    )
            version = (
                task["task_id"], task["revision"], task["attempt"], task["state"], bool(task.get("integrated")),
                risk_meta_map[task["task_id"]]["risk_effective"],
            )
            task_versions.append(version)
            digest = compute_task_logged_state_digest(task)
            if str(task.get("logged_state_digest") or "") != digest:
                unlogged_tasks.append((*version, digest))
        count_delta = len(tasks) - int(run_row.get("logged_task_count") or 0)
        ext_digest = _snapshot_digest((
            run_id, epoch, intent_rev, eff_obj_sha, checkpoint_stamp, breaker_digest, len(active_breakers),
            sorted(unlogged_tasks), count_delta, missing_task_ids, run_row.get("status"), run_row.get("applied_state"),
            sorted((tid, trusted, reason) for tid, (trusted, reason) in arena_trust_by_task.items()),
        ))[:12]
        data_digest = _snapshot_digest((
            sorted(task_versions), pending, run_row.get("status"), run_row.get("applied_state"),
        ))[:12]
        filter_digest = _snapshot_digest((task_id or "", limit or 0))[:8]

        def cursor_at(seq: int) -> str:
            # External changes invalidate even a partially consumed sequence range.
            return f"v2:{epoch}:{intent_rev}:{seq}:{ext_digest}:{data_digest}{filter_digest}"

        snapshot_cursor = cursor_at(latest_seq)
        if view == "focus" and cursor == snapshot_cursor:
            out = cap_mcp_json({"ok": True, "changed": False, "run_id": run_id, "view": view, "cursor": cursor})
            return _projection_output(paths, run_id, "status", out, cfg)
        previous = re.fullmatch(r"v2:(\d{1,20}):(\d{1,20}):(\d{1,20}):([0-9a-f]{1,32}):([0-9a-f]{1,32})", cursor or "")
        if previous:
            prev_seq = int(previous[3])
            reset = (
                int(previous[1]) < epoch or int(previous[2]) != intent_rev
                or previous[4] != ext_digest or prev_seq > latest_seq
                or (prev_seq == latest_seq and previous[5][:len(data_digest)] != data_digest)
            )
            if view == "focus" and not reset and not task_id and prev_seq < latest_seq:
                for change in ledger.list_context_changes(run_id, after_seq=prev_seq, limit=200):
                    seq = int(change["seq"])
                    if seq > latest_seq:
                        break
                    pending_changes.append(change)
                    if change["entity_kind"] == "task":
                        changed_task_first_seq.setdefault(change["entity_id"], seq)
        elif legacy := re.fullmatch(r"v1:(\d{1,20}):.+", cursor or ""):
            reset = int(legacy[1]) < epoch or intent_rev > 0

    # Include direct SQL edits and the actual decision projection even on coarse timestamp filesystems.
    mission_path = run_dir / "MISSION.md"
    task_stamps = [
        (t["task_id"], t["state"], t["revision"], t["attempt"], t.get("integrated"), t.get("updated_at"),
         t["role"], t["agent_id"], t["family"], t.get("digest"), hash(t.get("result_json") or ""))
        for t in tasks
    ]
    review = _evaluate_run_review_convergence(run_id, ledger, status_contract, tasks)
    convergence_dict: dict[str, Any] | None = None
    if review.trigger != "none":
        convergence_dict = {
            "should_halt": review.should_halt, "trigger": review.trigger, "round_count": review.round_count,
            "round_limit": review.round_limit, "oscillating_files": review.oscillating_files[:4],
        }
        if not review.should_halt:
            convergence_dict["reason"] = review.reason
    signature = _snapshot_digest((
        run_row, task_stamps, checkpoint_stamp, decisions, convergence_dict, risk_meta_map, active_breakers, disabled_breakers,
    ))
    if _MISSION_REFRESH_SIG.get(mission_path) != signature or not mission_path.is_file():
        update_mission_file(
            run_dir, run=run_row, tasks=tasks, breakers=raw_breakers, disabled_agents=disabled_agents,
            task_risk_meta=risk_meta_map, runtime_checkpoint=runtime_checkpoint, review_convergence=convergence_dict, write_recovery=False,
        )
        if mission_path not in _MISSION_REFRESH_SIG and len(_MISSION_REFRESH_SIG) >= 256:
            _MISSION_REFRESH_SIG.pop(next(iter(_MISSION_REFRESH_SIG)))
        _MISSION_REFRESH_SIG[mission_path] = signature

    if view == "recovery":
        recovery = {
            "ok": True, "run_id": run_id, "view": view, "cursor": snapshot_cursor,
            "mission_ref": str(mission_path), "recovery_markdown": "",
        }
        recovery_path = recovery_view_path(run_dir)
        if recovery_path.is_file():
            recovery["recovery_ref"] = str(recovery_path)
        host_state, host_state_err = inspect_host_state(run_dir)
        if host_state is not None and host_state.run_id != run_id:
            host_state, host_state_err = None, "host state run_id mismatch"
        with suppress(OSError):
            if host_state is not None or (host_state_err is not None and _host_state_exists(run_dir)):
                recovery["host_state_ref"] = host_state_rel_ref(run_id)
        markdown = render_recovery_view(
            run_row, tasks, runtime_checkpoint=runtime_checkpoint, decisions=decisions,
            max_chars=cfg.worker.epoch_card_max_chars, run_dir=run_dir,
            host_state=host_state, host_state_error=host_state_err,
        )
        min_markdown_bytes = _json_str_content_bytes(markdown.split("\n", 1)[0] + "\n...[truncated]")
        if _json_bytes(recovery) + min_markdown_bytes > MCP_MAX_BYTES:
            recovery["mission_ref"] = f"{run_id}/MISSION.md"
            if "recovery_ref" in recovery:
                recovery["recovery_ref"] = f"{run_id}/context/recovery.v1.md"
        budget = MCP_MAX_BYTES - _json_bytes(recovery)
        if _json_str_content_bytes(markdown) > budget:
            marker = "\n...[truncated]"
            prefix, _ = _truncate_json_bytes(markdown, budget - _json_str_content_bytes(marker))
            markdown = prefix.rpartition("\n")[0] + marker
        recovery["recovery_markdown"] = markdown
        return _projection_output(paths, run_id, "status", cap_mcp_json(recovery, max_bytes=MCP_MAX_BYTES), cfg)

    selected = tasks
    if view == "focus":
        selected = sorted(
            (t for t in tasks if not task_id or t["task_id"] == task_id),
            key=lambda t: (t.get("updated_at") or "", t["revision"], t["task_id"]), reverse=True,
        )
    compact_tasks = []
    for t in selected:
        wb = risk_meta_map.get(str(t["task_id"])) or compute_task_risk_meta(
            t,
            ledger=ledger,
            project_root=status_root,
            contract=status_contract,
            min_lane=status_policy.min_lane,
            run_dir=run_dir,
        )
        entry: dict[str, Any] = {
            "id": t["task_id"],
            "role": t["role"],
            "agent": t["agent_id"],
            "family": t["family"],
            "state": t["state"],
            "int": bool(t.get("integrated")),
            "rev": t["revision"],
            "att": t["attempt"],
            "digest": (t.get("digest") or "")[:160],
            "lane": wb["lane"],
            "risk_static": wb["risk_static"],
            "risk_effective": wb["risk_effective"],
            "ratchet_events": wb["ratchet_events"],
            "friction_removed": wb["friction_removed"],
        }
        if t.get("tier"):
            entry["tier"] = t["tier"]
        if t.get("provider_channel"):
            entry["ch"] = t["provider_channel"]
        if t.get("result_json"):
            obs, claimed, _ = parse_current_result(t)
            if obs:
                if t["task_id"] in arena_trust_by_task:
                    trusted, _ = arena_trust_by_task[t["task_id"]]
                    verdict = obs.get("review_verdict") or "unverified"
                    if verdict == "pass" and not trusted:
                        verdict = "unverified"
                        entry["digest"] = re.sub(r"\bverdict=pass\b", "verdict=unverified", entry["digest"])
                    entry.update(
                        digest=_truncate_utf8(entry["digest"], 160),
                        arena_cov=f"{obs.get('arena_candidates_covered', 0)}/{obs.get('arena_candidates_total', 0)}",
                        arena_verdict=verdict,
                    )
                entry["refs"] = {
                    "report": obs.get("report_artifact_ref"),
                    "diff": obs.get("diff_artifact_ref"),
                }
                if obs.get("test_tampering_detected"):
                    entry["test_tampering"] = obs.get("tampered_files", [])
                if isinstance(obs.get("reverted_violations"), list) and obs["reverted_violations"]:
                    entry["reverted"] = obs["reverted_violations"][:5]
            if claimed:
                if claimed.get("open_questions"):
                    questions, _ = split_open_questions(claimed["open_questions"])
                    if questions:
                        # Bound count + per-item/total UTF-8 bytes: verbose CJK prose must never
                        # blow the 4 KiB envelope (the full text stays in MISSION.md).
                        preview, questions_truncated = _bound_question_previews(
                            questions,
                            max_items=_MAX_TASK_QUESTIONS,
                            max_item_bytes=_MAX_TASK_QUESTION_BYTES,
                            max_total_bytes=_MAX_TASK_QUESTIONS_TOTAL_BYTES,
                        )
                        entry["open_questions"] = preview
                        if questions_truncated:
                            entry["open_questions_truncated"] = True
                claimed_status = str(claimed.get("status") or "")[:24]
                if claimed_status not in ("done", "unknown", ""):
                    entry["cs"] = claimed_status
        try:
            if int(t.get("failure_streak") or 0) >= 2:
                entry["halt"] = "same_cause"
        except (TypeError, ValueError):
            pass
        compact_tasks.append(entry)

    payload: dict[str, Any] = {
        "ok": True,
        "run_id": run_id,
        "base_commit": run_row.get("base_commit"),
        "integration_branch": run_row.get("integration_branch"),
        "applied_state": run_row.get("applied_state", "unapplied"),
        "mission_ref": str(mission_path),
        "pending_decision_count": len(pending),
        "reader_brief": build_reader_brief(
            run=run_row, tasks=tasks, pending_decisions=pending, review_convergence=convergence_dict,
            runtime_checkpoint=runtime_checkpoint, max_bytes=500),
        "ready_tasks": _compute_ready_tasks(tasks),
    }
    if mission_uri := safe_file_uri(mission_path):
        payload["mission_uri"] = mission_uri
    else:
        payload["mission_uri_omitted"] = True
    if artifact_ref := runs_relative_ref(mission_path, paths.runs_dir):
        payload["mission_artifact_ref"] = artifact_ref
    pending_review = _review_pending(tasks)
    if pending_review:
        payload["review_pending"] = pending_review
    payload["pending_human_decisions"] = [
        _bound_decision_questions(item)
        for item in decisions["pending_human_decisions"]
        if isinstance(item, dict)
    ]
    if convergence_dict is not None:
        payload["review_convergence"] = convergence_dict
    if view == "focus":
        blocking = {item["task_id"] for item in pending if item.get("task_id")}

        def focus_order(entry: dict[str, Any]) -> tuple[int, int]:
            priority = _focus_priority(entry, blocking)
            first_seq = changed_task_first_seq.get(entry["id"])
            if priority == 0:
                return (0, first_seq if first_seq is not None else latest_seq + 1)
            if first_seq is not None:
                return (1, first_seq)
            return (2, priority)

        compact_tasks.sort(key=focus_order)
        payload.update(
            view=view, cursor=snapshot_cursor, total_tasks=len(tasks), task_counts=dict(Counter(t["state"] for t in tasks)),
            active_breakers=breaker_entries, all_breakers_count=len(active_breakers),
        )
        if reset:
            payload["reset"] = True
        if pending_changes:
            # Reserve both the flag and the widest possible sequence before byte trimming.
            payload["has_more_changes"] = True

        payload["tasks"] = [
            _focus_task_index(entry) if _focus_priority(entry, blocking) == 5 else entry
            for entry in compact_tasks[:limit]
        ]
        # Reserve the head index alongside the first decision, even for very large reports.
        if compact_tasks and _json_bytes(payload) > MCP_MAX_BYTES:
            head = _focus_task_index(compact_tasks[0])
            _fit_first_pending_decision(payload, max_bytes=MCP_MAX_BYTES - _json_bytes(head))
            rows = payload.setdefault("tasks", [head])
            shell = {key: [] if key in _STATUS_SHEDDABLE_KEYS and isinstance(value, list) else value
                     for key, value in payload.items()}
            shell["pending_human_decisions"] = payload["pending_human_decisions"][:1]
            shell.update(tasks=rows[:1], _truncated=True)
            if _json_bytes(shell) > MCP_MAX_BYTES:
                rows[0] = head
                payload["_truncated"] = True
        else:
            _fit_first_pending_decision(payload)
        out = cap_mcp_json(payload, trim_tasks_from_front=False)
        if pending_changes:
            out = _focus_delta_output(
                out, compact_tasks=compact_tasks, pending_changes=pending_changes,
                prev_seq=prev_seq, latest_seq=latest_seq, cursor_at=cursor_at,
            )
        return _projection_output(paths, run_id, "status", out, cfg)
    if decisions["assumptions"]:
        # Re-bound at the MCP boundary: a single huge assumption must never starve the
        # blocking decisions while `cap_mcp_json` trims to 4 KiB.
        payload["assumptions"] = [
            {
                "task_id": str(item.get("task_id") or "")[:80],
                "text": str(item.get("text") or "")[:240],
            }
            for item in decisions["assumptions"]
            if isinstance(item, dict)
        ]
    payload["tasks"] = compact_tasks
    payload["active_breakers"] = breaker_entries
    if disabled_breakers:
        payload["disabled_breakers"] = [
            {"key": b["key"], "state": b["state"], "kind": b.get("failure_kind")}
            for b in disabled_breakers
        ]
    _fit_first_pending_decision(payload)
    return _projection_output(paths, run_id, "status", cap_mcp_json(payload), cfg)


# ─────────────────────────────────────────────────────────────────────────────
# 4. oh_bros_decide
# ─────────────────────────────────────────────────────────────────────────────


@mcp.tool()
def oh_bros_decide(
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
    integration_mode: Literal["sync", "async"] = "sync",
    idempotency_key: str | None = None,
    superseded_by: str | None = None,
) -> str:
    """Record an orchestrator decision (`accept` | `continue` | `reroute` | `cancel` |
    `acknowledge_findings` | `supersede`) with revision CAS.
    - `accept` integrates synchronously by default. For a non-deferred write, use
      `integration_mode="async"` with a unique idempotency_key and follow the job_id and
      after_seq with `oh-bros wait`. A null verification_passed means verification is pending.
    - `continue`: resumes same `(session_id, cwd)` on next `oh-bros exec <task_id>`; pass
      `expand_write_scope=[...]` to extend a write task's scope through the same path/glob, parallel
      lease, and S1-S7 triage gates as `prepare` (upward-only risk ratchet; CRITICAL requires reroute).
    - `reroute`: picks the next eligible agent/channel and generates a compact handoff (`clean_base` default,
      or `carry_diff`). Channel outages (quota/auth/rate) swap to another healthy channel at the SAME tier;
      quality rework (`rework_reason` or `escalate_tier=true`) escalates `fast -> workhorse -> flagship`.
    - `acknowledge_findings`: closes a completed read-only task (review/explore/design) as `findings_logged`.
    - `supersede` closes an unintegrated task. Pass `superseded_by` to link its same-run replacement.
      Live dependents require a replacement or an audited `override_reason`.
    - `cancel`: terminal cancellation; accepts `failure_attribution="hang"` to record a liveness strike.
    For continue/reroute, tool_budget_mode selects adaptive, strict or disabled.
    Tool-budget overrides (`continue`/`reroute` only): `max_tool_calls` pins the next attempt's budget
    (`0` disables the guard), `reset_max_tool_calls=True` clears the explicit pin (back to inherited),
    and `timeout_s` / `tool_idle_timeout_s` / `reasoning_timeout_s` override the attempt timeouts.
    Budget-only changes are NOT a spec revision: a pure tool-budget abort is recorded as
    `FailureKind.TIMEOUT` (`_NON_ROOT_CAUSE_KINDS`, so it never trips `same_root_cause_x2`), while after
    `same_root_cause_x2` (two identical deterministic failures) a budget-only `reroute` stays blocked
    until the caller also passes `rework_reason`, escalates the tier, or changes the spec/scope.
    When the previous attempt hit its tool budget, the response carries a read-only `tool_budget_hint`
    with `suggested_max_tool_calls` and `suggested_mode`. Only explicit overrides change the budget.
    Hard gates (bypassable ONLY with an audited `override_reason`): `accept` requires green observed evidence;
    at most 2 `continue`s per task (`max_continues_reached`); after the same deterministic failure twice
    (`same_root_cause_x2`) `continue` and a verbatim same-tier `reroute` are blocked (use `rework_reason`/tier
    escalation, change the spec, or cancel).
    `adjudicate_findings` records review findings (`finding_key`, `disposition`, `rationale`, optional
    `severity`/`decided_by`) in the same transaction as the decision.
    """
    return task_ops.decide_task_operation(
        run_id, task_id, revision, decision, feedback=feedback, reroute_agent=reroute_agent,
        integration_mode=integration_mode, idempotency_key=idempotency_key, superseded_by=superseded_by,
        handoff_mode=handoff_mode, rework_reason=rework_reason, escalate_tier=escalate_tier,
        override_reason=override_reason, defer_integration_verify=defer_integration_verify,
        failure_attribution=failure_attribution, verify_scope=verify_scope,
        adjudicate_findings=adjudicate_findings, expand_write_scope=expand_write_scope,
        tool_budget_mode=tool_budget_mode,
        max_tool_calls=max_tool_calls, reset_max_tool_calls=reset_max_tool_calls, timeout_s=timeout_s,
        tool_idle_timeout_s=tool_idle_timeout_s, reasoning_timeout_s=reasoning_timeout_s,
        _resolve_paths=resolve_paths, _guard=_check_recursion_guard, _mutex=_file_mutex,
        _integrate=integrate_accepted_tasks,
        services=task_ops.DecideServices(
            discovery=DiscoveryEngine, router=Router, contract=load_project_contract,
            cached_contract=_load_project_contract_cached, triage=triage_task_brief,
            resolve_handoff=_resolve_auto_handoff_bytes, build_handoff=build_reroute_handoff,
            release_gate=_evaluate_release_gate, ready_tasks=_compute_ready_tasks,
            native_workspace=prepare_native_write_workspace, cap_receipt=_cap_dispatch_receipt,
        ),
    )


# ─────────────────────────────────────────────────────────────────────────────
# 5. oh_bros_artifact
# ─────────────────────────────────────────────────────────────────────────────


def _arena_judge_binding(
    run_dir: Path, group_name: str, task: dict[str, Any], brief: dict[str, Any],
) -> str | None:
    observed = _task_result_parts(task)[1].get("arena_binding_sha256")
    if is_arena_binding(observed):
        return observed
    refs = brief.get("upstream_refs")
    if not isinstance(refs, list) or not all(isinstance(ref, str) for ref in refs):
        return None
    pack = arena_pack_ref(refs, group_name)
    try:
        return arena_ref_binding(run_dir, pack) if pack is not None else None
    except (OSError, ValueError, RuntimeError):
        return None


@mcp.tool()
def oh_bros_arena_result(
    run_id: str, group_name: str, binding_sha256: str | None = None, task_id: str | None = None,
) -> str:
    """Reveal a group's latest snapshot or a pinned binding or judge task after all judges are released.

    If both selectors are supplied, they must identify the same snapshot.
    """
    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
        group_name = validate_competing_group_name(group_name)
    except (OSError, RuntimeError, ValueError) as exc:
        return _err(str(exc))
    if binding_sha256 is not None and not is_arena_binding(binding_sha256):
        return _err("arena_invalid_selector")
    if task_id is not None and (not isinstance(task_id, str) or not task_id.strip()):
        return _err("arena_invalid_selector")
    try:
        tasks = Ledger(paths.db_path).list_tasks(run_id)
        pending = arena_pending_judges(tasks, group_name)
        if pending:
            return json.dumps({"ok": True, "sealed": True, "pending": pending})
        run_dir = paths.runs_dir / run_id
        if task_id is not None:
            task = next((row for row in tasks if row["task_id"] == task_id), None)
            if task is None or (brief := arena_group_brief(task, group_name)) is None:
                return _err("arena_result_unavailable")
            resolved_binding = _arena_judge_binding(run_dir, group_name, task, brief)
            if resolved_binding is None:
                return _err("arena_binding_lost")
            if binding_sha256 is not None and binding_sha256 != resolved_binding:
                return _err("arena_invalid_selector")
        elif binding_sha256 is not None:
            resolved_binding = binding_sha256
        else:
            resolved_binding = resolve_latest_arena_binding(run_dir, group_name)
        meta = read_arena_snapshot(run_dir, group_name, resolved_binding)
        if meta["binding_sha256"] != resolved_binding:
            return _err("arena_result_unavailable")
        return json.dumps({
            "ok": True, "sealed": False, "binding_sha256": meta["binding_sha256"], "candidates": meta["candidates"],
        }, ensure_ascii=False)
    except (OSError, RuntimeError, KeyError, ValueError, TypeError, AttributeError, sqlite3.Error):
        return _err("arena_result_unavailable")


@mcp.tool()
def oh_bros_artifact(
    ref: str,
    offset: int = 0,
    limit: int = 12_000,
    expected_sha256: str | None = None,
    view: str = "raw",
    section: str | None = None,
) -> str:
    """Paginate an artifact file (`report.md`, `diff.patch`, `blind-*.md`, `MISSION.md`, `_roster_full.json`)
    within the 16 KiB artifact envelope. Only files under the Oh-Bros runs directory are readable
    (ledger DB / overlays are blocked). The default 12 KB page fits most reports in one host turn.
    The readable `blind-*.md` packs exclude host-sealed `reviews/blind-arena-*` copies.
    Supply expected_sha256 to reject stale pages when the whole file digest has changed.
    Use view="index" for an outline or view="section" with a section ID or title for scoped pages.
    """
    paths = resolve_paths()
    denied = "Access denied: artifact path must reside inside the Oh-Bros runs directory."
    raw_ref = str(ref)
    if raw_ref.replace("\\", "/").startswith("//"):
        return _err(denied)
    try:
        runs_root = paths.runs_dir.resolve()
        path = Path(raw_ref).expanduser()
        target = (path if path.is_absolute() else runs_root / raw_ref).resolve()
    except (OSError, RuntimeError, ValueError):
        return _err(denied)
    if not (target == runs_root or runs_root in target.parents):
        return _err(denied)
    if _is_sensitive_artifact(target):
        return _err("Access denied: ledger databases and DSH overlay files are not readable artifacts.")
    if _is_secret_bearing_artifact(target, runs_root):
        return _err(
            "Access denied: project snapshots/backups (baseline_snapshot, rollback_backup) and "
            "`.env*` / `.envrc` secret files are not readable artifacts."
        )

    if is_arena_unblind_artifact(target, runs_root):
        return _err("Access denied: artifact is host-sealed.")
    norm_view = (view or "raw").strip().lower()
    if norm_view not in ("raw", "index", "section"):
        return _err("view must be one of: raw, index, section.")
    try:
        safe_offset = int(offset)
        safe_limit = int(limit)
    except (TypeError, ValueError):
        return _err("offset and limit must be integers.")

    def emit(data: dict[str, Any]) -> str:
        out = cap_mcp_json(data, max_bytes=ARTIFACT_MAX_BYTES)
        parts = target.relative_to(runs_root).parts
        if len(parts) >= 2:
            return _projection_output(paths, parts[0], "artifact", out, load_context_budget_config(paths))
        return out

    if norm_view != "raw":
        try:
            if norm_view == "index":
                result = index_artifact_file(target, expected_sha256=expected_sha256, max_json_bytes=ARTIFACT_MAX_BYTES)
            else:
                if not section or not section.strip():
                    return _err("section is required when view='section'.")
                result = read_artifact_section(
                    target, section, offset=safe_offset, limit=safe_limit,
                    max_json_bytes=ARTIFACT_MAX_BYTES, expected_sha256=expected_sha256,
                )
        except OSError as exc:
            return _err(f"Failed to read artifact: {exc}")
        if result.get("stale_artifact"):
            return emit({"ok": False, "error": "stale_artifact", **result})
        if norm_view == "section" and result.get("error"):
            return emit({"ok": False, **result})
        return emit({"ok": True, **result})

    slice_kwargs = _supported_kwargs(
        read_artifact_slice, max_json_bytes=ARTIFACT_MAX_BYTES, expected_sha256=expected_sha256,
    )
    try:
        sliced = read_artifact_slice(target, offset=safe_offset, limit=safe_limit, **slice_kwargs)
    except OSError as exc:
        return _err(f"Failed to read artifact: {exc}")
    payload: dict[str, Any] = {"ok": True, **sliced}

    # Escape-aware shrink: JSON-escaping (quotes, backslashes, control chars) can double+ the byte size,
    # so re-slice with a proportionally smaller byte window instead of collapsing into a content-less page.
    for _ in range(10):
        size = _json_bytes(payload)
        if size <= ARTIFACT_MAX_BYTES or not sliced.get("exists"):
            break
        read_n = int(sliced.get("bytes_read") or 0)
        if read_n <= 64:
            break
        content_bytes = max(1, _json_bytes(sliced.get("content", "")))
        overhead = size - content_bytes
        budget = ARTIFACT_MAX_BYTES - overhead - 24
        new_limit = int(read_n * max(budget, 0) / content_bytes)
        if new_limit >= read_n:
            new_limit = read_n - max(1, read_n // 8)
        new_limit = max(64, new_limit)
        try:
            sliced = read_artifact_slice(target, offset=safe_offset, limit=new_limit, **slice_kwargs)
        except OSError as exc:
            return _err(f"Failed to read artifact: {exc}")
        payload = {"ok": True, **sliced}
    if sliced.get("stale_artifact"):
        payload = {"ok": False, "error": "stale_artifact", **sliced}
    return emit(payload)


# ─────────────────────────────────────────────────────────────────────────────
# 6. oh_bros_report_submit
# ─────────────────────────────────────────────────────────────────────────────


def _claimed_rel_path(project_root: Path, raw: str) -> str:
    text = str(raw).strip().replace("\\", "/").removeprefix("./")
    try:
        candidate = Path(raw)
        if candidate.is_absolute():
            rel = os.path.relpath(os.path.abspath(str(candidate)), os.path.abspath(str(project_root)))
            text = rel.replace("\\", "/")
    except (OSError, ValueError):
        pass
    return text


_DEFAULT_DETECT_P4_REPO = detect_p4_repo


def _detect_p4_info_for_mcp(project_root: Path) -> P4WorkspaceInfo:
    """Honor a monkeypatched `detect_p4_repo`; otherwise return full workspace info."""
    if detect_p4_repo is not _DEFAULT_DETECT_P4_REPO:
        try:
            is_p4, client_root, _name = detect_p4_repo(project_root)
        except Exception:
            return P4WorkspaceInfo(False)
        root = client_root if isinstance(client_root, Path) else None
        return P4WorkspaceInfo(bool(is_p4), root, case_insensitive=(sys.platform == "win32"))
    try:
        return detect_p4_workspace(project_root)
    except Exception:
        return P4WorkspaceInfo(False)


def _verify_self_edits(project_root: Path, files_touched: list[str]) -> dict[str, Any]:
    """Best-effort Git/P4 verification of files a `native:self` writer claims to have touched."""
    info: dict[str, Any] = {
        "note": "Direct native:self edits landed in the main workspace; run review_target=\"workspace_diff\".",
    }
    try:
        is_git, toplevel, _ = detect_git_repo(project_root)
    except Exception:
        is_git, toplevel = False, None
    claimed = [str(f) for f in files_touched[:50] if str(f).strip()]
    if not is_git or toplevel is None:
        p4_info = _detect_p4_info_for_mcp(project_root)
        if not p4_info.is_p4:
            info["git"] = "not a git repository (unverified)"
            return info
        info["vcs"] = "p4"
        claimed_rels = [_claimed_rel_path(project_root, item) for item in claimed]
        case_insensitive = bool(p4_info.case_insensitive) or sys.platform == "win32"

        def fold(value: str) -> str:
            norm = str(value).replace("\\", "/")
            return norm.casefold() if case_insensitive else os.path.normcase(norm)

        try:
            project_resolved = Path(os.path.realpath(project_root))
        except OSError:
            project_resolved = Path(os.path.abspath(project_root))
        try:
            opened, opened_ok = list_p4_opened(project_root)
            inspected = (
                inspect_p4_concrete_paths(
                    project_root, claimed_rels, case_insensitive=case_insensitive, raise_on_error=True,
                )
                if claimed_rels else {}
            )
            depot_map = (
                build_p4_depot_map(opened, inspected, claimed_rels, case_insensitive=case_insensitive)
                if claimed_rels else {}
            )
            probe_states = {
                rel: probe_p4_local_path(project_root, project_resolved, rel) for rel in claimed_rels
            }
            diff_rels: list[str] = []
            seen_diff: set[str] = set()
            for rel in claimed_rels:
                if probe_states.get(rel) == "regular" and rel not in seen_diff:
                    seen_diff.add(rel)
                    diff_rels.append(rel)
            diffs = (
                diff_p4_files(
                    project_root,
                    diff_rels,
                    force_unopened=True,
                    raise_on_error=True,
                    depot_to_rel=depot_map,
                    case_insensitive=case_insensitive,
                )
                if diff_rels else {}
            )
        except Exception:
            info["p4_verified"] = []
            info["unverified"] = claimed[:20]
            return info
        opened_by_rel = {
            fold(entry.rel_path): entry for entry in opened if entry.rel_path
        }
        opened_rels = set(opened_by_rel)
        verified: list[str] = []
        for original, rel in zip(claimed, claimed_rels, strict=False):
            state = probe_states.get(rel, "blocked")
            key = fold(rel)
            rec = inspected.get(rel) or next(
                (value for name, value in inspected.items() if fold(name) == key),
                {},
            )
            opened_entry = opened_by_rel.get(key)
            diff_item = diffs.get(rel)
            if diff_item is None:
                diff_item = next(
                    (value for name, value in diffs.items() if fold(name) == key),
                    None,
                )
            blob, is_binary = diff_item if diff_item is not None else ("", False)
            ok = False
            if state == "missing":
                opened_delete = (
                    opened_ok
                    and opened_entry is not None
                    and (opened_entry.action or "").lower() in {"delete", "move/delete"}
                )
                rec_delete = str(rec.get("action") or "").lower() in {"delete", "move/delete"}
                has_depot = bool(rec.get("depotFile")) or bool(opened_entry and opened_entry.depot_file)
                has_have = bool(rec.get("haveRev")) or bool(opened_entry and opened_entry.have_rev)
                ok = opened_delete or rec_delete or (has_depot and has_have)
            elif state == "regular":
                ok = (
                    (opened_ok and key in opened_rels)
                    or bool(rec.get("action"))
                    or bool(blob.strip())
                    or is_binary
                )
            if ok:
                verified.append(original)
        info["p4_verified"] = verified[:20]
        info["unverified"] = [item for item in claimed if item not in verified][:20]
        return info
    try:
        res = _run_git(toplevel, ["status", "--porcelain=v1", "--untracked-files=all", "--", *claimed])
        changed_lines = (res.stdout or "").splitlines() if res.returncode == 0 else []
    except Exception:
        info["git"] = "git status failed (unverified)"
        return info
    changed = {line[3:].strip().strip('"').replace("\\", "/") for line in changed_lines if len(line) > 3}
    verified = [f for f in claimed if f.replace("\\", "/").removeprefix("./") in changed]
    info["git_verified"] = verified[:20]
    info["unverified"] = [f for f in claimed if f not in verified][:20]
    return info


_MCP_REPLAY_TIMEOUT_S = 45.0


def _native_replay_receipt(row: dict[str, Any]) -> str:
    receipt = row.get("report_receipt") or {
        "ok": True, "task_id": row["task_id"], "state": row["state"],
        "revision": row["revision"], "attempt": row["attempt"],
    }
    if receipt.get("report_write_error"):
        receipt = {**receipt, "report_ref_written": False}
    return cap_mcp_json({**receipt, "idempotent_replay": True})


@mcp.tool()
@_serialize_task_mutation
def oh_bros_report_submit(
    run_id: str,
    task_id: str,
    raw_report: str,
    files_touched: list[str] | None = None,
    duration_s: float = 0.0,
    succeeded: bool = True,
    expected_attempt: int | None = None,
    expected_revision: int | None = None,
    lease_token: str | None = None,
) -> str:
    """Submit results from a native Antigravity subagent (`native:research|browser|self`) into the
    unified SQLite ledger, telemetry scorecards, and MISSION.md view. Accepts PREPARED or RUNNING native tasks.
    """
    submit_start = time.monotonic()
    staged_report: Path | None = None
    guard_err = _check_recursion_guard()
    if guard_err:
        return _err(guard_err)

    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))
    try:
        duration = float(duration_s)
    except (TypeError, ValueError):
        return _err("Invalid duration_s")
    if not math.isfinite(duration) or duration < 0.0:
        return _err("Invalid duration_s")

    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)

    task_row = ledger.get_task(task_id)
    if task_row is None or task_row["run_id"] != run_id:
        return _err(f"Task '{task_id}' not found in run '{run_id}'.")
    if not lease_token and not str(task_row["agent_id"]).startswith("native:"):
        return _err(
            f"Task '{task_id}' is routed to CLI agent '{task_row['agent_id']}'; only native subagent tasks accept "
            "oh_bros_report_submit (CLI results are observed by `oh-bros exec`)."
        )
    touched = [str(f) for f in (files_touched or [])]
    request_sha256 = hashlib.sha256(json.dumps(
        [run_id, task_id, raw_report, touched, duration, succeeded], separators=(",", ":"),
    ).encode()).hexdigest()
    try:
        replay = ledger.check_native_dispatch(
            run_id, task_id, lease_token=lease_token, expected_attempt=expected_attempt,
            expected_revision=expected_revision, payload_sha256=request_sha256,
        )
    except ConflictError as exc:
        return _err(str(exc), task_id=task_id, state=task_row["state"], revision=task_row["revision"])
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except ValidationError as exc:
        return _err(f"Invalid stored brief: {exc}")
    if brief.access == AccessMode.READ_ONLY and touched:
        return _err("Read-only native tasks cannot report file edits", task_id=task_id)
    if replay is not None:
        return _native_replay_receipt(replay)
    run_row = ledger.get_run(run_id)
    if run_row is None:
        return _err(f"Run '{run_id}' not found.")

    if run_row.get("status") == "cancelled":
        return _err(f"Run '{run_id}' was cancelled")
    run_dir = paths.runs_dir / run_id
    attempt_num = (
        int(task_row["attempt"])
        if task_row["state"] == TaskState.RUNNING.value
        else int(task_row["attempt"]) + 1
    )
    report_file = run_dir / "tasks" / task_id / f"a{attempt_num}" / "report.md"

    self_edit: dict[str, Any] | None = None

    unmet = ledger.get_unmet_dependencies(task_id)
    if unmet:
        return _err(
            f"Task '{task_id}' has unmet dependencies: {unmet}",
            task_id=task_id,
            state=task_row["state"],
            revision=task_row["revision"],
        )

    arena_meta: dict[str, str] = {}
    arena_judge = brief.role == TaskRole.VERIFY_REVIEW and parse_competing_group_target(brief.review_target) is not None
    if arena_judge:
        _, arena_meta = resolve_bound_arena_pack(
            brief.upstream_refs, run_id=run_id, run_dir=run_dir, brief=brief, ledger=ledger, paths=paths,
        )
    pre_submit_seq: int | None = None
    try:
        read_binding = native_verify.verify_native_read_workspace(
            task_row, run_row, brief, ledger=ledger, paths=paths, arena_meta=arena_meta,
        )
        if arena_judge and (not is_arena_review(brief) or read_binding.get("view_kind") != "arena"):
            raise ValueError("Competing-group judges require a managed read-only arena view without files")
    except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
        return _err(f"stale_readonly_view: {exc}; re-prepare via continue", task_id=task_id, reprepare_required=True)
    integration_read = read_binding.get("view_kind", "integration") == "integration" and "integration_seq" in read_binding
    if integration_read:
        pre_submit_seq = read_binding["integration_seq"]
    fresh_base = ""
    # A direct `prepared -> succeeded` submit on a write task whose upstream write dependency has
    # already been integrated must refresh first: otherwise the diff/checks are computed against a
    # pre-integration tree. Dirty/error refreshes fail closed instead of committing stale evidence.
    if (
        str(task_row["state"]) == TaskState.PREPARED.value
        and brief.access == AccessMode.WRITE
        and _has_integrated_write_ancestor(ledger, task_row)
    ):
        refresh_error = _refresh_native_worktree_on_ack(
            task_row, run_row, ledger=ledger, paths=paths, require_refresh=True
        )
        if refresh_error is not None:
            current = ledger.get_task(task_id) or task_row
            return _err(
                f"Native workspace refresh failed: {refresh_error}",
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
            )
        task_row = ledger.get_task(task_id) or task_row
        run_row = ledger.get_run(run_id) or run_row
        if task_row["agent_id"] == "native:self":
            pre_submit_seq = _integration_watermark(ledger, run_id)[0]
            fresh_base = str(task_row.get("base_commit_used") or "").strip()
    elif str(task_row["state"]) == TaskState.RUNNING.value:
        stale_err = _check_running_native_upstream_stale(
            task_row, run_row, brief, ledger=ledger, paths=paths
        )
        if stale_err is not None:
            current = ledger.get_task(task_id) or task_row
            return _err(
                stale_err,
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
            )

    claimed = parse_claimed_report(raw_report)
    observed = ObservedReport(
        agent_id=str(task_row["agent_id"]),
        family=str(task_row["family"]),
        model=task_row.get("model"),
        effort=task_row.get("effort"),
        cwd=str(read_binding.get("worktree_path") or run_row["project_root"]),
        exit_code=0 if succeeded else 1,
        duration_s=round(duration, 2),
        failure_kind=FailureKind.NONE if succeeded else FailureKind.CRASH,
        diff_files=touched,
        report_artifact_ref=str(report_file),
    )
    state = TaskState.SUCCEEDED if succeeded else TaskState.FAILED
    if task_row["agent_id"] == "native:self" and brief.access == AccessMode.WRITE:
        if not fresh_base:
            fresh_base = str(task_row.get("base_commit_used") or "").strip()
        state, observed = verify_native_write_submission(
            task_row, run_row, brief, attempt=attempt_num, raw_report=raw_report, files_touched=touched,
            duration_s=duration, claimed_succeeded=succeeded, ledger=ledger, paths=paths,
        )
        if pre_submit_seq is None:
            pre_submit_seq = _integration_watermark(ledger, run_id)[0]
        fresh_task = ledger.get_task(task_id) or task_row
        fresh_run = ledger.get_run(run_id) or run_row
        if not fresh_base:
            fresh_base = str(fresh_task.get("base_commit_used") or "").strip()
        post_stale_err = _check_running_native_upstream_stale(
            fresh_task, fresh_run, brief, ledger=ledger, paths=paths
        )
        if post_stale_err is not None:
            return _err(
                post_stale_err,
                task_id=task_id,
                state=fresh_task["state"],
                revision=fresh_task["revision"],
            )
        if state == TaskState.SUCCEEDED and observed.cwd == run_row["project_root"] and touched:
            self_edit = _verify_self_edits(Path(run_row["project_root"]), observed.diff_files)
    else:
        observed.context = native_verify.native_submission_context(
            task_row, brief, paths=paths, attempt_dir=report_file.parent, raw_report=raw_report,
        )

    if brief.role == TaskRole.VERIFY_REVIEW:
        group_name = parse_competing_group_target(brief.review_target)
        if group_name is not None:
            observed.review_target = brief.review_target
            observed.spec_digest = arena_meta.get("spec_digest", "")
            observed.diff_sha256 = arena_meta.get("diff_sha256", "")
            observed.contract_sha256 = arena_meta.get("contract_sha256", "")
            observed.review_policy_digest = arena_meta.get("review_policy_digest", "")
            runner._stamp_arena_review(brief, raw_report, arena_meta, observed)
            observed.liveness_diagnostics["review_replay_status"] = (
                "static_arena" if arena_meta else "arena_binding_lost"
            )
        else:
            review_meta: dict[str, str] = {}
            pack_ref: Path | None = None
            if brief.review_target:
                reviews_dir = (run_dir / "reviews").resolve()
                for ref in brief.upstream_refs:
                    try:
                        candidate = Path(ref)
                        if candidate.name.startswith("blind-") and candidate.parent.resolve() == reviews_dir:
                            pack_ref = candidate
                            break
                    except (OSError, ValueError):
                        continue
                if pack_ref is not None and pack_ref.is_file():
                    try:
                        review_meta = parse_blind_review_pack_metadata(pack_ref)
                    except OSError:
                        review_meta = {}
                if review_meta and review_meta.get("review_target") == brief.review_target:
                    observed.review_target = review_meta["review_target"]
                    observed.integration_state_id = review_meta.get("integration_state_id") or None
                    observed.spec_digest = review_meta.get("spec_digest", "")
                    observed.diff_sha256 = review_meta.get("diff_sha256", "")
                    observed.contract_sha256 = str(review_meta.get("contract_sha256") or "")
                    observed.review_policy_digest = str(review_meta.get("review_policy_digest") or "")
                else:
                    # Fail closed: never rebuild a pack against a newer tree at submit time, and never
                    # let mismatched pack metadata leak into evidence/replay binding decisions.
                    review_meta = {}
                    observed.review_target = brief.review_target
                    observed.integration_state_id = None
                    observed.spec_digest = ""
                    observed.diff_sha256 = ""
                    observed.contract_sha256 = ""
                    observed.review_policy_digest = ""
            diff_truncated = pack_diff_truncated(review_meta)
            target_diff_files = parse_pack_file_list(review_meta, "target_diff_files")
            p0_p1_omitted = parse_pack_file_list(review_meta, "p0_p1_omitted_files")
            reviewed_row = (
                ledger.get_task(brief.review_target)
                if brief.review_target and brief.review_target not in ("integration", "workspace_diff")
                else None
            )
            expected_roots = resolve_expected_read_roots(
                review_target=str(brief.review_target or ""),
                run_row=run_row,
                project_root=run_row["project_root"],
                target_row=reviewed_row,
            )
            host_reads = load_host_read_files(report_file.parent, runs_root=paths.runs_dir)
            ac_body = None
            received = False
            if pack_ref is not None and review_meta.get("spec_truncated") == "true":
                ac_body = verified_ac_body(pack_ref, review_meta, run_id=run_id)
                received = ac_body is not None and ac_read_confirmed(ac_sidecar_path(pack_ref), host_reads, ac_body)
                if received:
                    observed.ac_delivery_digest = review_meta["ac_delivery_digest"]
            review_ev = evaluate_review_evidence(
                raw_report,
                spec_truncated=(review_meta.get("spec_truncated") == "true"
                                or bool(brief.review_target and review_meta.get("spec_truncated") not in ("true", "false")
                                        and legacy_ac_missing(review_meta, ledger.list_tasks(run_id), brief.review_target))),
                ac_delivery_verified=received,
                ac_catalog=json.loads(review_meta["ac_catalog"]) if received else [],
                diff_truncated=diff_truncated,
                tool_use_count=int(observed.tool_use_count or 0),
                target_diff_files=target_diff_files,
                omitted_files=p0_p1_omitted,
                read_files=host_reads if (p0_p1_omitted is not None or host_reads) else None,
                expected_root=expected_roots,
            )
            observed.review_verdict = review_ev.effective_verdict
            observed.review_coverage_ok = review_ev.coverage_ok
            observed.uncovered_diff_files = list(review_ev.uncovered_diff_files)
            observed.review_read_files = host_reads
            if brief.review_target:
                decl_ids = [
                    ac.id.strip()
                    for ac in review_declarative_criteria(
                        brief, pack_has_ac_catalog=pack_ac_catalog_flag(review_meta),
                    )
                ]
                # Keep uncommitted text separate from the winning submission until the CAS succeeds.
                staged_report = report_file.with_name(f"review-{request_sha256}.md")
                try:
                    write_text_atomic(staged_report, raw_report)
                except OSError as exc:
                    return _err(f"Could not stage review: {exc}", task_id=task_id)
                deadline = submit_start + min(_MCP_REPLAY_TIMEOUT_S, brief.timeout_s - duration)
                cancel, stop = threading.Event(), threading.Event()

                def watch_dispatch() -> None:
                    while not stop.wait(0.25):
                        try:
                            consumed = ledger.check_native_dispatch(
                                run_id, task_id, lease_token=lease_token, expected_attempt=expected_attempt,
                                expected_revision=expected_revision, payload_sha256=request_sha256,
                            )
                            if consumed is None and (ledger.get_run(run_id) or {}).get("status") != "cancelled":
                                continue
                        except (ConflictError, KeyError, sqlite3.Error):
                            pass
                        cancel.set()
                        return

                replay_start = time.monotonic()
                watcher = threading.Thread(target=watch_dispatch, daemon=True)
                watcher.start()
                try:
                    receipts = runner._bounded_review_replay(
                        replay_cited_frozen_checks, deadline=deadline, cancel=cancel,
                        observation_loader=integrator.collect_integration_observations,
                        diagnostics=observed.liveness_diagnostics, report=staged_report,
                        task_id=task_id, attempt=attempt_num,
                        review_observation_reuse=runner.load_perf_rollout_config(paths).review_observation_reuse,
                        run_id=run_id, review_target=brief.review_target, review_text=raw_report,
                        findings=claimed.findings, review_verdict=observed.review_verdict, review_meta=review_meta,
                        ledger=ledger, paths=paths, project_root=Path(str(run_row["project_root"])),
                        review_paths=brief.review_paths or None, review_declarative_ids=decl_ids,
                    )
                finally:
                    stop.set()
                    watcher.join(timeout=0.25)
                replay_s = round(time.monotonic() - replay_start, 4)
                observed.duration_s = round(duration + replay_s, 4)
                observed.phase_timings.update(agent_exec_s=duration, replay_s=replay_s, total_s=observed.duration_s)
                if "verification_pending" in observed.liveness_diagnostics or observed.liveness_diagnostics.get("review_replay_status") == "unlocated":
                    if state == TaskState.SUCCEEDED:
                        state = TaskState.NEEDS_DECISION
                    if observed.review_verdict == "pass":
                        observed.review_verdict = "unverified"
                observed.replay_receipts = receipts
                if brief.review_target == "workspace_diff" and observed.review_verdict == "pass":
                    if any(receipt.verdict == "contradicted" for receipt in receipts):
                        observed.review_verdict = "fail"
                    elif any(receipt.verdict == "inconclusive" for receipt in receipts):
                        observed.review_verdict = "unverified"
        agent_rec = ledger.get_agent_record(observed.agent_id)
        sources = [task_row.get("family"), observed.family, *observed.author_families]
        if agent_rec is not None:
            sources.append(agent_rec.family)
        families = {normalize_family(source) for source in sources}
        if "" in families and (brief.review_target or brief.exclude_families):
            families.add("unknown")
        observed.author_families = sorted(families - {""})
        runner._stamp_review_independence(
            ledger, task_row, brief, observed, paths, agent_family=agent_rec.family if agent_rec else None,
        )

    if state == TaskState.SUCCEEDED and claimed.status == "needs_decision":
        # Native ambiguity must block an accidental `accept` exactly like a CLI worker's needs_decision.
        state = TaskState.NEEDS_DECISION
    summary = " ".join((claimed.summary or "").split())[:runner._DIGEST_SUMMARY_CHARS]
    cs_part = f" cs={claimed.status}" if claimed.status not in ("done", "unknown", "") else ""
    files_count = len(observed.diff_files) + len(observed.untracked_files)
    tamper_summary = ""
    if observed.test_tampering_detected:
        filenames = ", ".join(observed.tampered_files[:3])
        tamper_summary = f" TEST_TAMPERING! ({len(observed.tampered_files)}) {_truncate_utf8(filenames, 220)}"
    raw_digest = (
        f"[oh-bros] {runner._arena_digest_prefix(observed)}task={task_id} attempt={attempt_num} agent={observed.agent_id} "
        f"state={state.value} dur={observed.duration_s:.1f}s files={files_count}{cs_part}{tamper_summary} | {summary}"
    )
    digest = _truncate_utf8(raw_digest, runner._DIGEST_MAX_BYTES)

    if not observed.phase_timings:
        observed.phase_timings = {
            "agent_exec_s": round(float(observed.duration_s or 0.0), 4),
            "total_s": round(float(observed.duration_s or 0.0), 4),
        }

    result = TaskExecutionResult(
        run_id=run_id,
        task_id=task_id,
        attempt=attempt_num,
        state=state,
        claimed=claimed,
        observed=observed,
        digest=digest,
    )
    response: dict[str, Any] = {
        "ok": True,
        "task_id": task_id,
        "state": state.value,
        "revision": int(task_row["revision"]) + 1,
        "attempt": attempt_num,
        "findings_count": len(claimed.findings),
        "report_ref": str(report_file),
        "digest": digest,
    }
    if tamper_summary:
        response.update(test_tampering_detected=True,
                        tampered_files=[_truncate_utf8(path, 120) for path in observed.tampered_files[:3]])
    if self_edit is not None:
        response["self_edit"] = self_edit

    failed_checks_payload: list[dict[str, Any]] = []
    seen_failed: set[str] = set()
    for chk in observed.checks:
        if chk.passed or chk.id in seen_failed:
            continue
        seen_failed.add(chk.id)
        failed_checks_payload.append({"id": chk.id, "rc": chk.exit_code,
                                      "excerpt": _truncate_utf8(" ".join((chk.excerpt or "").split()), 240)})
        if len(failed_checks_payload) >= 5:
            break
    if failed_checks_payload:
        response["failed_checks"] = failed_checks_payload
        for cap in (180, 120, 80, 48):
            if _json_bytes(response) <= MCP_MAX_BYTES:
                break
            for item in failed_checks_payload:
                item["excerpt"] = _truncate_utf8(str(item["excerpt"]), cap)

    # Candidate readers can race the post-CAS publication of the compatibility report.md.
    # Only a request-specific file may become visible before the winning CAS.
    if brief.competing_group and brief.access == AccessMode.READ_ONLY:
        immutable = report_file.with_name(f"report-{request_sha256[:16]}.md")
        try:
            if immutable.exists():
                data = raw_report.encode("utf-8", errors="replace")
                if _arena_file(run_dir, immutable, len(data)) != data:
                    return _err("candidate_report_conflict", task_id=task_id)
            else:
                write_text_atomic(immutable, raw_report)
        except (OSError, ValueError) as exc:
            return _err(f"Could not stage candidate report: {exc}", task_id=task_id)
        result.observed.report_artifact_ref = str(immutable)

    submit_kwargs = _supported_kwargs(
        ledger.submit_native_result,
        phase_timings=observed.phase_timings,
    )
    if task_row["agent_id"] == "native:self" and brief.access == AccessMode.WRITE:
        submit_kwargs.update(
            _supported_kwargs(
                ledger.submit_native_result,
                expected_upstream_commit=fresh_base or None,
                expected_integration_seq=pre_submit_seq,
            )
        )
    if integration_read:
        submit_kwargs["expected_integration_seq"] = pre_submit_seq
    phase_timings_persisted = "phase_timings" in submit_kwargs
    try:
        updated = ledger.submit_native_result(
            result, lease_token=lease_token, expected_attempt=expected_attempt, expected_revision=expected_revision,
            _request_sha256=request_sha256, _report_receipt=response, **submit_kwargs,
        )
        if updated.get("idempotent_replay"):
            return _native_replay_receipt(updated)
    except ConflictError as exc:
        current = ledger.get_task(task_id) or task_row
        return _err(
            str(exc),
            task_id=task_id,
            state=current["state"],
            revision=current["revision"],
        )
    except (KeyError, ValueError) as exc:
        return _err(str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc))

    # Only committed submissions close execution. Replay and failed CAS paths exit above.
    state = TaskState(updated["state"])
    response = updated.get("report_receipt") or {**response, "state": state.value}
    now = time.monotonic()
    outcome = "ok" if state == TaskState.SUCCEEDED else "error"
    try:
        if task_row["state"] == TaskState.PREPARED.value:
            ledger.record_span(run_id, "native_exec", max(0.0, now - duration), end_s=now,
                               task_id=task_id, attempt=attempt_num, outcome=outcome)
        else:
            for span in ledger.list_spans(run_id):
                if (span["phase"] == "native_exec" and span["task_id"] == task_id
                        and span["attempt"] == attempt_num and span["end_s"] is None):
                    runner._span_finish(ledger, span["span_id"], now, outcome=outcome)
    except Exception:
        pass  # Telemetry must not invalidate an already committed report.

    if not phase_timings_persisted:
        record_phases = getattr(ledger, "record_attempt_phases", None)
        if callable(record_phases):
            try:
                record_phases(
                    run_id=run_id,
                    task_id=task_id,
                    attempt=attempt_num,
                    timings=observed.phase_timings,
                    **_supported_kwargs(record_phases, agent_id=observed.agent_id),
                )
            except (KeyError, TypeError, ValueError, sqlite3.Error):
                pass

    if read_binding:
        try:
            native_verify.cleanup_native_read_workspace(task_row, run_row, paths)
        except OSError as exc:
            ledger.enqueue_cleanup(read_binding["worktree_path"], "dir_snapshot", str(exc))
    report_error: str | None = None
    try:
        if staged_report is not None:
            staged_report.replace(report_file)
        else:
            write_text_atomic(report_file, raw_report)
    except OSError as exc:
        report_error = str(exc)[:200]
    try:
        submit_tasks = ledger.list_tasks(run_id)
        submit_policy, _, _ = load_routing_policy_safe(paths)
        submit_root = _resolve_run_project_root(run_row)
        submit_risk_meta = build_run_task_risk_meta(
            submit_tasks,
            ledger=ledger,
            project_root=submit_root,
            min_lane=submit_policy.min_lane,
            run_dir=run_dir,
        )
        mission_breakers = _mission_breaker_kwargs(ledger, paths)
        update_mission_file(
            run_dir,
            run=ledger.get_run(run_id) or run_row,
            tasks=submit_tasks,
            breakers=mission_breakers["breakers"],
            disabled_agents=mission_breakers["disabled_agents"],
            task_risk_meta=submit_risk_meta,
            write_recovery=True,
        )
    except OSError as exc:
        response["mission_write_error"] = str(exc)[:200]

    if report_error:
        response["report_write_error"] = report_error
        response["report_ref_written"] = False
        if lease_token:
            ledger.record_native_report_write_error(task_id, lease_token, report_error)
    return cap_mcp_json(response)


_REFRESH_SUCCESS_STATUSES = frozenset(
    {"refreshed", "already_synced", "synced", "noop", "no_op", "not_applicable", "ok"}
)
_REFRESH_FAILURE_STATUSES = frozenset(
    {"dirty_conflict", "error", "failed", "conflict", "stale", "dirty"}
)


def _has_integrated_write_ancestor(ledger: Ledger, task_row: dict[str, Any]) -> bool:
    """True when any transitive dependency is an accepted+integrated WRITE ancestor.

    Used to decide whether a `prepared -> running`/submit transition must refresh the workspace
    first. Corrupt dependency metadata fails CLOSED (treated as requiring a refresh).
    """
    raw = task_row.get("depends_on_json")
    try:
        direct = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else None
    except (TypeError, ValueError):
        return True
    if not isinstance(direct, list) or not all(isinstance(dep, str) for dep in direct):
        return True
    if not direct:
        return False
    try:
        with ledger._tx() as conn:
            ancestors = ledger._transitive_dependency_ancestors(
                conn, str(task_row.get("run_id") or ""), direct
            )
            for ancestor_id in ancestors:
                row = conn.execute(
                    "SELECT access, brief_json, integrated FROM tasks WHERE task_id = ?",
                    (ancestor_id,),
                ).fetchone()
                if row is None:
                    continue
                access = str(row["access"] or "").strip().lower()
                is_write = access == AccessMode.WRITE.value
                if access not in (AccessMode.WRITE.value, AccessMode.READ_ONLY.value):
                    dep_brief = _task_brief_or_none(row["brief_json"])
                    is_write = dep_brief is not None and dep_brief.access == AccessMode.WRITE
                if is_write and bool(row["integrated"]):
                    return True
    except (sqlite3.Error, OSError, RuntimeError, TypeError, ValueError):
        return True
    return False


def _task_brief_or_none(raw: object) -> TaskBrief | None:
    if not isinstance(raw, (str, bytes, bytearray)):
        return None
    try:
        return TaskBrief.model_validate_json(raw)
    except (ValidationError, TypeError, ValueError):
        return None


def _non_git_worktree_has_edits(
    task_row: dict[str, Any], run_row: dict[str, Any] | None, *, paths: OhBrosPaths
) -> bool:
    """Best-effort dirty check for a non-Git native worktree against its baseline snapshot.

    The legacy `refresh_non_git_native_worktree_from_integration` helper returns a bare bool, so
    `False` is ambiguous ("already synced" vs "refused dirty edits"). When the helper reports
    `False` we only allow the transition if the worktree is provably clean; an unreadable/missing
    baseline fails closed (dirty). Copied env files and env/VCS directories are ignored.
    """
    run_id = str(task_row.get("run_id") or "")
    task_id = str(task_row.get("task_id") or "")
    work_raw = str(task_row.get("worktree_path") or "").strip()
    if not work_raw or not run_id or not task_id:
        return False
    work = Path(work_raw)
    if not work.is_dir():
        return False
    task_dir = paths.runs_dir / run_id / "tasks" / task_id
    snapshot = task_dir / "baselines" / work.name
    if not snapshot.is_dir():
        snapshot = work.parent / f"{work.name}.baseline"
    if not snapshot.is_dir():
        snapshot = task_dir / "snapshots" / work.name
    if not snapshot.is_dir():
        snapshot = paths.runs_dir / run_id / "baseline_snapshot"
    if not snapshot.is_dir():
        return True
    hashes_fn = getattr(native_verify, "snapshot_directory_hashes", None)
    if not callable(hashes_fn):
        return True
    try:
        work_hashes = hashes_fn(work)
        baseline_hashes = hashes_fn(snapshot)
    except (OSError, RuntimeError, ValueError):
        return True
    copied: set[str] = set()
    meta = task_dir / "native_workspace.json"
    if meta.is_file():
        try:
            hints = json.loads(meta.read_text("utf-8"))
            if isinstance(hints, dict) and isinstance(hints.get("copied_env_files"), list):
                copied = {
                    str(path).replace("\\", "/").lstrip("/")
                    for path in hints["copied_env_files"]
                    if isinstance(path, str)
                }
        except (OSError, TypeError, ValueError):
            copied = set()
    for rel in set(work_hashes).union(baseline_hashes):
        if rel in copied:
            continue
        if work_hashes.get(rel) != baseline_hashes.get(rel):
            return True
    return False


def _check_running_native_upstream_stale(
    task_row: dict[str, Any],
    run_row: dict[str, Any],
    brief: TaskBrief,
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> str | None:
    """Fail-closed read-only staleness check for an in-flight `native:self` write task.

    Rejects verification/submission when an upstream write ancestor re-integrated a newer Git
    commit or non-Git integration snapshot after this task's worktree was prepared/refreshed.
    """
    if brief.access != AccessMode.WRITE or str(task_row.get("agent_id") or "") != "native:self":
        return None
    if not _has_integrated_write_ancestor(ledger, task_row):
        return None

    run_id = str(task_row.get("run_id") or "")
    task_id = str(task_row.get("task_id") or "")
    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / task_id
    project = Path(str(run_row["project_root"]))
    work_str = str(task_row.get("worktree_path") or "").strip()
    work = Path(work_str) if work_str else None
    meta = task_dir / "native_workspace.json"

    hints: dict[str, Any] = {}
    if is_reparse_or_symlink(meta):
        return (
            f"stale_upstream_integration: refusing symlink/reparse native workspace metadata "
            f"'{meta}' for task '{task_id}'."
        )
    if meta.is_file():
        try:
            raw_hints = json.loads(meta.read_text("utf-8"))
        except (OSError, ValueError) as exc:
            return (
                f"stale_upstream_integration: unable to read native workspace metadata for "
                f"task '{task_id}': {exc}"
            )
        if not isinstance(raw_hints, dict):
            return (
                f"stale_upstream_integration: invalid native workspace metadata for task '{task_id}'."
            )
        hints = raw_hints

    is_git_task = bool(
        run_row.get("base_commit")
        or task_row.get("base_commit_used")
        or hints.get("mode") == "git_worktree"
    )
    if is_git_task:
        try:
            is_git, toplevel, _ = detect_git_repo(project)
        except (OSError, RuntimeError, SubprocessError, ValueError) as exc:
            return (
                f"stale_upstream_integration: unable to inspect Git repository '{project}' for "
                f"task '{task_id}': {exc}"
            )
        if not is_git or toplevel is None:
            return (
                f"stale_upstream_integration: project '{project}' is not a Git repository; "
                f"unable to verify upstream integration tip for task '{task_id}'."
            )

        target_tip = ""
        raw_branch = str(run_row.get("integration_branch") or "").strip()
        if raw_branch:
            try:
                res = _run_git(
                    toplevel,
                    ["rev-parse", "--verify", "--quiet", f"refs/heads/{raw_branch}^{{commit}}"],
                )
            except (OSError, RuntimeError, SubprocessError, ValueError) as exc:
                return (
                    f"stale_upstream_integration: unable to resolve integration branch "
                    f"'{raw_branch}' for task '{task_id}': {exc}"
                )
            target_tip = res.stdout.strip() if res.returncode == 0 else ""
            if not target_tip:
                return (
                    f"stale_upstream_integration: unable to resolve integration branch "
                    f"'{raw_branch}' for task '{task_id}'."
                )
        elif brief.depends_on:
            dep_ids = native_verify._expand_dependency_ancestors(ledger, run_id, brief.depends_on)
            upstream = ledger.get_latest_integrated_commit(run_id, dep_ids)
            if upstream:
                try:
                    res = _run_git(
                        toplevel,
                        ["rev-parse", "--verify", "--quiet", f"{upstream}^{{commit}}"],
                    )
                except (OSError, RuntimeError, SubprocessError, ValueError) as exc:
                    return (
                        f"stale_upstream_integration: unable to resolve upstream integrated commit "
                        f"'{upstream}' for task '{task_id}': {exc}"
                    )
                target_tip = res.stdout.strip() if res.returncode == 0 else ""
                if not target_tip:
                    return (
                        f"stale_upstream_integration: unable to resolve upstream integrated commit "
                        f"'{upstream}' for task '{task_id}'."
                    )

        if not target_tip:
            return None

        current_base = str(task_row.get("base_commit_used") or hints.get("base_commit") or "").strip()
        if current_base != target_tip:
            return (
                f"stale_upstream_integration: upstream Git integration advanced from "
                f"'{current_base[:12] or 'none'}' to '{target_tip[:12]}' while task '{task_id}' was running; "
                "rework or re-run against the latest integration before submitting."
            )
        hint_base = str(hints.get("base_commit") or "").strip()
        if hint_base and hint_base != target_tip:
            return (
                f"stale_upstream_integration: native workspace base '{hint_base[:12]}' "
                f"does not match upstream Git integration '{target_tip[:12]}' for task '{task_id}'; "
                "rework or re-run against the latest integration before submitting."
            )
        if work is not None and (work.exists() or is_reparse_or_symlink(work)):
            if is_reparse_or_symlink(work) or not work.is_dir():
                return (
                    f"stale_upstream_integration: invalid native Git worktree '{work}' for task '{task_id}'."
                )
            try:
                native_verify._checked_worktree(work, project)
                head_res = _run_git(work, ["rev-parse", "--verify", "--quiet", "HEAD^{commit}"])
            except (OSError, RuntimeError, SubprocessError, ValueError) as exc:
                return (
                    f"stale_upstream_integration: unable to inspect HEAD of native Git worktree "
                    f"'{work}' for task '{task_id}': {exc}"
                )
            work_head = head_res.stdout.strip() if head_res.returncode == 0 else ""
            if not work_head or work_head != target_tip:
                return (
                    f"stale_upstream_integration: native Git worktree HEAD '{work_head[:12] or 'none'}' "
                    f"does not match latest Git integration '{target_tip[:12]}' for task '{task_id}'; "
                    "rework or re-run against the latest integration before submitting."
                )
        return None

    try:
        int_snap = native_verify._resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return (
            f"stale_upstream_integration: unable to resolve non-Git integration snapshot "
            f"for task '{task_id}': {exc}"
        )
    if int_snap is None:
        return None

    try:
        contract = load_project_contract(project)
        snapshot_excludes = native_verify._integration_snapshot_excludes(contract)
        preflight_snapshot_budget(
            int_snap,
            int_snap.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            min_free_bytes=0,
            copies=1,
        )
    except (WorkspaceSnapshotError, OSError, ValueError) as exc:
        return (
            f"stale_upstream_integration: unable to inspect non-Git integration snapshot "
            f"for task '{task_id}': {exc}"
        )

    if "integration_snapshot_digest" in hints:
        try:
            current_int_digest = native_verify._non_git_snapshot_digest(
                int_snap,
                snapshot_excludes,
                max_files=contract.max_snapshot_files,
                max_bytes=contract.max_snapshot_bytes,
            )
        except (OSError, RuntimeError, ValueError, WorkspaceSnapshotError) as exc:
            return f"stale_upstream_integration: unable to verify non-Git integration snapshot: {exc}"
        recorded_digest = hints.get("integration_snapshot_digest")
        if not isinstance(recorded_digest, str) or recorded_digest != current_int_digest:
            return (
                f"stale_upstream_integration: upstream non-Git integration snapshot changed "
                f"while task '{task_id}' was running; rework or re-run against the latest integration "
                "before submitting."
            )
        if work is not None:
            target_baseline = task_dir / "baselines" / work.name
            if is_reparse_or_symlink(target_baseline) or not target_baseline.is_dir():
                return (
                    f"stale_upstream_integration: missing or invalid non-Git task baseline "
                    f"'{target_baseline}' for task '{task_id}'."
                )
        return None

    current_baseline = (
        native_verify._resolve_non_git_task_baseline(task_dir, run_dir, work)
        if work is not None
        else run_dir / "baseline_snapshot"
    )
    if is_reparse_or_symlink(current_baseline) or not current_baseline.is_dir():
        return (
            f"stale_upstream_integration: missing or invalid non-Git baseline "
            f"'{current_baseline}' for task '{task_id}'."
        )
    try:
        preflight_snapshot_budget(
            current_baseline,
            current_baseline.parent,
            extra_excludes=snapshot_excludes,
            max_bytes=contract.max_snapshot_bytes,
            max_files=contract.max_snapshot_files,
            min_free_bytes=0,
            copies=1,
        )
        cur_filtered = runner._bounded_filtered_snapshot_hashes(
            current_baseline,
            exclude_patterns=snapshot_excludes,
            max_files=contract.max_snapshot_files,
            max_bytes=contract.max_snapshot_bytes,
        )
        int_filtered = runner._bounded_filtered_snapshot_hashes(
            int_snap,
            exclude_patterns=snapshot_excludes,
            max_files=contract.max_snapshot_files,
            max_bytes=contract.max_snapshot_bytes,
        )
    except (OSError, RuntimeError, ValueError, WorkspaceSnapshotError) as exc:
        return f"stale_upstream_integration: unable to verify non-Git integration snapshot: {exc}"
    if cur_filtered != int_filtered:
        return (
            f"stale_upstream_integration: upstream non-Git integration snapshot changed "
            f"while task '{task_id}' was running; rework or re-run against the latest integration "
            "before submitting."
        )
    return None


def _refresh_native_worktree_on_ack(
    task_row: dict[str, Any],
    run_row: dict[str, Any] | None,
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
    require_refresh: bool = False,
) -> str | None:
    """Refresh a native write worktree from the run's latest integration before it starts/submits.

    Prefers the generic `refresh_native_worktree_from_integration` helper (Git + non-Git) and falls
    back to the legacy non-Git helper. Returns an error message (or None when the transition may
    proceed). `dirty_conflict`/`error` statuses (and ambiguous legacy `False` with dirty edits)
    FAIL CLOSED so a stale workspace is never silently submitted.
    """
    brief = _task_brief_or_none(task_row.get("brief_json"))
    if brief is None:
        return "task brief is unreadable; refusing to refresh" if require_refresh else None
    if brief.access != AccessMode.WRITE or not str(task_row.get("agent_id") or "").startswith("native:"):
        return None
    worktree_path = str(task_row.get("worktree_path") or "").strip()
    if not worktree_path:
        return "native task has no worktree to refresh" if require_refresh else None
    project_root: Path | None = None
    if run_row is not None and run_row.get("project_root"):
        project_root = Path(str(run_row["project_root"])).expanduser()
    is_git = False
    if project_root is not None:
        try:
            is_git, _, _ = detect_git_repo(project_root)
        except (OSError, RuntimeError, ValueError):
            is_git = False
    generic = getattr(native_verify, "refresh_native_worktree_from_integration", None)
    legacy = getattr(native_verify, "refresh_non_git_native_worktree_from_integration", None)
    if callable(generic):
        helper, helper_name, is_legacy = generic, "refresh_native_worktree_from_integration", False
    elif callable(legacy) and not is_git:
        helper, helper_name, is_legacy = legacy, "refresh_non_git_native_worktree_from_integration", True
    else:
        if require_refresh:
            return (
                "native workspace refresh helper is unavailable; refusing to start/submit on a "
                "workspace that may miss upstream integrated changes"
            )
        return None
    kwargs = _supported_kwargs(
        helper,
        task_row=task_row,
        run_row=run_row,
        brief=brief,
        ledger=ledger,
        paths=paths,
        run_id=str(task_row.get("run_id") or ""),
        task_id=str(task_row.get("task_id") or ""),
        project_root=project_root,
        worktree_path=worktree_path,
        attempt=int(task_row.get("attempt") or 0),
    )
    try:
        result = helper(**kwargs)
    except (OSError, RuntimeError, SubprocessError, TypeError, ValueError, sqlite3.Error) as exc:
        return f"{helper_name} failed: {exc}"
    if result is True:
        return None
    if isinstance(result, tuple) and len(result) == 2 and isinstance(result[0], str):
        status = result[0].strip().lower()
        detail = str(result[1] or "").strip()
        if status in _REFRESH_SUCCESS_STATUSES:
            return None
        if status in _REFRESH_FAILURE_STATUSES:
            return f"{status}: {detail or 'native workspace refresh failed'}"
        return f"unexpected refresh status {result[0]!r}"
    if isinstance(result, str):
        status = result.strip().lower()
        if status in _REFRESH_SUCCESS_STATUSES:
            return None
        if status in _REFRESH_FAILURE_STATUSES:
            return f"{status}: native workspace refresh failed"
        return f"unexpected refresh status {result!r}"
    if result is False:
        if is_git:
            return "dirty_conflict: Git native worktree was not refreshed"
        if _non_git_worktree_has_edits(task_row, run_row, paths=paths):
            return "dirty_conflict: native worktree has uncommitted edits"
        return None
    if result is None:
        # Legacy/mock helper without a status: only block when the worktree is provably dirty.
        if is_legacy and _non_git_worktree_has_edits(task_row, run_row, paths=paths):
            return "dirty_conflict: native worktree has uncommitted edits"
        return None
    return f"unexpected refresh result {result!r}"


def _integration_watermark(ledger: Ledger, run_id: str) -> tuple[int, str, str, str, int, int]:
    """Snapshot the run's integration watermark to detect concurrent merges during native ack."""
    with ledger._tx() as conn:
        run_row = conn.execute(
            "SELECT integration_worktree, integration_branch FROM runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        log_row = conn.execute(
            """
            SELECT seq, commit_sha
            FROM integration_log
            WHERE run_id = ? AND status = 'merged'
            ORDER BY seq DESC
            LIMIT 1
            """,
            (run_id,),
        ).fetchone()
        task_row = conn.execute(
            """
            SELECT COUNT(*) AS cnt, COALESCE(SUM(integrated_attempt), 0) AS att_sum
            FROM tasks
            WHERE run_id = ? AND integrated = 1
            """,
            (run_id,),
        ).fetchone()
    max_seq = int(log_row["seq"]) if log_row is not None else 0
    latest_sha = str(log_row["commit_sha"] or "") if log_row is not None else ""
    int_wt = str(run_row["integration_worktree"] or "") if run_row is not None else ""
    int_branch = str(run_row["integration_branch"] or "") if run_row is not None else ""
    int_cnt = int(task_row["cnt"]) if task_row is not None else 0
    int_att_sum = int(task_row["att_sum"]) if task_row is not None else 0
    return (max_seq, latest_sha, int_wt, int_branch, int_cnt, int_att_sum)


@mcp.tool()
@_serialize_task_mutation
def oh_bros_native_ack(
    run_id: str, task_id: str, note: str = "", expected_attempt: int | None = None,
    expected_revision: int | None = None, lease_token: str | None = None,
) -> str:
    """Acknowledge a prepared native subagent task (`PREPARED -> RUNNING`) and acquire/refresh its live lease."""
    if guard_err := _check_recursion_guard():
        return _err(guard_err)
    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    task_row = ledger.get_task(task_id)
    if task_row is None or task_row["run_id"] != run_id:
        return _err(f"Task '{task_id}' not found in run '{run_id}'.")
    run_row = ledger.get_run(run_id)
    if not str(task_row["agent_id"]).startswith("native:") or (
        run_row is not None and run_row.get("status") == "cancelled"
    ):
        return _err("ack requires a native task in an active run")
    run_dir = paths.runs_dir / run_id
    if has_unresolved_unknown_dispatch(run_dir, task_id=task_id):
        return cap_native_credential_json(
            {
                "ok": False,
                "error_code": "unresolved_unknown_dispatch",
                "error": f"Task '{task_id}' has an unresolved unknown dispatch event; manual decision required.",
                "run_id": run_id,
                "task_id": task_id,
                "state": task_row["state"],
                "revision": task_row["revision"],
            }
        )
    try:
        ledger.check_native_dispatch(run_id, task_id, lease_token=lease_token, expected_attempt=expected_attempt,
                                     expected_revision=expected_revision)
    except ConflictError as exc:
        return _err(str(exc), task_id=task_id, state=task_row["state"], revision=task_row["revision"])
    contract = load_project_contract(Path(run_row["project_root"])) if run_row is not None else ProjectContract()
    was_prepared = str(task_row["state"]) == TaskState.PREPARED.value
    brief = _task_brief_or_none(task_row.get("brief_json"))
    if was_prepared and run_row is not None:
        try:
            task_row = native_verify.finalize_pending_native_recovery(
                task_row, run_row, brief, ledger=ledger, paths=paths
            )
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
            return _err(f"native_recovery_failed: {exc}; re-prepare via continue", task_id=task_id, reprepare_required=True)
    read_binding = {}
    if brief is not None and run_row is not None:
        try:
            read_binding = native_verify.verify_native_read_workspace(task_row, run_row, brief, ledger=ledger, paths=paths)
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
            return _err(f"stale_readonly_view: {exc}; re-prepare via continue", task_id=task_id, reprepare_required=True)
    needs_write_refresh = was_prepared and (brief is None or brief.access == AccessMode.WRITE)
    pre_wm: tuple[int, str, str, str, int, int] | None = None
    # Gate unmet dependencies and refresh BEFORE committing `running`: a task with unmet
    # dependencies must never refresh or claim, and a dirty/failed refresh must never leave the
    # task RUNNING with a stale workspace. This covers both Git and non-Git native write worktrees.
    if was_prepared:
        unmet = ledger.get_unmet_dependencies(task_id)
        if unmet:
            return _err(
                f"Task '{task_id}' has unmet dependencies: {unmet}",
                task_id=task_id,
                state=task_row["state"],
                revision=task_row["revision"],
            )
    if needs_write_refresh:
        pre_wm = _integration_watermark(ledger, run_id)
        task_row = ledger.get_task(task_id) or task_row
        run_row = ledger.get_run(run_id)
        if str(task_row["state"]) == TaskState.PREPARED.value:
            integrated_upstream = _has_integrated_write_ancestor(ledger, task_row)
            refresh_error = _refresh_native_worktree_on_ack(
                task_row,
                run_row,
                ledger=ledger,
                paths=paths,
                require_refresh=integrated_upstream,
            )
            if refresh_error is not None:
                current = ledger.get_task(task_id) or task_row
                return _err(
                    f"Native workspace refresh failed: {refresh_error}",
                    task_id=task_id,
                    state=current["state"],
                    revision=current["revision"],
                )
            mid_wm = _integration_watermark(ledger, run_id)
            if mid_wm != pre_wm:
                pre_wm = mid_wm
                unmet_mid = ledger.get_unmet_dependencies(task_id)
                if unmet_mid:
                    current = ledger.get_task(task_id) or task_row
                    return _err(
                        f"Task '{task_id}' has unmet dependencies: {unmet_mid}",
                        task_id=task_id,
                        state=current["state"],
                        revision=current["revision"],
                    )
                task_row = ledger.get_task(task_id) or task_row
                run_row = ledger.get_run(run_id)
                refresh_error = _refresh_native_worktree_on_ack(
                    task_row,
                    run_row,
                    ledger=ledger,
                    paths=paths,
                    require_refresh=True,
                )
                if refresh_error is not None:
                    current = ledger.get_task(task_id) or task_row
                    return _err(
                        f"Native workspace refresh failed: {refresh_error}",
                        task_id=task_id,
                        state=current["state"],
                        revision=current["revision"],
                    )
            unmet_after_pre = ledger.get_unmet_dependencies(task_id)
            if unmet_after_pre:
                current = ledger.get_task(task_id) or task_row
                return _err(
                    f"Task '{task_id}' has unmet dependencies: {unmet_after_pre}",
                    task_id=task_id,
                    state=current["state"],
                    revision=current["revision"],
                )
        else:
            needs_write_refresh = False
    initial_attempt = int(task_row["attempt"])
    try:
        updated = ledger.ack_native_task(
            run_id, task_id, max_parallel_writers=contract.verification.max_parallel_writers,
            lease_ttl_s=max(int(brief.timeout_s * 2), 3600) if brief is not None else 3600,
            lease_token=lease_token, expected_attempt=expected_attempt, expected_revision=expected_revision,
            **({"expected_integration_seq": read_binding["integration_seq"]}
               if read_binding.get("view_kind", "integration") == "integration" and "integration_seq" in read_binding else {}),
        )
    except (ConflictError, KeyError, ValueError) as exc:
        return _err(str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc))
    newly_claimed = was_prepared and int(updated["attempt"]) > initial_attempt
    dispatch_id: str | None = None
    if newly_claimed:
        with suppress(OSError, ValueError):
            ev = append_dispatch_event(
                run_dir,
                run_id=run_id,
                task_id=task_id,
                attempt=int(updated["attempt"]),
                state="intent",
                transport="native_ack",
                phase_id="ack",
            )
            dispatch_id = ev["dispatch_id"]

    def _release_and_regrant(error_code: str, message: str) -> str:
        retry_grant = ledger.release_native_ack_claim(run_id, task_id, updated)
        current = ledger.get_task(task_id) or updated
        rebuilt: dict[str, Any] = {}
        if retry_grant:
            with suppress(OSError, ValueError):
                append_dispatch_event(
                    run_dir,
                    run_id=run_id,
                    task_id=task_id,
                    attempt=int(updated["attempt"]),
                    state="pre_dispatch_abort",
                    dispatch_id=dispatch_id,
                    transport="native_ack",
                    phase_id="ack_rollback",
                    reason=error_code,
                )
            if run_row is not None:
                try:
                    rebuilt = native_verify.stage_native_ack_rollback_recovery(
                        current,
                        run_row,
                        brief,
                        ledger=ledger,
                        paths=paths,
                        failed_attempt=int(updated["attempt"]),
                        next_attempt=int(retry_grant["expected_attempt"]),
                        reason=error_code,
                    )
                    current = ledger.get_task(task_id) or current
                except (ValueError, OSError, RuntimeError, KeyError, TypeError) as rec_exc:
                    message = f"{message}; recovery_deferred: {rec_exc}"
        else:
            with suppress(OSError, ValueError):
                append_dispatch_event(
                    run_dir,
                    run_id=run_id,
                    task_id=task_id,
                    attempt=int(updated["attempt"]),
                    state="unknown",
                    dispatch_id=dispatch_id,
                    transport="native_ack",
                    phase_id="ack_rollback",
                    reason=f"{error_code}:release_failed",
                )
        err_payload: dict[str, Any] = {
            "ok": False,
            "error_code": error_code,
            "error": message,
            "run_id": run_id,
            "task_id": task_id,
            "executor": "native",
            "agent": str(current.get("agent_id") or ""),
            "state": current["state"],
            "revision": current["revision"],
            "attempt": current["attempt"],
        }
        if brief is not None and brief.protocol_version:
            err_payload["protocol_version"] = brief.protocol_version
        if current.get("worktree_path"):
            err_payload["worktree_path"] = current["worktree_path"]
        for k in ("view_kind", "view_id", "state_digest", "integration_seq", "delivery_id", "pack_sha256"):
            if k in rebuilt:
                err_payload[k] = rebuilt[k]
        err_payload.update(retry_grant)
        return cap_native_credential_json(err_payload)

    if newly_claimed:
        try:
            post_unmet = ledger.get_unmet_dependencies(task_id)
        except sqlite3.Error as exc:
            return _release_and_regrant(
                "post_ack_dependency_check_error",
                f"Failed to verify dependencies after concurrent update: {exc}",
            )
        if post_unmet:
            return _release_and_regrant(
                "unmet_dependencies_after_ack",
                f"Task '{task_id}' has unmet dependencies after concurrent update: {post_unmet}",
            )
    if needs_write_refresh and pre_wm is not None and newly_claimed:
        # Close the post-refresh-to-ack window while still holding `@_serialize_task_mutation`
        # and before returning the ack receipt to the caller/worker.
        post_err: str | None = None
        post_unmet_loop: list[str] = []
        try:
            for _ in range(3):
                post_wm = _integration_watermark(ledger, run_id)
                post_unmet_loop = ledger.get_unmet_dependencies(task_id)
                if post_unmet_loop:
                    break
                if post_wm == pre_wm:
                    break
                fresh_task = ledger.get_task(task_id) or updated
                fresh_run = ledger.get_run(run_id)
                post_err = _refresh_native_worktree_on_ack(
                    fresh_task,
                    fresh_run,
                    ledger=ledger,
                    paths=paths,
                    require_refresh=True,
                )
                if post_err is not None:
                    break
                pre_wm = post_wm
                post_unmet_loop = ledger.get_unmet_dependencies(task_id)
                if post_unmet_loop:
                    break
            else:
                post_wm = _integration_watermark(ledger, run_id)
                post_unmet_loop = ledger.get_unmet_dependencies(task_id)
                if not post_unmet_loop and post_wm != pre_wm:
                    post_err = "concurrent upstream integration did not settle during ack refresh"
        except sqlite3.Error as exc:
            post_err = f"failed to verify integration watermark: {exc}"
        if post_unmet_loop:
            return _release_and_regrant(
                "unmet_dependencies_after_ack_refresh",
                f"Task '{task_id}' has unmet dependencies after concurrent update: {post_unmet_loop}",
            )
        if post_err is not None:
            return _release_and_regrant(
                "post_ack_refresh_failed",
                f"Native workspace refresh failed after concurrent upstream integration: {post_err}",
            )
    if newly_claimed:
        with suppress(OSError, ValueError):
            append_dispatch_event(
                run_dir,
                run_id=run_id,
                task_id=task_id,
                attempt=int(updated["attempt"]),
                state="sent",
                dispatch_id=dispatch_id,
                transport="native_ack",
                phase_id="ack_confirmed",
            )
        started = time.monotonic()
        prepare_id = runner._latest_closed_span(ledger, run_id, ("mcp_prepare",), task_id=task_id, before_s=started)
        runner._span_start(ledger, run_id, "native_exec", started, task_id=task_id, attempt=updated["attempt"],
                           waits_on=[prepare_id] if prepare_id else [])
    payload: dict[str, Any] = {
        "ok": True,
        "run_id": run_id,
        "task_id": task_id,
        "executor": "native",
        "agent": str(updated.get("agent_id") or ""),
        "state": updated["state"],
        "revision": updated["revision"],
        "attempt": updated["attempt"],
    }
    if brief is not None and brief.protocol_version:
        payload["protocol_version"] = brief.protocol_version
    if updated.get("worktree_path"):
        payload["worktree_path"] = updated["worktree_path"]
    payload.update(read_binding)
    payload.update(_native_credentials(updated))
    if note:
        payload["note"] = str(note)[:160]
    return cap_native_credential_json(payload)


# ─────────────────────────────────────────────────────────────────────────────
# MCP App: `ui://oh-bros/dashboard.html` + `oh_bros_dashboard` entrypoint + 10 app-only `oh_bros_ui_*` tools
# (registered last so the 9 core model tools above keep their order and contracts).
# ─────────────────────────────────────────────────────────────────────────────

from oh_bros.ui.app_tools import register_ui_app  # noqa: E402 - needs the helpers defined above

register_ui_app(mcp)


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
