"""Stateless 6-tool MCP server (`oh-bros-mcp`) with strict <=4 KiB UTF-8 payload cap.

Tools:
1. oh_bros_discover      - <200ms incremental L0 + L0-L3 probes + 3-state circuit breakers,
                           compact `models_by_tier` + family->channel index, full roster via `roster_ref`
2. oh_bros_prepare       - idempotent task registration, tier/channel routing, write-scope lock,
                           cross-run warnings, blind review pack builder (`integration|workspace_diff|task_id`)
3. oh_bros_status        - compact ledger digest + MISSION.md sync
4. oh_bros_decide        - accept (auto topological integration!) | continue | reroute (clean_base default) | cancel
5. oh_bros_artifact      - bounded, escape-aware UTF-8 file pagination (runs directory only)
6. oh_bros_report_submit - unified ledger & telemetry ingestion for native subagents

MCP App (`oh_bros.ui.app_tools`): `oh_bros_dashboard` opens `ui://oh-bros/dashboard.html`; its 8 `oh_bros_ui_*`
tools are app-only (`_meta.ui.visibility=["app"]`) and are not part of the model-facing contract above.

Security invariants:
- Every mutating / active tool is blocked inside worker processes (`OH_BROS_DEPTH != 0`) AND when the
  server process runs inside an Oh-Bros worker worktree (defense-in-depth for MCP stdio env whitelists).
- Every `run_id` is validated before it is joined into a filesystem path.
- Every enum conversion returns a clean JSON error instead of raising.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from pathlib import Path
from subprocess import SubprocessError
from typing import Any, Callable, Literal

from pydantic import StrictInt, ValidationError

from oh_bros import native_verify, runner
from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    AgentRecord,
    BreakerState,
    CredentialStatus,
    DecisionKind,
    FailureKind,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
    utc_now_iso,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution.sandbox_policy import SANDBOX_WORKTREE_UNCONFINED
from oh_bros.hooks_cmd import load_host_read_files
from oh_bros.native_verify import prepare_native_write_workspace, verify_native_write_submission
from oh_bros.paths import OhBrosPaths, ensure_dirs, load_yaml_file, resolve_paths, resolve_worktree_root
from oh_bros.quality.blind_review import (
    _contract_spec_digest,
    _resolve_git_state_ref,
    _workspace_diff_git,
    build_blind_review_pack,
    build_git_delta_review_pack_bundle,
    compute_contract_sha256,
    compute_spec_digest,
    parse_blind_review_pack_metadata,
    plan_review_shards,
)
from oh_bros.quality.handoff import build_reroute_handoff
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.quality.review_orchestrator import (
    ConvergenceDecision,
    check_delta_rereview_eligibility,
    evaluate_review_convergence,
    evaluate_review_evidence,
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
from oh_bros.routing import circuit_breaker as _cb
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, liveness_breaker_key
from oh_bros.routing.lanes import select_lane
from oh_bros.routing.policy import EFFORT_RANK, RoutingPolicy, load_routing_policy_safe, resolve_effort_for_option
from oh_bros.routing.router import Router
from oh_bros.routing.triage import triage_task_brief
from oh_bros.runner import _file_mutex
from oh_bros.runtime import load_runtime_checkpoint_readonly
from oh_bros.setup_cmd import _agent_is_usable
from oh_bros.storage.artifacts import (
    ARTIFACT_MAX_BYTES,
    MCP_MAX_BYTES,
    cap_mcp_json,
    read_artifact_slice,
    write_bytes_atomic,
    write_text_atomic,
)
from oh_bros.storage.mission_view import (
    build_human_decisions_projection,
    build_run_task_risk_meta,
    compact_ratchet_events,
    compute_task_risk_meta,
    read_task_triage_snapshot,
    split_open_questions,
    update_mission_file,
    write_task_triage_snapshot,
)
from oh_bros.storage.sqlite_ledger import (
    ACTIVE_SCOPE_STATES,
    _ADJUDICATION_DISPOSITIONS,
    _ADJUDICATION_SEVERITIES,
    _CREATED_TASK_SINK,
    ConflictError,
    Ledger,
    ScopeConflictError,
    extract_task_author_families,
    normalize_project_root,
)
from oh_bros.workspace.context_pack import _win32_final_path_for_fd
from oh_bros.workspace.feature_partitioner import (
    TOOL_BUDGET_FIELDS,
    ContractStageSpec,
    ModuleSlice,
    PartitionPlan,
    validate_and_partition_feature,
)
from oh_bros.workspace.integrator import _evaluate_release_gate, integrate_accepted_tasks
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError,
    _run_git,
    detect_git_repo,
    is_reparse_or_symlink,
    preflight_snapshot_budget,
)
from oh_bros.workspace.perforce import (
    detect_p4_repo,
    diff_p4_files,
    inspect_p4_concrete_paths,
    list_p4_opened,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
from oh_bros.workspace.scope_lock import normalize_pattern, path_matches_any, scopes_overlap

_ledger_validate_run_id: Callable[[str], str] | None = None
try:  # Track 2 frozen interface (fallback keeps the server importable during staged rollouts)
    from oh_bros.storage.sqlite_ledger import validate_run_id as _imported_validate_run_id

    _ledger_validate_run_id = _imported_validate_run_id
except ImportError:  # pragma: no cover - exercised only on partial installs
    pass

try:  # Track 1 frozen interface
    from oh_bros.routing.router import escalate_tier as _router_escalate_tier
except ImportError:  # pragma: no cover - exercised only on partial installs
    _router_escalate_tier = None  # type: ignore[assignment]

try:  # Track 1 frozen interface
    from oh_bros.discovery.engine import classify_model_tier as _classify_model_tier
except ImportError:  # pragma: no cover - exercised only on partial installs
    _classify_model_tier = None  # type: ignore[assignment]

try:
    from oh_bros.discovery.engine import resolve_host_native_family
except ImportError:  # Available after the independent discovery upgrade.
    def resolve_host_native_family(paths: OhBrosPaths | None = None) -> tuple[str, str]:
        return "google", "default"

_MCPServer: Any
try:
    from mcp.server.mcpserver import MCPServer as _MCPServer
except ImportError:  # pragma: no cover - fallback for mcp<2
    import importlib

    _MCPServer = getattr(importlib.import_module("mcp.server.fastmcp"), "FastMCP")


mcp = _MCPServer("oh-bros")

_TIER_ORDER: tuple[str, ...] = (ModelTier.FLAGSHIP.value, ModelTier.WORKHORSE.value, ModelTier.FAST.value)
_TIER_RANK: dict[str, int] = {
    ModelTier.FAST.value: 0,
    ModelTier.WORKHORSE.value: 1,
    ModelTier.FLAGSHIP.value: 2,
}
_RISK_RANK: dict[RiskLevel, int] = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.CRITICAL: 3,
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
_SENSITIVE_SUFFIXES = (".sqlite", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal", ".db", ".db-wal", ".db-shm", ".db-journal")
_SENSITIVE_NAMES = frozenset(
    {
        "oh_bros.db",
        "oh_bros.db-wal",
        "oh_bros.db-shm",
        "oh-bros.sqlite",
        "oh-bros.sqlite-wal",
        "oh-bros.sqlite-shm",
        "dsh_overlay.yml",
        "dsh_probe_overlay.yml",
        "dsh_calibrate_overlay.yml",
    }
)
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

# Bounded in-process TTL cache for `DiscoveryEngine.discover(mode="quick")` inside `oh_bros_prepare` so
# back-to-back prepares skip redundant binary/auth scans. Keyed by ledger path (+ custom agent catalog
# stamp); invalidated on `oh_bros_discover(refresh=True)` / `reset_breaker` and on every `oh_bros_decide`.
_QUICK_DISCOVERY_TTL_S = 30.0
_QUICK_DISCOVERY_MAX_ENTRIES = 16
_quick_discovery_lock = threading.Lock()
_quick_discovery_cache: dict[str, tuple[float, list[AgentRecord]]] = {}
_DISCOVERY_CACHE_GEN: int = 0

# `oh_bros_prepare_dag` records task IDs here at the exact moment `ledger.prepare_task` creates them.
# The capped MCP receipt may drop `created`/`task_id`, so rollback must never depend on parsing it.
_PREPARE_CREATED_SINK: ContextVar[list[str] | None] = ContextVar(
    "oh_bros_prepare_created_sink", default=None
)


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


# ─────────────────────────────────────────────────────────────────────────────
# Short read-only TTL caches for `oh_bros_prepare`
# ─────────────────────────────────────────────────────────────────────────────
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


def _detect_p4_repo_cached(project_root: Path) -> tuple[bool, Path | None, str | None]:
    """3s TTL wrapper around `detect_p4_repo`, invalidated by `.p4config` / P4 env changes."""
    norm_root = str(_unresolved_abs(project_root))
    key = (id(detect_p4_repo), norm_root, _p4_config_stamp(project_root))
    now = time.monotonic()
    with _p4_repo_cache_lock:
        hit = _p4_repo_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _P4_REPO_CACHE_TTL_S:
            return hit[1]
    value = detect_p4_repo(project_root)
    with _p4_repo_cache_lock:
        if len(_p4_repo_cache) >= _P4_REPO_CACHE_MAX_ENTRIES:
            _p4_repo_cache.clear()
        _p4_repo_cache[key] = (now, value)
    return value


def _detect_git_repo_cached(project_root: Path) -> tuple[bool, Path | None, str | None]:
    """3s TTL wrapper around `detect_git_repo`, invalidated immediately by any HEAD move."""
    norm_root = str(_unresolved_abs(project_root))
    key = (id(detect_git_repo), norm_root, _git_head_stamp(project_root))
    now = time.monotonic()
    with _git_repo_cache_lock:
        hit = _git_repo_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _GIT_REPO_CACHE_TTL_S:
            return hit[1]
    value = detect_git_repo(project_root)
    with _git_repo_cache_lock:
        if len(_git_repo_cache) >= _GIT_REPO_CACHE_MAX_ENTRIES:
            _git_repo_cache.clear()
        _git_repo_cache[key] = (now, value)
    return value


def _load_project_contract_cached(contract_root: Path) -> ProjectContract:
    """3s TTL wrapper around `load_project_contract`; callers always receive a deep copy."""
    norm_root = str(_unresolved_abs(contract_root))
    key = (id(load_project_contract), norm_root, _contract_file_stamp(contract_root))
    now = time.monotonic()
    with _contract_cache_lock:
        hit = _contract_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _CONTRACT_CACHE_TTL_S:
            return hit[1].model_copy(deep=True)
    value = load_project_contract(contract_root)
    with _contract_cache_lock:
        if len(_contract_cache) >= _CONTRACT_CACHE_MAX_ENTRIES:
            _contract_cache.clear()
        _contract_cache[key] = (now, value)
    return value.model_copy(deep=True)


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
    return f"{paths.db_path}|{stamp}"


def _quick_discovery_cached(ledger: Ledger, paths: OhBrosPaths) -> list[AgentRecord]:
    key = _quick_discovery_cache_key(paths)
    now = time.monotonic()
    with _quick_discovery_lock:
        hit = _quick_discovery_cache.get(key)
        if hit is not None and 0 <= now - hit[0] < _QUICK_DISCOVERY_TTL_S:
            return list(hit[1])
        gen = _DISCOVERY_CACHE_GEN
    records = DiscoveryEngine(ledger, paths=paths).discover(mode="quick")
    with _quick_discovery_lock:
        if _DISCOVERY_CACHE_GEN == gen:
            if len(_quick_discovery_cache) >= _QUICK_DISCOVERY_MAX_ENTRIES:
                _quick_discovery_cache.clear()
            _quick_discovery_cache[key] = (now, list(records))
    return records


def _invalidate_quick_discovery_cache() -> None:
    global _DISCOVERY_CACHE_GEN
    _clear_prepare_caches()
    with _quick_discovery_lock:
        _DISCOVERY_CACHE_GEN += 1
        _quick_discovery_cache.clear()


# ─────────────────────────────────────────────────────────────────────────────
# Generic helpers
# ─────────────────────────────────────────────────────────────────────────────


def _json_bytes(obj: Any) -> int:
    return len(
        json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8", errors="replace")
    )


def _err(message: str, **extra: Any) -> str:
    return cap_mcp_json({"ok": False, "error": message, **extra})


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


def _parse_enum(enum_cls: Any, value: Any, field_name: str) -> tuple[Any, str | None]:
    try:
        return enum_cls(str(value).strip().lower() if isinstance(value, str) else value), None
    except ValueError:
        allowed = ", ".join(m.value for m in enum_cls)
        return None, f"Invalid {field_name} '{value}'. Allowed: {allowed}."


_FALLBACK_RUN_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
_FALLBACK_RESERVED_RUN_ID_RE = re.compile(
    r"^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\..*)?$", re.IGNORECASE
)


def _fallback_validate_run_id(run_id: str) -> str:
    """Mirror `sqlite_ledger.validate_run_id` when the ledger module is unavailable (staged rollouts)."""
    if not isinstance(run_id, str):
        raise ValueError(f"Invalid run_id: {run_id!r}")
    if run_id.rstrip(". ") != run_id:
        raise ValueError(f"Invalid run_id {run_id!r}: trailing '.' or whitespace is not allowed.")
    if (
        not _FALLBACK_RUN_ID_RE.fullmatch(run_id)
        or ".." in run_id
        or any(ch in run_id for ch in '/\\:*?"<>|\x00')
        or _FALLBACK_RESERVED_RUN_ID_RE.fullmatch(run_id)
    ):
        raise ValueError(
            f"Invalid run_id {run_id!r}: use 1-128 chars of [A-Za-z0-9._-] starting with an "
            "alphanumeric or '_', with no '..', path separators, drive prefix, trailing dot/whitespace, "
            "or Windows reserved device name."
        )
    return run_id


def _validated_run_id(run_id: Any, paths: OhBrosPaths) -> str:
    """Validate `run_id` and prove `runs_dir / run_id` stays strictly inside `runs_dir`."""
    if not isinstance(run_id, str):
        raise ValueError("Invalid run_id: must be a string.")
    validator = _ledger_validate_run_id if _ledger_validate_run_id is not None else _fallback_validate_run_id
    rid = validator(run_id)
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


def _resolve_exec_command(task_id: str) -> str:
    return f"oh-bros exec {task_id}"


_RUN_PREPARE_LOCKS_GUARD = threading.Lock()
_RUN_PREPARE_RLOCKS: dict[str, tuple[threading.RLock, int]] = {}
_RUN_PREPARE_DEPTH = threading.local()


@contextmanager
def _run_prepare_lock(run_id: str, paths: OhBrosPaths) -> Iterator[None]:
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
        depths: dict[str, int] | None = getattr(_RUN_PREPARE_DEPTH, "counts", None)
        if depths is None:
            depths = {}
            _RUN_PREPARE_DEPTH.counts = depths
        with rlock:
            depth = depths.get(lock_key, 0)
            if depth > 0:
                depths[lock_key] = depth + 1
                try:
                    yield
                finally:
                    depths[lock_key] = depth
                return
            with _file_mutex(lock_file):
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


def _serialize_run_prepare(fn: Callable[..., str]) -> Callable[..., str]:
    """Serialize all task/DAG preparations and rollbacks for a given `run_id`."""
    signature = inspect.signature(fn)

    @wraps(fn)
    def serialized(*args: Any, **kwargs: Any) -> str:
        if guard := _check_recursion_guard():
            return _err(guard)
        params = signature.bind(*args, **kwargs).arguments
        paths = resolve_paths()
        try:
            run_id = _validated_run_id(params["run_id"], paths)
        except (ValueError, TypeError) as exc:
            return _err(str(exc))
        with _run_prepare_lock(run_id, paths):
            return fn(*args, **kwargs)

    return serialized


def _serialize_task_mutation_impl(
    fn: Callable[..., str], *, check_guard: bool
) -> Callable[..., str]:
    """Serialize filesystem verification and publication with other decisions for this request."""
    signature = inspect.signature(fn)

    @wraps(fn)
    def serialized(*args: Any, **kwargs: Any) -> str:
        if check_guard:
            if guard := _check_recursion_guard():
                return _err(guard)
        params = signature.bind(*args, **kwargs).arguments
        paths = resolve_paths()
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
        with _file_mutex(paths.data_dir / "workspace_locks" / f"request-{key}.sqlite"):
            return fn(*args, **kwargs)

    return serialized


def _serialize_task_mutation(fn: Callable[..., str]) -> Callable[..., str]:
    return _serialize_task_mutation_impl(fn, check_guard=True)


def _serialize_task_mutation_preguarded(fn: Callable[..., str]) -> Callable[..., str]:
    """Serialize a tool whose outer decorator already ran the recursion guard."""
    return _serialize_task_mutation_impl(fn, check_guard=False)


def _dispatch_fields(row: dict[str, Any]) -> dict[str, Any]:
    tid = row["task_id"]
    if not row["agent_id"].startswith("native:"):
        return {"exec_command": _resolve_exec_command(tid)}
    fields = {"exec_command": None, "native_invocation_hint": f"[oh-bros task={tid}]"}
    if row.get("worktree_path"):
        fields["worktree_path"] = row["worktree_path"]
    return fields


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


def _prepare_receipt(row: dict[str, Any], *, created: bool) -> dict[str, Any]:
    dispatch = _dispatch_fields(row)
    native = dispatch["exec_command"] is None
    return {
        "ok": True, "created": created, "run_id": row["run_id"], "task_id": row["task_id"],
        "revision": row["revision"], "agent": row["agent_id"], "family": row["family"],
        "executor": "native" if native else "cli", "model": row["model"], "effort": row["effort"],
        "tier": row["tier"], "provider_channel": row["provider_channel"], **dispatch,
        "tool_budget_source": _tool_budget_source(row),
        "next_step": (f"Invoke `{row['agent_id']}` in the allocated workspace when present, then call "
                      "`oh_bros_report_submit`." if native else
                      f"Run `{dispatch['exec_command']}` via background run_command."),
    }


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


def _escalate(tier: str) -> str:
    if _router_escalate_tier is not None:
        try:
            return str(ModelTier(_router_escalate_tier(tier)).value)
        except (ValueError, TypeError, KeyError):
            pass
    return _ESCALATION_LADDER.get(tier, ModelTier.FLAGSHIP.value)


def _normalize_tier(tier: Any) -> str | None:
    if tier is None:
        return None
    value = str(getattr(tier, "value", tier)).strip().lower()
    return value if value in _TIER_ORDER else None


def _infer_tier_from_slug(slug: str | None, paths: OhBrosPaths) -> str | None:
    if not slug or _classify_model_tier is None:
        return None
    try:
        prefs = load_yaml_file(paths.config_dir / "preferences.yaml")
        tier, _src = _classify_model_tier(slug, preferences=prefs)
        return _normalize_tier(tier)
    except Exception:  # inference is best-effort
        return None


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


# ─────────────────────────────────────────────────────────────────────────────
# 1. oh_bros_discover
# ─────────────────────────────────────────────────────────────────────────────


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


def _routable_options(router: Router | None, r: AgentRecord, prefs: dict[str, Any]) -> list[ModelOption]:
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


def _channel_health(r: AgentRecord, open_keys: set[str], options: list[ModelOption]) -> dict[str, str]:
    """`{provider_channel: ok|open|nocred|down}` for every channel an agent exposes."""
    usable = _agent_is_usable(r)
    grouped: dict[str, list[ModelOption]] = {}
    for opt in options:
        grouped.setdefault(opt.provider_channel or "default", []).append(opt)
    if not grouped:
        grouped[r.provider_channel or "default"] = []
    out: dict[str, str] = {}
    for channel, opts in grouped.items():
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


def _compact_probe(probe: ModeProbeResult) -> str:
    if probe.passed:
        return "ok/unconf" if probe.sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else "ok"
    if probe.shell_passed is False:
        return "shell_broken"
    reason = (probe.reason or "").partition(":")[0]
    return f"broken:{reason}" if reason in FailureKind else "broken:probe"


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


def _persist_full_roster(
    paths: OhBrosPaths, records: list[AgentRecord], mode: str, policy: RoutingPolicy, policy_err: str | None,
) -> Path | None:
    """Persist the un-truncated roster (secret-free: only `env_keys`, never env values)."""
    roster_path = paths.runs_dir / _ROSTER_FILE
    payload = {
        "generated_at": utc_now_iso(),
        "mode": mode,
        "count": len(records),
        "routing_policy": policy.model_dump(mode="json"),
        "agents": [r.model_dump(mode="json", exclude={"credential_fingerprint"}) for r in records],
    }
    if policy_err:
        payload["routing_policy_error"] = policy_err
    try:
        write_text_atomic(roster_path, json.dumps(payload, ensure_ascii=False, indent=1))
    except OSError:
        return roster_path if roster_path.exists() else None
    return roster_path


@mcp.tool()
def oh_bros_discover(
    refresh: bool = False,
    probe: bool = False,
    reset_breaker: str | None = None,
) -> str:
    """Discover all available coding agents (external CLIs + Antigravity native subagents),
    their true model families, compact `tiers` (flagship/workhorse/fast rep + count), provider channels,
    a `fam` index (family -> healthy `agent@provider_channel`), L0-L3 probes, and circuit breakers.
    The full un-truncated roster (every model option) is persisted at `roster_ref` for `oh_bros_artifact`.
    """
    if probe or reset_breaker:
        guard_err = _check_recursion_guard()
        if guard_err:
            return _err(guard_err)

    paths = resolve_paths()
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
    roster_path = _persist_full_roster(paths, records, mode, policy, policy_err)
    try:
        open_keys = {b.key for b in ledger.list_breakers() if b.state == BreakerState.OPEN}
    except Exception:  # advisory only
        open_keys = set()
    try:
        router: Router | None = Router(ledger, paths=paths)
    except Exception:  # advisory only
        router = None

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
    summary = {"err": policy_err[:120]} if policy_err else policy.compact_dict()
    if summary:
        envelope["policy"] = summary
    return cap_mcp_json(_degrade_discover(envelope))


# ─────────────────────────────────────────────────────────────────────────────
# 2. oh_bros_prepare
# ─────────────────────────────────────────────────────────────────────────────

_WHOLE_REPO_SCOPES = frozenset({"", ".", "*", "**", "**/*"})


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
        lowered and _is_sensitive_artifact(Path(lowered[-1]))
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
    active = {
        str(t["task_id"]): t
        for t in tasks
        if str(t.get("state")) in ACTIVE_SCOPE_STATES
        and (exclude_task_id is None or str(t["task_id"]) != exclude_task_id)
    }
    if not active:
        return []
    leases: dict[str, list[str]] = {}
    for row in ledger.list_scope_leases(run_id):
        if str(row["task_id"]) in active:
            leases.setdefault(str(row["task_id"]), []).append(str(row["pattern"]))
    dep_set = _transitive_dependency_ancestors(tasks, brief.depends_on)
    group = (brief.competing_group or "").strip()
    conflicts: list[dict[str, Any]] = []
    for hid, pats in leases.items():
        if hid in dep_set or (group and group == str(active[hid].get("competing_group") or "").strip()):
            continue
        if overlaps := scopes_overlap(brief.write_scope, pats):
            conflicts.append({"task_id": hid, "overlaps": overlaps})
    return conflicts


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
        if str(task.get("state")) not in _COMPLETED_REVIEW_STATES:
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
    run_id: str, ledger: Ledger, contract: ProjectContract
) -> ConvergenceDecision:
    """Decision 3: tiered 2/3-round cap plus 2.5x non-test file-growth oscillation."""
    tasks = ledger.list_tasks(run_id)
    risk_effective = _effective_run_write_risk(ledger, run_id, tasks)
    reviews = _completed_integration_reviews(tasks)
    rounds = _group_review_rounds(reviews)

    wave1: dict[str, int] = {}
    current: dict[str, int] = {}
    first_review_at = str(reviews[0][0].get("created_at") or "") if reviews else ""
    for task, _brief in _integrated_write_tasks(tasks):
        additions = _observed_file_additions(_task_result_parts(task)[1])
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
        test_path_patterns=contract.verification.regression_test_paths,
    )


def _prior_full_integration_review(
    run_id: str,
    ledger: Ledger,
    paths: OhBrosPaths,
) -> dict[str, Any] | None:
    """Latest completed full unsharded integration review with a Git-anchored blind pack."""
    reviews = _completed_integration_reviews(ledger.list_tasks(run_id))
    rounds = _group_review_rounds(reviews)
    reviews_dir = (paths.runs_dir / run_id / "reviews").resolve()
    for round_rows in reversed(rounds):
        eligible: list[dict[str, Any]] = []
        round_state = ""
        for task, brief, claimed, observed in round_rows:
            if brief.review_paths:
                continue
            state_id = str(observed.get("integration_state_id") or "").strip()
            if _GIT_STATE_SHA_RE.fullmatch(state_id) is None:
                continue
            if str(observed.get("review_verdict") or "").strip().casefold() not in ("pass", "fail"):
                continue
            if observed.get("review_coverage_ok") is False:
                continue
            if round_state and state_id != round_state:
                continue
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
            pack_ref = pack_ref or fallback_ref
            if pack_ref is None or not pack_ref.is_file():
                continue
            try:
                meta = parse_blind_review_pack_metadata(pack_ref)
            except OSError:
                continue
            if meta.get("review_target") != "integration":
                continue
            is_truncated = str(meta.get("truncated") or "").strip().casefold() == "true"
            omitted_p0_p1 = parse_pack_file_list(meta, "p0_p1_omitted_files") or []
            if is_truncated and omitted_p0_p1:
                verdict = str(observed.get("review_verdict") or "").strip().casefold()
                if verdict != "pass" or observed.get("review_coverage_ok") is not True:
                    return None
            round_state = state_id
            eligible.append({
                "task": task,
                "brief": brief,
                "claimed": claimed,
                "pack_ref": pack_ref,
                "meta": meta,
            })
        if not eligible:
            continue
        findings: list[str] = []
        prev_files: list[str] = []
        spec_digest = ""
        contract_spec_digest = ""
        for item in eligible:
            for finding in _prior_finding_texts(item["claimed"]):
                if finding not in findings:
                    findings.append(finding)
            declared_files = parse_pack_file_list(item["meta"], "target_diff_files") or []
            for name in declared_files:
                normalized = _normalize_review_path(name)
                if normalized and normalized not in prev_files:
                    prev_files.append(normalized)
            spec_digest = spec_digest or str(item["meta"].get("spec_digest") or "").strip()
            contract_spec_digest = (
                contract_spec_digest
                or str(item["meta"].get("contract_spec_digest") or "").strip()
            )
        latest = eligible[-1]
        meta = dict(latest["meta"])
        if spec_digest and not str(meta.get("spec_digest") or "").strip():
            meta["spec_digest"] = spec_digest
        if contract_spec_digest and not str(meta.get("contract_spec_digest") or "").strip():
            meta["contract_spec_digest"] = contract_spec_digest
        return {"task": latest["task"], "brief": latest["brief"], "state_id": round_state,
                "pack_ref": latest["pack_ref"], "meta": meta, "prev_files": prev_files,
                "findings": findings, "round_index": 1 if len(rounds) == 1 else 2}
    return None


def _delta_loc(delta_diff: str) -> int:
    loc = 0
    for line in delta_diff.splitlines():
        if line.startswith(("+++", "---", "diff --git ", "index ", "new file ", "deleted file ",
                            "similarity ", "rename ", "Binary files ")):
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
    return spec_digest, _contract_spec_digest(spec_digest, contract_sha, policy_digest)


def _build_eligible_delta_pack(run_id: str, ledger: Ledger, paths: OhBrosPaths, contract: ProjectContract, contract_root: Path, run_row: dict[str, Any], verified_state_id: str | None) -> tuple[Any | None, str]:
    """Return `(delta_pack, escalation_reason)`; a `None` pack means full review is required."""
    if not run_row.get("base_commit") or not verified_state_id:
        return None, ""
    prior = _prior_full_integration_review(run_id, ledger, paths)
    if prior is None:
        return None, ""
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

    delta_diff, delta_file_set = _workspace_diff_git(root, None, prior_ref, head_sha)
    delta_files = sorted({_normalize_review_path(name) for name in delta_file_set if _normalize_review_path(name)})
    tasks = ledger.list_tasks(run_id)
    spec_digest, contract_spec_digest = _live_contract_spec_digest(ledger, run_id, contract, contract_root, tasks)
    decision = check_delta_rereview_eligibility(
        round_index=int(prior["round_index"]),
        prev_spec_digest=str(prior["meta"].get("spec_digest") or ""),
        cur_spec_digest=spec_digest,
        prev_files=prior["prev_files"],
        delta_files=delta_files,
        delta_loc=_delta_loc(delta_diff),
        prev_findings_count=len(prior["findings"]),
        prev_was_full_unsharded=True,
        delta_diff_text=delta_diff,
        prev_risk=_effective_run_write_risk(ledger, run_id, tasks),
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
        worktree_root = _unresolved_abs(resolve_worktree_root(project, paths=paths).expanduser())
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
            is_git, _, _ = detect_git_repo(project)
        except (OSError, RuntimeError, ValueError):
            is_git = False
        git_removed = False
        if is_git and (worktree / ".git").exists():
            try:
                result = _run_git(project, ["worktree", "remove", "--force", str(worktree)])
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
        deleted = _cleanup_aborted_prepared_task(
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
        current = remaining if remaining is not None else row
        problems.extend(
            _remove_created_native_worktree(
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
    contract = _load_project_contract_cached(contract_root)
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
    write_task_triage_snapshot(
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


@mcp.tool()
@_serialize_run_prepare
@_serialize_task_mutation_preguarded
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
) -> str:
    """Idempotently prepare and route a task (`run_id + request_id`).
    Omit `agent`/`model`/`tier` for automatic `role x risk -> tier` routing; pin with `agent`/`model`/`tier`
    (`pin_mode="strict"` fails if unavailable, `"prefer"` falls back). Enforces parallel write-scope locks
    unless serialized via `depends_on`, and returns `cross_run_warning` when another run writes the same scope.
    For `role="verify_review"` with `review_target` (`"integration"`, `"workspace_diff"` or `task_id`), builds a
    sanitized blind review pack and excludes implementer families (including the host for `workspace_diff`).
    `review_mode="auto"` reuses an eligible Delta re-review pack; explicit `"delta"` fails when ineligible.
    `run_objective` binds the run-level objective independently from this task's `goal` (defaults to `goal`);
    an existing non-empty `runs.objective` is never overwritten.
    `max_tool_calls` sets the per-attempt tool-call budget (`0` disables it; omitted inherits the role
    default) and `salvage_on_timeout` keeps partial work when the attempt times out.
    """
    # The recursion guard runs exactly once in `_serialize_run_prepare`, before any path resolution
    # or per-run lock acquisition, so the inner serializer and this body must not re-check it.
    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))

    role_enum, role_err = _parse_enum(TaskRole, role, "role")
    risk_enum, risk_err = _parse_enum(RiskLevel, risk, "risk")
    access_enum, access_err = _parse_enum(AccessMode, access, "access")
    for enum_err in (role_err, risk_err, access_err):
        if enum_err:
            return _err(enum_err)
    pin = str(pin_mode or "strict").strip().lower()
    if pin not in ("strict", "prefer"):
        return _err(f"Invalid pin_mode '{pin_mode}'. Allowed: strict, prefer.")
    norm_review_mode = str(review_mode or "auto").strip().lower()
    if norm_review_mode not in ("auto", "full", "delta"):
        return _err(
            f"Invalid review_mode '{review_mode}'. Allowed: auto, full, delta."
        )
    tier_value: str | None = None
    if tier is not None and str(tier).strip():
        tier_value = str(tier).strip().lower()
        if tier_value not in (*_TIER_ORDER, "auto"):
            return _err(f"Invalid tier '{tier}'. Allowed: flagship, workhorse, fast, auto.")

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
    is_git, git_toplevel, base_commit = (False, None, None) if existing else _detect_git_repo_cached(proj)
    is_p4 = False
    if existing is None and not is_git:
        try:
            is_p4, _, _ = _detect_p4_repo_cached(proj)
        except Exception:
            is_p4 = False

    excl = [str(f) for f in (exclude_families or [])]
    upstream_refs: list[str] = []
    blind_pack_ref: str | None = None

    try:
        stored = TaskBrief.model_validate_json(existing["brief_json"]) if existing else None
    except ValidationError as exc:
        return _err(f"Invalid stored brief: {exc}")
    if stored and role_enum == TaskRole.VERIFY_REVIEW and review_target:
        upstream_refs = list(stored.upstream_refs)
        excl = list(dict.fromkeys([*stored.exclude_families, *excl]))

    try:
        ac_models = [
            AcceptanceCriterion(
                id=str(item.get("id", f"AC{idx + 1}")),
                text=str(item.get("text", "")),
                check=item.get("check"),
                mode=item.get("mode"),
            )
            for idx, item in enumerate(acceptance_criteria or [])
            if isinstance(item, dict)
        ]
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
            upstream_refs=upstream_refs,
            acceptance_criteria=ac_models,
            non_goals=non_goals or [],
            access=access_enum,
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
            exclude_families=excl,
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

    if existing and stored:
        if (
            existing["revision"] == 1
            and stored.model_dump(mode="json", exclude={"summary"}) != brief.model_dump(mode="json", exclude={"summary"})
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
            )
        except OSError as exc:
            return _err(
                f"Failed to persist task triage snapshot: {exc}",
                task_id=existing["task_id"],
                revision=existing["revision"],
            )
        existing_receipt = _prepare_receipt(existing, created=False)
        if stored.role == TaskRole.VERIFY_REVIEW and stored.review_target:
            existing_receipt["review_pack_mode"] = (
                "delta"
                if any("blind-delta-" in str(ref) for ref in stored.upstream_refs)
                else "full"
            )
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
    desired_run_objective = str(run_objective or "").strip() or goal
    # Never mutate runs.objective before project-root ownership and every prepare gate has passed:
    # a rejected prepare must leave the run row byte-for-byte untouched. The blank-objective
    # backfill happens only after `ledger.prepare_task` succeeds.
    contract_root = (
        Path(existing_run["project_root"]).expanduser().resolve()
        if existing_run is not None and existing_run.get("project_root")
        else proj
    )
    contract = _load_project_contract_cached(contract_root)

    # Gate 3: global No-Check-No-Write policy (contract require_checks: medium_high | all | none)
    if brief.access == AccessMode.WRITE and not safety_override:
        req_policy = contract.verification.require_checks
        if req_policy == "all" or (
            req_policy == "medium_high"
            and brief.risk in (RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
        ):
            try:
                merged_checks, _ = merge_effective_checks(
                    brief.acceptance_criteria, contract, scope_paths=brief.write_scope, include_project_checks=True)
            except ValueError as exc:
                return _err(str(exc))
            if not any((ac.check or "").strip() for ac in merged_checks):
                return _err("missing_verification_checks",
                            detail="Write tasks require at least one executable verification check.")

    # Gate 4a: AC-P2.4 Shift-Left Pre-Gate for task-ID reviews (never bypassed by safety_override_reason)
    if role_enum == TaskRole.VERIFY_REVIEW and review_target and review_target not in ("integration", "workspace_diff"):
        if (shift_block := _check_task_shift_left_gate(run_id, review_target, ledger)) is not None:
            return _err("review_blocked_unverified", detail=shift_block)

    # Gate 4b: Verification-Before-Review Lock (blocks unverified or failed review targets)
    verified_state_id: str | None = None
    if role_enum == TaskRole.VERIFY_REVIEW and review_target and not safety_override:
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
    delta_escalation_reason = ""
    suggested_shards: list[list[str]] = []
    oversized_single_files: list[str] = []

    # Decision 3: never open an unbounded review loop (round_count == 0 is always allowed).
    if role_enum == TaskRole.VERIFY_REVIEW and review_target == "integration" and not brief.review_paths:
        convergence = _evaluate_run_review_convergence(run_id, ledger, contract)
        same_open_round = False
        if verified_state_id and convergence.round_count > 0:
            rounds = _group_review_rounds(_completed_integration_reviews(ledger.list_tasks(run_id)))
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

    if role_enum == TaskRole.VERIFY_REVIEW and review_target:
        try:
            if review_target == "workspace_diff":
                # Create/check the run row WITHOUT binding the objective yet: every later
                # CRITICAL/routing/pack/prepare_task gate must pass before `runs.objective`
                # can be mutated. The post-prepare backfill below fills a still-blank objective.
                ledger.ensure_run(run_id, str(proj), objective="", base_commit=base_commit)
                families = _native_write_families(ledger.list_tasks(run_id))
                families.add(resolve_host_native_family(paths)[0].strip().casefold())
                excl.extend(sorted(families.difference(excl)))
            pack = None
            if (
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
                pack = build_blind_review_pack(
                    run_id,
                    target=review_target,
                    ledger=ledger,
                    paths=paths,
                    review_paths=brief.review_paths or None,
                    **state_pin_kwargs,
                )
                review_pack_mode = "full"
        except (KeyError, ValueError, RuntimeError, OSError) as exc:
            return _err(str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc))
        blind_pack_ref = str(pack.pack_path)
        upstream_refs.append(blind_pack_ref)
        excl.extend(f for f in pack.implementer_families if f not in excl)
        brief = brief.model_copy(update={"upstream_refs": upstream_refs, "exclude_families": excl})
        if getattr(pack, "truncated", False):
            shard_plan = plan_review_shards(
                pack.target_diff_files,
                pack.omitted_files,
                file_patch_bytes=getattr(pack, "file_patch_bytes", None) or None,
                renames=getattr(pack, "renames", None) or None,
            )
            suggested_shards = shard_plan.shards[:6]
            oversized_single_files = shard_plan.oversized_single_files[:6]

    # Phase 2 static pre-triage (S1-S7) & decoupled process-lane selection
    triage_root = contract_root if contract_root.is_dir() else None
    triage = triage_task_brief(brief, project_root=triage_root, contract=contract)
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

    try:
        lane_checks, _ = merge_effective_checks(
            brief.acceptance_criteria,
            contract,
            scope_paths=brief.write_scope,
            include_project_checks=(brief.access == AccessMode.WRITE),
        )
    except ValueError as exc:
        return _err(str(exc))
    has_effective_checks = any((ac.check or "").strip() for ac in lane_checks)
    routed_brief = brief.model_copy(update={"risk": risk_effective})
    lane_plan = select_lane(
        risk_effective=risk_effective,
        brief=routed_brief,
        has_checks=has_effective_checks,
        min_lane=policy.min_lane,
    )

    agents = _quick_discovery_cached(ledger, paths)
    decision = Router(ledger, paths=paths).route(routed_brief, agents)
    if decision.selected_agent is None:
        return _err(
            decision.degraded_reason or "No eligible agent available.",
            filtered_out=_shorten(dict(list((decision.filtered_out or {}).items())[:8]), 100),
        )

    chosen = decision.selected_agent
    meta = _route_meta(decision)
    if brief.risk == RiskLevel.CRITICAL or risk_effective == RiskLevel.CRITICAL:
        sel_tier = _normalize_tier(meta.get("tier"))
        sel_effort = str(decision.selected_effort or "").strip().lower()
        if sel_tier != ModelTier.FLAGSHIP.value or EFFORT_RANK.get(sel_effort, -1) < EFFORT_RANK["xhigh"]:
            return _err(
                f"RiskLevel.CRITICAL requires flagship + >=xhigh (routed tier={sel_tier!r}, effort={sel_effort!r})."
            )

    if existing_run is not None:
        snap_is_git, _, snap_head = _detect_git_repo_cached(contract_root)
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
        snap_contract = _load_project_contract_cached(contract_root)
        has_baseline = (paths.runs_dir / run_id / "baseline_snapshot").is_dir()
        wt_copies = 1 if chosen.agent_id == "native:self" else 2
        try:
            wt_root = resolve_worktree_root(contract_root, paths=paths)
            if _same_volume(paths.runs_dir, wt_root):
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

    cross_run_warnings: list[Any] = []
    if access_enum == AccessMode.WRITE and hasattr(ledger, "find_cross_run_scope_overlaps"):
        try:
            cross_run_warnings = list(
                ledger.find_cross_run_scope_overlaps(
                    run_id=run_id, project_root=proj, write_scope=write_scope or []
                )
            )
        except Exception:  # warnings must never block isolated preparation
            cross_run_warnings = []

    dirty_workspace_warning: str | None = None
    if is_git and git_toplevel is not None and review_target != "workspace_diff":
        try:
            st = _run_git(git_toplevel, ["status", "--porcelain=v1", "--untracked-files=normal"])
            dirty_lines = [line for line in (st.stdout or "").splitlines() if line.strip()]
            if dirty_lines:
                dirty_workspace_warning = (
                    f"Main Git workspace has {len(dirty_lines)} uncommitted change(s); "
                    "isolated worktrees branch from HEAD and will not include uncommitted edits."
                )
        except Exception:
            dirty_workspace_warning = None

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
                objective=desired_run_objective,
                provider=meta["provider"],
                provider_channel=meta["channel"],
                account_fingerprint=meta["account"],
                tier=meta["tier"],
                _native_tasks_dir=(paths.runs_dir / run_id / "tasks"
                                   if chosen.agent_id == "native:self" and access_enum == AccessMode.WRITE else None),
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
        try:
            _ensure_replay_triage_snapshot(
                task_row,
                brief,
                ledger=ledger,
                project_root=proj,
                policy=policy,
                run_dir=paths.runs_dir / run_id,
            )
        except OSError as exc:
            return _err(
                f"Failed to persist task triage snapshot: {exc}",
                task_id=task_row["task_id"],
                revision=task_row["revision"],
            )
        replay_receipt = _prepare_receipt(task_row, created=False)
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

    sink = _PREPARE_CREATED_SINK.get()
    if sink is not None:
        # Recorded at creation time (not from the capped receipt) so prepare_dag can always roll it back.
        sink.append(str(task_row["task_id"]))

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
        deleted = _cleanup_aborted_prepared_task(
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
        write_task_triage_snapshot(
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
        _cleanup_aborted_prepared_task(
            ledger, str(task_row["task_id"]), paths.runs_dir / run_id, runs_root=paths.runs_dir
        )
        return _err(f"Failed to persist task triage snapshot: {exc}")

    if task_row["agent_id"] == "native:self" and brief.access == AccessMode.WRITE:
        try:
            run_row = ledger.get_run(run_id)
            if run_row is None:
                raise RuntimeError(f"Run '{run_id}' not found")
            task_row = prepare_native_write_workspace(task_row, run_row, brief, ledger=ledger, paths=paths)
        except (sqlite3.Error, ValueError, OSError, RuntimeError, SubprocessError) as exc:
            # A failed native workspace setup must not strand a PREPARED row or its write-scope leases.
            _cleanup_aborted_prepared_task(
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
            active_breakers = [b.model_dump() for b in ledger.list_breakers() if b.state.value != "closed"]
            update_mission_file(
                paths.runs_dir / run_id,
                run=run_row_now,
                tasks=all_tasks,
                breakers=active_breakers,
                task_risk_meta=risk_meta_map,
            )
        except OSError:
            pass

    response = _prepare_receipt(task_row, created=True)
    response.update(
        alternatives=decision.alternatives,
        degraded=decision.degraded_reason,
        blind_review_pack=blind_pack_ref,
        **whitebox_meta,
    )
    if decision.policy_override:
        response["policy_override"] = True
    if blind_pack_ref:
        response["review_pack_mode"] = review_pack_mode
        if delta_escalation_reason:
            response["delta_escalation_reason"] = _shorten(delta_escalation_reason, 400)
        if suggested_shards:
            response["suggested_shards"] = suggested_shards
        if oversized_single_files:
            response["oversized_single_files"] = oversized_single_files
    if cross_run_warnings:
        response["cross_run_warning"] = _shorten(cross_run_warnings[:3], 160)
    if dirty_workspace_warning:
        response["dirty_workspace_warning"] = dirty_workspace_warning
    return cap_mcp_json(response)


def _oh_bros_prepare_impl(*, created_out: list[str], **kwargs: Any) -> str:
    """Internal prepare entrypoint used by `oh_bros_prepare_dag`.

    `created_out` is the SAME list the batch rollback walks. It is installed *before* the real
    prepare runs (including on the ledger creation sink, so monkeypatched/in-process prepares are
    still tracked) so a task created just before a post-commit failure can never be stranded.
    """
    sink_token = _PREPARE_CREATED_SINK.set(created_out)
    ledger_token = _CREATED_TASK_SINK.set(created_out)
    try:
        return oh_bros_prepare(**kwargs)
    finally:
        _CREATED_TASK_SINK.reset(ledger_token)
        _PREPARE_CREATED_SINK.reset(sink_token)


def _topological_module_slices(slices: list[ModuleSlice]) -> list[ModuleSlice]:
    """Return Stage 1 slices in dependency order (validation already proved acyclicity)."""
    by_id = {module.slice_id.strip(): module for module in slices}
    ordered: list[ModuleSlice] = []
    visiting: set[str] = set()
    emitted: set[str] = set()

    def visit(module: ModuleSlice) -> None:
        slice_id = module.slice_id.strip()
        if slice_id in emitted:
            return
        if slice_id in visiting:
            raise ValueError(f"dag_cycle_detected: {slice_id}")
        visiting.add(slice_id)
        for dependency in module.depends_on:
            dep = by_id.get(str(dependency).strip())
            if dep is not None:
                visit(dep)
        visiting.discard(slice_id)
        emitted.add(slice_id)
        ordered.append(module)

    for module in slices:
        visit(module)
    return ordered


def _plan_waves(plan: PartitionPlan) -> list[list[str]]:
    """Group plan slices into dependency levels (`waves[level] = [slice_id, ...]`)."""
    deps: dict[str, list[str]] = {}
    if plan.stage0_contract is not None:
        deps[plan.stage0_contract.slice_id.strip()] = []
    for module in plan.stage1_slices:
        deps[module.slice_id.strip()] = [str(dep).strip() for dep in module.depends_on]
    levels: dict[str, int] = {}

    def level(slice_id: str, visiting: set[str]) -> int:
        if slice_id in levels:
            return levels[slice_id]
        if slice_id in visiting:  # defensive: validated plans are acyclic
            return 0
        parents = [dep for dep in deps.get(slice_id, []) if dep in deps]
        value = 0 if not parents else max(level(dep, visiting | {slice_id}) + 1 for dep in parents)
        levels[slice_id] = value
        return value

    for slice_id in deps:
        level(slice_id, set())
    if not levels:
        return []
    waves: list[list[str]] = [[] for _ in range(max(levels.values()) + 1)]
    for slice_id in deps:
        waves[levels[slice_id]].append(slice_id)
    return waves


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
    trimmed["tasks"] = [
        {key: value for key, value in task.items() if key in ("slice_id", "task_id", "stage", "depends_on")}
        for task in trimmed.get("tasks", [])
        if isinstance(task, dict)
    ]
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    # 4 KiB cap reached: drop the large maps first, always keep the on-disk plan reference.
    trimmed.pop("waves", None)
    trimmed.pop("slice_task_map", None)
    trimmed["_truncated"] = True
    trimmed["plan_ref"] = payload["plan_ref"]
    trimmed["tasks"] = [
        {key: value for key, value in task.items() if key in ("slice_id", "task_id")}
        for task in trimmed.get("tasks", [])
        if isinstance(task, dict)
    ]
    if _json_bytes(trimmed) <= MCP_MAX_BYTES:
        return trimmed
    trimmed.pop("tasks", None)
    return trimmed


def _serialize_prepare_dag(fn: Callable[..., str]) -> Callable[..., str]:
    """Serialize an entire `prepare_dag` batch (and its rollback) with standalone `oh_bros_prepare` per run_id.

    Shares `_run_prepare_lock(run_id, paths)` with `oh_bros_prepare` so neither a concurrent
    `prepare_dag` batch nor a concurrent standalone `oh_bros_prepare` can observe or reuse a slice
    that is about to be rolled back.
    """
    return _serialize_run_prepare(fn)


def _merge_slice_tool_budget(
    item: ModuleSlice | ContractStageSpec, defaults: dict[str, Any]
) -> dict[str, Any]:
    """Apply DAG-level defaults onto one plan slice.

    A slice value always wins when it is not `None` (never `slice_val or default`, so `0` and
    `False` overrides survive). The merged values are written back onto the plan slice so
    `dag_plan.json` records exactly what each prepared task inherited.
    """
    merged: dict[str, Any] = {}
    for field_name in TOOL_BUDGET_FIELDS:
        slice_value = getattr(item, field_name, None)
        merged_value = slice_value if slice_value is not None else defaults.get(field_name)
        merged[field_name] = merged_value
        setattr(item, field_name, merged_value)
    return merged


def _tool_budget_prepare_kwargs(merged: dict[str, Any]) -> dict[str, Any]:
    """Forward only explicitly-merged (non-`None`) values so prepare keeps its own defaults."""
    kwargs: dict[str, Any] = {}
    for field_name in (
        "max_tool_calls",
        "timeout_s",
        "tool_idle_timeout_s",
        "reasoning_timeout_s",
        "task_profile",
    ):
        if merged.get(field_name) is not None:
            kwargs[field_name] = merged[field_name]
    if merged.get("salvage_on_timeout") is not None:
        kwargs["salvage_on_timeout"] = bool(merged["salvage_on_timeout"])
    return kwargs


@mcp.tool()
@_serialize_prepare_dag
def oh_bros_prepare_dag(
    run_id: str,
    project_root: str,
    objective: str,
    slices: list[dict[str, Any]],
    contract_stage: dict[str, Any] | None = None,
    max_tool_calls: StrictInt | None = None,
    timeout_s: StrictInt | None = None,
    tool_idle_timeout_s: StrictInt | None = None,
    reasoning_timeout_s: StrictInt | None = None,
    task_profile: str | None = None,
    salvage_on_timeout: bool | None = None,
) -> str:
    """Validate and prepare an entire contract-first DAG in a single MCP round-trip.

    Validation runs *before* any SQLite mutation, so duplicate / empty / unknown / cyclic /
    overlapping plans never leave partial task rows behind. Stage 0 is prepared first, then
    Stage 1 slices in topological order with their slice dependencies mapped to real task IDs.

    The trailing `max_tool_calls` / timeout / `task_profile` / `salvage_on_timeout` arguments are
    DAG-level defaults applied to every slice whose own field is `None` (a slice `0` / `False`
    override wins). They are validated before any task row is created.
    """
    guard_err = _check_recursion_guard()
    if guard_err:
        return _err(guard_err)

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
    except (ValueError, TypeError) as exc:
        return _err(str(exc))

    ledger = Ledger(paths.db_path)
    existing_run = ledger.get_run(run_id)
    if existing_run is not None:
        # The ledger binds a run_id to exactly one repo; preparing B under A's run_id would write
        # B's dag_plan.json while every task/lease still belongs to A.
        try:
            existing_root = normalize_project_root(str(existing_run["project_root"]))
            requested_root = normalize_project_root(project_root)
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            return _err(f"project_root_mismatch: {exc}")
        if existing_root != requested_root:
            return _err(
                f"project_root_mismatch: run '{run_id}' is bound to "
                f"{existing_run['project_root']!r}, not {project_root!r}."
            )

    try:
        module_slices = [
            raw if isinstance(raw, ModuleSlice) else ModuleSlice.model_validate(raw) for raw in slices
        ]
    except (ValidationError, TypeError, ValueError) as exc:
        return _err(f"invalid_slice: {exc}")
    try:
        if contract_stage is None:
            stage: ContractStageSpec | None = None
        elif isinstance(contract_stage, ContractStageSpec):
            stage = contract_stage
        else:
            stage = ContractStageSpec.model_validate(contract_stage)
    except (ValidationError, TypeError, ValueError) as exc:
        return _err(f"invalid_contract_stage: {exc}")

    try:
        plan = validate_and_partition_feature(
            run_id=run_id,
            project_root=project_root,
            objective=objective,
            slices=module_slices,
            contract_stage=stage,
        )
    except (ValueError, TypeError) as exc:
        return _err(str(exc))

    # Pre-validate every slice BEFORE creating any task, so a bad later slice cannot strand earlier
    # prepared tasks (or their native worktrees) waiting for a rollback.
    for module in plan.stage1_slices:
        if module.access == AccessMode.WRITE and (
            not module.write_scope or _has_invalid_write_scope(module.write_scope)
        ):
            return _err(f"prepare_dag_failed: invalid_write_scope: {module.slice_id.strip()}")

    try:
        project_root_path = Path(project_root).expanduser().resolve()
    except (OSError, RuntimeError, ValueError) as exc:
        return _err(f"invalid_project_root: {exc}")

    created: list[str] = []
    slice_task_map: dict[str, str] = {}
    tasks: list[dict[str, Any]] = []
    waves: list[list[str]] = []
    plan_ref = paths.runs_dir / run_id / "dag_plan.json"

    plan_slices: dict[str, ModuleSlice | ContractStageSpec] = {s.slice_id: s for s in plan.stage1_slices}
    if plan.stage0_contract is not None:
        plan_slices[plan.stage0_contract.slice_id] = plan.stage0_contract

    def prepare_one(request_id: str, **kwargs: Any) -> dict[str, Any]:
        # `created` is passed INTO the implementation and populated at the exact moment
        # `ledger.prepare_task` returns `created=True` (and by the ledger creation sink for
        # in-process/monkeypatched prepares). NEVER pre-query or infer ownership from the capped
        # receipt: a task won by a concurrent single prepare must never land in this batch's
        # rollback set, and a receipt that loses `created`/`task_id` must still be rolled back.
        raw = _oh_bros_prepare_impl(
            created_out=created,
            run_id=run_id,
            request_id=request_id,
            project_root=project_root,
            run_objective=objective,
            **kwargs,
        )
        try:
            receipt = json.loads(raw)
        except (TypeError, ValueError, RecursionError) as exc:
            raise RuntimeError(f"invalid prepare receipt: {exc}") from None
        if not isinstance(receipt, dict):
            raise RuntimeError("invalid prepare receipt: not a JSON object")
        if not receipt.get("ok"):
            error = receipt.get("error") if isinstance(receipt, dict) else "task preparation failed"
            raise RuntimeError(str(error))
        receipt_task_id = str(receipt.get("task_id") or "")
        existing_row = (
            ledger.get_task(receipt_task_id)
            if receipt_task_id
            else ledger.find_task_by_request(run_id, request_id)
        )
        if existing_row is not None and str(existing_row.get("state") or "") == TaskState.CANCELLED.value:
            raise RuntimeError(
                f"slice_cancelled: task {existing_row['task_id']} for slice {request_id!r} "
                "is cancelled and cannot be reused"
            )
        if existing_row is not None:
            # A replay may supply a new label. Publish the summary the ledger kept.
            stored_brief = json.loads(existing_row["brief_json"])
            plan_slice = plan_slices.get(request_id)
            if plan_slice is not None:
                plan_slice.summary = stored_brief.get("summary", "")
                # Mirror the persisted brief (including inherited TaskBrief defaults) so
                # `dag_plan.json` is replay-stable: a budget override applied via `decide`
                # must survive a replay that still carries the original request values.
                for field_name in TOOL_BUDGET_FIELDS:
                    if field_name in stored_brief:
                        setattr(plan_slice, field_name, stored_brief[field_name])
        return receipt

    try:
        if stage is not None:
            stage_spec = plan.stage0_contract if plan.stage0_contract is not None else stage
            stage_id = stage_spec.slice_id.strip()
            stage_budget = _merge_slice_tool_budget(stage_spec, dag_defaults)
            receipt = prepare_one(
                stage_id,
                goal=stage_spec.goal,
                summary=stage_spec.summary,
                role=TaskRole.IMPLEMENT.value,
                risk=stage_spec.risk.value,
                access=AccessMode.WRITE.value,
                write_scope=stage_spec.contract_paths,
                acceptance_criteria=[
                    ac.model_dump(mode="json") for ac in stage_spec.acceptance_criteria
                ],
                depends_on=[],
                **_tool_budget_prepare_kwargs(stage_budget),
            )
            task_id = str(receipt["task_id"])
            slice_task_map[stage_id] = task_id
            tasks.append(
                {"slice_id": stage_id, "task_id": task_id, "goal": stage_spec.goal, "stage": 0, "depends_on": []}
            )

        for module in _topological_module_slices(plan.stage1_slices):
            slice_id = module.slice_id.strip()
            missing = [str(dep) for dep in module.depends_on if str(dep).strip() not in slice_task_map]
            if missing:
                raise RuntimeError(f"unknown_dependency: {slice_id} depends on {missing!r}")
            depends_on = [slice_task_map[str(dep).strip()] for dep in module.depends_on]
            module_budget = _merge_slice_tool_budget(module, dag_defaults)
            receipt = prepare_one(
                slice_id,
                goal=module.goal,
                summary=module.summary,
                role=module.role.value,
                risk=module.risk.value,
                access=module.access.value,
                write_scope=module.write_scope,
                acceptance_criteria=[ac.model_dump(mode="json") for ac in module.acceptance_criteria],
                depends_on=depends_on,
                frozen_paths=module.frozen_paths,
                **_tool_budget_prepare_kwargs(module_budget),
            )
            task_id = str(receipt["task_id"])
            slice_task_map[slice_id] = task_id
            tasks.append(
                {
                    "slice_id": slice_id,
                    "task_id": task_id,
                    "goal": module.goal,
                    "stage": 1,
                    "depends_on": depends_on,
                }
            )

        waves = _plan_waves(plan)
        plan_ref = paths.runs_dir / run_id / "dag_plan.json"
        write_text_atomic(
            plan_ref,
            json.dumps(
                {
                    "run_id": run_id,
                    "project_root": project_root,
                    "objective": objective,
                    "plan": plan.model_dump(mode="json"),
                    "slice_task_map": slice_task_map,
                    "waves": waves,
                    "wave_count": plan.wave_count,
                    "max_parallelism": plan.max_parallelism,
                },
                ensure_ascii=False,
            ),
        )
    except Exception as exc:  # roll back ONLY the tasks this call actually created
        problems = _rollback_created_tasks(
            ledger,
            created,
            run_id=run_id,
            project_root=project_root_path,
            paths=paths,
        )
        if problems:
            return _err(f"prepare_dag_failed: {exc}", rollback_incomplete=problems[:10])
        return _err(f"prepare_dag_failed: {exc}")

    response = {
        "ok": True,
        "run_id": run_id,
        "plan_ref": str(plan_ref),
        "objective": objective,
        "wave_count": plan.wave_count,
        "max_parallelism": plan.max_parallelism,
        "waves": waves,
        "tasks": tasks,
        "slice_task_map": slice_task_map,
    }
    return cap_mcp_json(_fit_prepare_dag_payload(response))


# ─────────────────────────────────────────────────────────────────────────────
# 3. oh_bros_status
# ─────────────────────────────────────────────────────────────────────────────

_REVIEW_PENDING_TARGETS = ("workspace_diff", "integration")
_COMPLETED_STATES = (TaskState.SUCCEEDED.value, TaskState.ACCEPTED.value)
# Review tasks can terminalize through `acknowledge_findings` (`findings_logged`); they still count
# as completed for convergence rounds, Delta prior-review lookup, and pending-review tracking.
_COMPLETED_REVIEW_STATES = (*_COMPLETED_STATES, TaskState.FINDINGS_LOGGED.value)


def _result_completed_at(task: dict[str, Any]) -> str:
    """`completed_at` of the task's last observed result ('' when absent / unreadable)."""
    try:
        res = json.loads(task.get("result_json") or "{}")
        return str(res.get("completed_at") or "") if isinstance(res, dict) else ""
    except (TypeError, ValueError, RecursionError):
        return ""


def _native_write_families(tasks: list[dict[str, Any]]) -> set[str]:
    families = set()
    for task in tasks:
        family = str(task.get("family") or "").strip().casefold()
        if family and task.get("agent_id") == "native:self":
            raw_brief = task.get("brief_json")
            if not isinstance(raw_brief, (str, bytes, bytearray)):
                continue
            try:
                if TaskBrief.model_validate_json(raw_brief).access == AccessMode.WRITE:
                    families.add(family)
                    families.update(extract_task_author_families(task))
            except (ValidationError, TypeError, ValueError):
                continue
    return families


def _review_pending(tasks: list[dict[str, Any]]) -> str | None:
    """A completed native write needs a later review by a known, independent family."""
    excluded = _native_write_families(tasks) | {"unknown", ""}
    latest_self_write = ""
    reviews_done: list[str] = []
    for t in tasks:
        raw_brief = t.get("brief_json")
        if not isinstance(raw_brief, (str, bytes, bytearray)):
            continue
        try:
            brief = TaskBrief.model_validate_json(raw_brief)
        except (ValidationError, TypeError, ValueError):
            continue
        is_review = (
            str(t.get("role")) == TaskRole.VERIFY_REVIEW.value
            and brief.review_target in _REVIEW_PENDING_TARGETS
        )
        # `findings_logged` is a completed review outcome, but never a completed write outcome.
        completed_states = _COMPLETED_REVIEW_STATES if is_review else _COMPLETED_STATES
        if str(t.get("state")) not in completed_states:
            continue
        if str(t.get("agent_id")) == "native:self" and brief.access == AccessMode.WRITE:
            done_at = _result_completed_at(t) or str(t.get("updated_at") or "")
            latest_self_write = max(latest_self_write, done_at)
        elif (
            is_review
            and str(t.get("family") or "").strip().casefold() not in excluded
        ):
            reviews_done.append(_result_completed_at(t) or str(t.get("updated_at") or ""))
    if not latest_self_write:
        return None
    if any(done_at > latest_self_write for done_at in reviews_done):
        return None
    return "workspace_diff"



def _dep_is_write(dep: dict[str, Any]) -> bool:
    access = str(dep.get("access") or "").strip().lower()
    if access in (AccessMode.WRITE.value, AccessMode.READ_ONLY.value):
        return access == AccessMode.WRITE.value
    try:
        return TaskBrief.model_validate_json(dep["brief_json"]).access == AccessMode.WRITE
    except Exception:
        return False


def _task_dependency_ids(task: dict[str, Any]) -> list[str] | None:
    """Parse a task's direct dependency IDs, or None when the metadata is corrupted (fail closed)."""
    if "depends_on_json" not in task and task.get("state") == TaskState.ACCEPTED.value:
        return []
    raw_deps = task.get("depends_on_json")
    try:
        deps = json.loads(raw_deps) if isinstance(raw_deps, str) else None
    except (TypeError, ValueError):
        return None
    if not isinstance(deps, list) or not all(isinstance(dep_id, str) for dep_id in deps):
        return None
    return deps


def _compute_ready_tasks(tasks: list[dict[str, Any]]) -> list[str]:
    """Return IDs of PREPARED tasks whose ALL transitive dependencies are satisfied.

    Matches `Ledger.get_unmet_dependencies`: `A (prepared) -> B (accepted) -> C (prepared)` must return
    only `['A']`, never `['A', 'C']`, because reopening `A` blocks `C` even though its direct parent
    `B` is still accepted. Write ancestors additionally need `integrated=1`.
    """
    by_id = {str(t["task_id"]): t for t in tasks}
    parsed: dict[str, list[str] | None] = {
        str(t["task_id"]): _task_dependency_ids(t) for t in tasks
    }

    def _transitive_ancestors(task_id: str) -> set[str] | None:
        direct = parsed.get(task_id)
        if direct is None:
            return None
        ancestors: set[str] = set()
        stack = list(direct)
        while stack:
            dep_id = stack.pop()
            if dep_id in ancestors:
                continue
            ancestors.add(dep_id)
            if dep_id not in by_id:
                continue  # missing ancestor is reported as unmet by the readiness predicate
            grandparents = parsed.get(dep_id)
            if grandparents is None:
                return None  # corrupted ancestor metadata -> never ready
            stack.extend(grandparents)
        return ancestors

    ready: list[str] = []
    for t in tasks:
        if t.get("state") != TaskState.PREPARED.value:
            continue
        task_id = str(t["task_id"])
        ancestors = _transitive_ancestors(task_id)
        if ancestors is None:
            # Fail closed: corrupted/empty/non-list/non-string dependency metadata never yields readiness.
            continue
        if all(
            (dep := by_id.get(dep_id)) is not None
            and dep.get("state") == TaskState.ACCEPTED.value
            and (not _dep_is_write(dep) or bool(dep.get("integrated")))
            for dep_id in ancestors
        ):
            ready.append(task_id)
    return ready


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


# Keys `cap_mcp_json` may shed entirely before it ever trims `pending_human_decisions`.
_STATUS_SHEDDABLE_KEYS: frozenset[str] = frozenset(
    {"assumptions", "tasks", "ready_tasks", "review_pending", "active_breakers"}
)


def _fit_first_pending_decision(payload: dict[str, Any], *, max_bytes: int = MCP_MAX_BYTES) -> None:
    """Guarantee `pending_human_decisions[0]` survives `cap_mcp_json` byte trimming.

    JSON-escaped previews serialize far larger than their UTF-8 text, and the cap sheds decisions
    before metadata such as `mission_ref`. Measure the untrimmable shell (identity, reason,
    options, refs) plus the first door with a trim-metadata margin; only if that is still
    oversized, drop previews in priority order: questions, scope, then detail (binary-searched).
    """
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


@mcp.tool()
def oh_bros_status(run_id: str | None = None) -> str:
    """Return a compact ledger digest (<=4 KiB) of tasks, integration state, open questions, and breakers."""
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

    run_row = ledger.get_run(run_id)
    if run_row is None:
        return _err(f"Run '{run_id}' not found.")

    tasks = ledger.list_tasks(run_id)
    run_dir = paths.runs_dir / run_id
    # Strictly read-only: viewing status must never mutate the runtime checkpoint or authorize apply.
    runtime_checkpoint = load_runtime_checkpoint_readonly(run_dir)
    decisions = build_human_decisions_projection(
        run=run_row,
        tasks=tasks,
        runtime_checkpoint=runtime_checkpoint,
    )
    breakers = [b.model_dump() for b in ledger.list_breakers() if b.state.value != "closed"]
    status_policy, _, _ = load_routing_policy_safe(paths)
    status_root = _resolve_run_project_root(run_row)
    status_contract = load_project_contract(status_root) if status_root is not None else ProjectContract()
    review_convergence = _evaluate_run_review_convergence(run_id, ledger, status_contract)
    risk_meta_map = build_run_task_risk_meta(
        tasks,
        ledger=ledger,
        project_root=status_root,
        contract=status_contract,
        min_lane=status_policy.min_lane,
        run_dir=run_dir,
    )
    mission_path = update_mission_file(
        run_dir,
        run=run_row,
        tasks=tasks,
        breakers=breakers,
        task_risk_meta=risk_meta_map,
        # Explicit (possibly None) so MISSION.md rendering never re-reads the checkpoint and
        # races the one-shot read above.
        runtime_checkpoint=runtime_checkpoint,
    )

    compact_tasks = []
    for t in tasks:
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
            try:
                res = json.loads(t["result_json"])
                obs = res.get("observed", {})
                entry["refs"] = {
                    "report": obs.get("report_artifact_ref"),
                    "diff": obs.get("diff_artifact_ref"),
                }
                if obs.get("test_tampering_detected"):
                    entry["test_tampering"] = obs.get("tampered_files", [])
                if obs.get("reverted_violations"):
                    entry["reverted"] = obs["reverted_violations"][:5]
                if res.get("claimed", {}).get("open_questions"):
                    questions, _ = split_open_questions(res["claimed"]["open_questions"])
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
                claimed_status = str(res.get("claimed", {}).get("status") or "")[:24]
                if claimed_status not in ("done", "unknown", ""):
                    entry["cs"] = claimed_status
            except Exception:
                pass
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
        "ready_tasks": _compute_ready_tasks(tasks),
    }
    pending_review = _review_pending(tasks)
    if pending_review:
        payload["review_pending"] = pending_review
    payload["pending_human_decisions"] = [
        _bound_decision_questions(item)
        for item in decisions["pending_human_decisions"]
        if isinstance(item, dict)
    ]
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
    payload["active_breakers"] = [
        {"key": b["key"], "state": b["state"], "kind": b["failure_kind"]}
        for b in breakers
    ]
    if review_convergence.round_count > 0 and review_convergence.should_halt:
        payload["review_convergence"] = {
            "should_halt": True,
            "trigger": review_convergence.trigger,
            "round_count": review_convergence.round_count,
            "round_limit": review_convergence.round_limit,
            "oscillating_files": review_convergence.oscillating_files[:4],
        }
    _fit_first_pending_decision(payload)
    return cap_mcp_json(payload)


# ─────────────────────────────────────────────────────────────────────────────
# 4. oh_bros_decide
# ─────────────────────────────────────────────────────────────────────────────


def _previous_failure_kind(task_row: dict[str, Any]) -> str:
    try:
        res = json.loads(task_row.get("result_json") or "{}")
        return str(res.get("observed", {}).get("failure_kind") or FailureKind.NONE.value)
    except (ValueError, TypeError, AttributeError, RecursionError):
        return FailureKind.NONE.value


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
    return {
        "previous_mode": str(budget_dict.get("mode") or ""),
        "used_raw_calls": used_raw_calls,
        "used_work_units": round(_nonneg_int("work_quarters") / 4, 2),
        "previous_step_limit": _nonneg_int("step_limit"),
        "previous_raw_limit": previous_raw_limit,
        "abort_reason": str(
            budget_dict.get("abort_reason") or failure_detail or "tool_call_budget_exceeded"
        )[:200],
        "suggested_max_tool_calls": suggested,
    }


def _spec_view(brief: TaskBrief) -> dict[str, Any]:
    """The contract a worker is judged against (handoff/session/routing bookkeeping deliberately excluded)."""
    view = brief.model_dump(
        mode="json",
        include={
            "goal", "acceptance_criteria", "non_goals", "access", "write_scope", "frozen_paths",
            "files", "max_changed_lines", "max_changed_files", "max_inner_heal",
            "allow_dependency_changes", "depends_on", "role", "review_target",
            "task_profile", "requires_shell", "competing_group", "review_paths",
            "safety_override_reason",
        },
    )
    # `kind` is optional P0 metadata: a caller that omits it must keep the pre-P0 idempotency view, so
    # an absent (`None`) kind is stripped instead of serialized. Explicit non-None kinds stay visible
    # and therefore still participate in reroute spec-change detection.
    view["acceptance_criteria"] = [
        {key: value for key, value in criterion.items() if not (key == "kind" and value is None)}
        for criterion in view.get("acceptance_criteria") or []
    ]
    return view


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


def _discard_handoff(handoff: Any) -> None:
    """Remove un-published handoff artifacts produced by a request that lost the revision CAS."""
    for raw in (getattr(handoff, "handoff_doc_path", None), getattr(handoff, "carry_patch_path", None)):
        if not raw:
            continue
        try:
            Path(raw).unlink(missing_ok=True)
        except OSError:
            pass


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


def _is_handoff_artifact_ref(raw: Any) -> bool:
    """True when `raw` points at a generated `handoffs/` artifact (not an operator-supplied ref)."""
    text = str(raw or "").strip().replace("\\", "/")
    segments = [segment for segment in text.split("/") if segment]
    return len(segments) >= 2 and any(segment.casefold() == "handoffs" for segment in segments[:-1])


def _replace_handoff_background(background: str, summary: str) -> str:
    """Keep prior context but replace any previous compact `[Handoff ...]` block with the latest one."""
    blocks = [
        block.strip()
        for block in re.split(r"\n\s*\n", background.strip())
        if block.strip()
    ]
    kept = [
        block
        for block in blocks
        if not block.casefold().startswith(("[handoff", "[reroute handoff"))
    ]
    latest = summary.strip()
    if latest:
        kept.append(latest)
    return "\n\n".join(kept)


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
    safe_token = re.sub(r"[^A-Za-z0-9_-]", "", token)[:32] or uuid.uuid4().hex[:8]
    patch_path = paths.runs_dir / run_id / "handoffs" / f"{task_id}-a{attempt}-{safe_token}-carry.patch"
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


@mcp.tool()
@_serialize_task_mutation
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
) -> str:
    """Record an orchestrator decision (`accept` | `continue` | `reroute` | `cancel` |
    `acknowledge_findings` | `supersede`) with revision CAS.
    - `accept`: releases write-scope lease and automatically drains topological integration merges!
    - `continue`: resumes same `(session_id, cwd)` on next `oh-bros exec <task_id>`; pass
      `expand_write_scope=[...]` to extend a write task's scope through the same path/glob, parallel
      lease, and S1-S7 triage gates as `prepare` (upward-only risk ratchet; CRITICAL requires reroute).
    - `reroute`: picks the next eligible agent/channel and generates a compact handoff (`clean_base` default,
      or `carry_diff`). Channel outages (quota/auth/rate) swap to another healthy channel at the SAME tier;
      quality rework (`rework_reason` or `escalate_tier=true`) escalates `fast -> workhorse -> flagship`.
    - `acknowledge_findings`: terminal `findings_logged` outcome for a completed review/explore task.
    - `supersede`: terminal `superseded` outcome for a replaced task.
    - `cancel`: terminal cancellation; accepts `failure_attribution="hang"` to record a liveness strike.
    Tool-budget overrides (`continue`/`reroute` only): `max_tool_calls` pins the next attempt's budget
    (`0` disables the guard), `reset_max_tool_calls=True` clears the explicit pin (back to inherited),
    and `timeout_s` / `tool_idle_timeout_s` / `reasoning_timeout_s` override the attempt timeouts.
    Budget-only changes are NOT a spec revision: a pure tool-budget abort is recorded as
    `FailureKind.TIMEOUT` (`_NON_ROOT_CAUSE_KINDS`, so it never trips `same_root_cause_x2`), while after
    `same_root_cause_x2` (two identical deterministic failures) a budget-only `reroute` stays blocked
    until the caller also passes `rework_reason`, escalates the tier, or changes the spec/scope.
    When the previous attempt hit its tool budget, the response carries a read-only `tool_budget_hint`
    (`suggested_max_tool_calls`); it never mutates the brief unless `max_tool_calls` was passed explicitly.
    Hard gates (bypassable ONLY with an audited `override_reason`): `accept` requires green observed evidence;
    at most 2 `continue`s per task (`max_continues_reached`); after the same deterministic failure twice
    (`same_root_cause_x2`) `continue` and a verbatim same-tier `reroute` are blocked (use `rework_reason`/tier
    escalation, change the spec, or cancel).
    `adjudicate_findings` records review findings (`finding_key`, `disposition`, `rationale`, optional
    `severity`/`decided_by`) atomically after the decision commits.
    """
    guard_err = _check_recursion_guard()
    if guard_err:
        return _err(guard_err)
    _invalidate_quick_discovery_cache()

    paths = resolve_paths()
    try:
        run_id = _validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return _err(str(exc))
    dec_kind, dec_err = _parse_enum(DecisionKind, decision, "decision")
    if dec_err:
        return _err(dec_err)
    budget_requested = (
        max_tool_calls is not None
        or timeout_s is not None
        or tool_idle_timeout_s is not None
        or reasoning_timeout_s is not None
        or bool(reset_max_tool_calls)
    )
    if budget_requested and dec_kind not in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
        return _err(
            "max_tool_calls/reset_max_tool_calls/timeout overrides are only allowed with "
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
    new_model: str | None = None
    new_effort: str | None = None
    new_meta: dict[str, Any] = {}
    handoff_ref: str | None = None
    handoff: Any = None
    handoff_unique = False
    escalated_from: str | None = None
    diversity_warning: str | None = None
    explicit_override = str(override_reason or "").strip()
    expanded_scope: list[str] = []
    expand_added: list[str] = []
    expand_old_risk: RiskLevel | None = None
    expand_risk: RiskLevel | None = None
    expand_signals: list[Any] = []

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
            contract = _load_project_contract_cached(contract_root)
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
                triage = triage_task_brief(
                    candidate_brief, project_root=triage_root, contract=contract
                )
                expand_old_risk = eff_risk
                expanded_risk = triage.risk_static
                if _RISK_RANK[expanded_risk] > _RISK_RANK[eff_risk]:
                    eff_risk = expanded_risk
                expand_risk = eff_risk
                expand_signals = list(triage.signals)
            else:
                expand_risk = eff_risk
        if eff_risk == RiskLevel.CRITICAL:
            cur_agent_id = str(task_row.get("agent_id") or "")
            discovered_agents = DiscoveryEngine(ledger, paths=paths).discover(mode="quick")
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
            resolved_effort, effort_ok = resolve_effort_for_option(
                allowed_efforts, "xhigh", "xhigh", native_exempt=False
            )
            if (
                not effort_ok
                or not resolved_effort
                or EFFORT_RANK.get(resolved_effort, -1) < EFFORT_RANK["xhigh"]
            ):
                return _err(
                    f"Task '{task_id}' ratcheted to RiskLevel.CRITICAL (requires flagship + xhigh), "
                    f"but current model '{cur_opt.slug}' cannot run at 'xhigh'; "
                    "use decision='reroute'."
                )
            new_effort = resolved_effort
            brief.effort = new_effort
        brief.session_mode = "resume"
        brief.resume_session_id = task_row.get("session_id")
        if feedback:
            brief.extra_instructions = f"{brief.extra_instructions}\n\n[Feedback]\n{feedback}".strip()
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
        discovery = DiscoveryEngine(ledger, paths=paths)
        router = Router(ledger, paths=paths)
        agents = discovery.discover(mode="quick")

        prev_kind = _previous_failure_kind(task_row)
        channel_failure = prev_kind in _CHANNEL_FAILURES
        timeout_failure = prev_kind in _TIMEOUT_FAILURES
        infra_failure = prev_kind in _INFRA_FAILURES
        is_review = brief.role == TaskRole.VERIFY_REVIEW
        prev_family = str(task_row["family"])
        caller_excluded = set(brief.exclude_families)

        verified_auto_bytes: bytes | None = None
        norm_handoff = str(handoff_mode or "clean_base").strip().lower()
        safe_handoff_mode: Literal["clean_base", "carry_diff"]
        if norm_handoff == "auto":
            safe_handoff_mode, _auto_diff_path, verified_auto_bytes = _resolve_auto_handoff_bytes(
                task_row, paths=paths
            )
        elif norm_handoff == "carry_diff":
            safe_handoff_mode = "carry_diff"
        else:
            safe_handoff_mode = "clean_base"
        token = uuid.uuid4().hex[:8]
        handoff_kwargs = _supported_kwargs(build_reroute_handoff, unique_token=token)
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
        prepared_patch: Path | None = None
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
            if prepared_patch is None:
                final_handoff_mode = "clean_base"
        precomputed_kwargs: dict[str, Any] = {}
        if final_handoff_mode == "carry_diff" and prepared_patch is not None:
            precomputed_kwargs["precomputed_carry_patch_path"] = prepared_patch
        try:
            handoff = build_reroute_handoff(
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
            return _err(f"Failed to build reroute handoff: {exc}")
        if final_handoff_mode == "carry_diff":
            if prepared_patch is not None and (norm_handoff == "auto" or not handoff.carry_patch_path):
                # `auto` MUST publish the single-FD verified bytes; never trust the builder's own
                # worktree re-export (which could observe a post-verification disk swap).
                handoff.carry_patch_path = str(prepared_patch)
            elif not handoff.carry_patch_path:
                # The builder could not attach the preflight patch (e.g. worktree raced away). Rebuild
                # a truthful clean-base handoff instead of returning carry_diff text with no patch.
                final_handoff_mode = "clean_base"
                try:
                    handoff = build_reroute_handoff(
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
        brief.carried_author_families = (
            extract_task_author_families(task_row) if safe_handoff_mode == "carry_diff" else []
        )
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
        if rework_reason.strip():
            brief.extra_instructions = f"{brief.extra_instructions}\n\n[Rework Reason]\n{rework_reason.strip()}".strip()

        # Family diversity: quality reroutes (and non-timeout reviews) avoid the failed family; channel outages on
        # non-review roles may stay in-family on another healthy channel / agent; timeout/liveness interruptions
        # NEVER permanently exclude the previous family from `brief.exclude_families`.
        if (
            brief.agent == "auto"
            and not timeout_failure
            and (is_review or not channel_failure)
            and prev_family not in brief.exclude_families
        ):
            brief.exclude_families.append(prev_family)
        brief.background = _replace_handoff_background(brief.background, handoff.handoff_summary)
        brief.upstream_refs = [
            ref for ref in brief.upstream_refs if not _is_handoff_artifact_ref(ref)
        ]
        brief.upstream_refs.append(handoff_ref)

        effective_reroute_risk = RiskLevel(
            ledger.get_effective_risk(task_id, default_risk=brief.risk.value)
        )
        reroute_brief = brief.model_copy(update={"risk": effective_reroute_risk})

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
            if prev_family and prev_family not in route_brief.exclude_families:
                probe_brief = route_brief.model_copy(
                    update={"exclude_families": [*route_brief.exclude_families, prev_family]}
                )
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
                        if handoff_unique:
                            _discard_handoff(handoff)
                        return _err(
                            f"No healthy candidate at tier '{orig_tier}' after {prev_kind}; "
                            "pass escalate_tier=True to upgrade."
                        )
                    if sel_family == prev_family:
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
        else:
            routed = router.route(reroute_brief, agents)
        if routed.selected_agent is not None and brief.agent == "auto" and channel_failure and not is_review:
            meta_try = _route_meta(routed)
            same_agent = routed.selected_agent.agent_id == str(task_row["agent_id"])
            prev_channel = task_row.get("provider_channel")
            same_channel = prev_channel is None or meta_try["channel"] in (None, prev_channel)
            if same_agent and same_channel:
                # Re-dispatching to the identical failed bucket is pointless -> diversify by family.
                if prev_family not in brief.exclude_families:
                    brief.exclude_families.append(prev_family)
                routed = router.route(brief.model_copy(update={"risk": effective_reroute_risk}), agents)

        if routed.selected_agent is not None and brief.agent == "auto":
            sel_family = _route_meta(routed)["family"] or routed.selected_agent.family
            # Review independence is a HARD rule; caller-supplied exclusions are hard for every role.
            # The failed family we appended ourselves is only a diversity preference for non-review roles.
            if (is_review and (sel_family == "unknown" or sel_family in brief.exclude_families)) or (
                sel_family in caller_excluded
            ):
                if handoff_unique:
                    _discard_handoff(handoff)
                return _err(
                    f"No independent agent available for reroute (selected family '{sel_family}' is excluded).",
                    exclude_families=brief.exclude_families[:6],
                )
        if routed.selected_agent is None:
            if handoff_unique:
                _discard_handoff(handoff)
            return _err(routed.degraded_reason or "No alternate agent available for reroute.")
        new_meta = _route_meta(routed)
        if effective_reroute_risk == RiskLevel.CRITICAL or brief.risk == RiskLevel.CRITICAL:
            sel_tier = _normalize_tier(new_meta.get("tier"))
            sel_effort = str(routed.selected_effort or "").strip().lower()
            if sel_tier != ModelTier.FLAGSHIP.value or EFFORT_RANK.get(sel_effort, -1) < EFFORT_RANK["xhigh"]:
                if handoff_unique:
                    _discard_handoff(handoff)
                return _err(
                    f"RiskLevel.CRITICAL requires flagship + >=xhigh "
                    f"(routed tier={sel_tier!r}, effort={sel_effort!r})."
                )
        new_brief = brief
        new_agent_id = routed.selected_agent.agent_id
        new_family = new_meta["family"] or routed.selected_agent.family
        new_model = routed.selected_model
        new_effort = routed.selected_effort

    if new_brief is not None and dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE):
        # Apply the P5 tool-budget overrides to the persisted brief. These fields are deliberately
        # OUTSIDE `_spec_view()`: a budget-only reroute is not a revised spec attempt.
        budget_update: dict[str, Any] = {}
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

    extra_kwargs: dict[str, Any] = {}
    if dec_kind == DecisionKind.REROUTE:
        clear_session = (
            new_meta.get("channel") != task_row.get("provider_channel")
            or new_agent_id != task_row.get("agent_id")
        )
        extra_kwargs = _supported_kwargs(
            ledger.record_decision,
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
        contract = load_project_contract(Path(run_row["project_root"]))
        extra_kwargs.update(
            _supported_kwargs(
                ledger.record_decision,
                regression_test_paths=list(contract.verification.regression_test_paths),
            )
        )
    if dec_kind == DecisionKind.CONTINUE and expand_added:
        extra_kwargs.update(_supported_kwargs(ledger.record_decision, spec_changed=True))
    if explicit_override:
        extra_kwargs.update(_supported_kwargs(ledger.record_decision, override_reason=explicit_override))

    # Resolve the liveness breaker key BEFORE committing the decision: a post-commit agent-record
    # read/deserialization error must never leave a committed cancel without its liveness strike.
    hang_strike_lkey: str | None = None
    if dec_kind == DecisionKind.CANCEL and str(failure_attribution or "").strip().casefold() == "hang":
        agent_id = str(task_row.get("agent_id") or "")
        agent_record = ledger.get_agent_record(agent_id) if agent_id else None
        model = task_row.get("model")
        version: str | None = None
        if agent_record is not None:
            version = agent_record.version
            model = model or agent_record.default_model
        hang_strike_lkey = liveness_breaker_key(agent_id, version, model, task_row.get("effort"))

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
            **extra_kwargs,
        )
    except (ConflictError, KeyError, ValueError) as exc:
        if handoff is not None and handoff_unique:
            _discard_handoff(handoff)
        return _err(str(exc))
    _invalidate_quick_discovery_cache()

    adjudications_recorded = 0
    if normalized_adjudications:
        try:
            for item in normalized_adjudications:
                ledger.record_finding_adjudication(
                    run_id,
                    finding_key=item["finding_key"],
                    disposition=item["disposition"],
                    rationale=item["rationale"],
                    severity=item["severity"],
                    decided_by=item["decided_by"],
                )
                adjudications_recorded += 1
        except (KeyError, ValueError, sqlite3.Error) as exc:
            return _err(
                "finding_adjudication_failed",
                detail=str(exc)[:400],
                decision_committed=True,
                task_id=task_id,
                state=updated["state"],
                revision=updated["revision"],
                adjudications_recorded=adjudications_recorded,
            )
        _clear_prepare_caches()

    if hang_strike_lkey is not None:
        CircuitBreakerManager(ledger).record_liveness_strike(
            hang_strike_lkey,
            task_id,
            failure_kind=FailureKind.IDLE_TIMEOUT,
            reason="Explicit cancel with failure_attribution='hang'.",
        )

    if dec_kind == DecisionKind.CONTINUE and expand_added and expand_signals:
        running_risk = expand_old_risk or RiskLevel(brief.risk.value)
        for signal in sorted(
            expand_signals,
            key=lambda item: _RISK_RANK[item.risk],
            reverse=True,
        ):
            if _RISK_RANK[signal.risk] <= _RISK_RANK[running_risk]:
                continue
            try:
                ledger.append_risk_ratchet(
                    run_id,
                    task_id,
                    signal.signal_id,
                    running_risk.value,
                    signal.risk.value,
                    signal.evidence,
                    signal.reason,
                )
            except (KeyError, TypeError, ValueError, sqlite3.Error) as exc:
                return _err(
                    "risk_ratchet_failed",
                    detail=str(exc)[:400],
                    decision_committed=True,
                    task_id=task_id,
                    state=updated["state"],
                    revision=updated["revision"],
                )
            if _RISK_RANK[signal.risk] > _RISK_RANK[running_risk]:
                running_risk = signal.risk

    if dec_kind in (DecisionKind.ACKNOWLEDGE_FINDINGS, DecisionKind.SUPERSEDE):
        try:
            run_after = ledger.get_run(run_id) or run_row
            if run_after is not None:
                update_mission_file(
                    paths.runs_dir / run_id,
                    run=run_after,
                    tasks=ledger.list_tasks(run_id),
                    breakers=[b.model_dump() for b in ledger.list_breakers()],
                )
        except (OSError, KeyError, TypeError, ValueError):
            pass

    integration_info: dict[str, Any] | None = None
    if dec_kind == DecisionKind.ACCEPT:
        try:
            int_res = integrate_accepted_tasks(
                run_id,
                ledger=ledger,
                paths=paths,
                defer_verification=defer_integration_verify,
                **_supported_kwargs(integrate_accepted_tasks, verify_scope=norm_verify_scope),
            )
        except Exception as exc:  # decision already committed; never trigger CAS retries
            payload = {
                "ok": True,
                "task_id": task_id,
                "decision": "accept",
                "state": updated["state"],
                "revision": updated["revision"],
                "ready_tasks": _compute_ready_tasks(ledger.list_tasks(run_id)),
                "integration_error": str(exc)[:600],
            }
            if adjudications_recorded:
                payload["adjudications_recorded"] = adjudications_recorded
            return cap_mcp_json(payload)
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
                        _evaluate_release_gate(run_after, paths.runs_dir / run_id, ledger)["proof_ok"]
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
        "ready_tasks": _compute_ready_tasks(ledger.list_tasks(run_id)),
    }
    if adjudications_recorded:
        response["adjudications_recorded"] = adjudications_recorded
    tool_budget_hint = _decision_tool_budget_hint(task_row)
    if tool_budget_hint is not None:
        response["tool_budget_hint"] = tool_budget_hint
    if dec_kind in (DecisionKind.CONTINUE, DecisionKind.REROUTE) and updated["agent_id"].startswith("native:"):
        if updated["agent_id"] == "native:self" and brief.access == AccessMode.WRITE:
            meta = paths.runs_dir / run_id / "tasks" / task_id / "native_workspace.json"
            if (dec_kind == DecisionKind.REROUTE or updated.get("prompt_path") != str(meta)
                    or not meta.is_file() or not updated.get("worktree_path") or not Path(updated["worktree_path"]).is_dir()):
                if run_row is None:
                    return _err(f"Run '{run_id}' not found", task_id=task_id, revision=updated["revision"])
                try:
                    updated = prepare_native_write_workspace(updated, run_row, brief, ledger=ledger, paths=paths)
                except (sqlite3.Error, ValueError, OSError, RuntimeError, SubprocessError) as exc:
                    return _err(f"Native workspace preparation failed: {exc}", task_id=task_id, revision=updated["revision"])
        response.update(_dispatch_fields(updated))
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
    return cap_mcp_json(response)


# ─────────────────────────────────────────────────────────────────────────────
# 5. oh_bros_artifact
# ─────────────────────────────────────────────────────────────────────────────


def _is_sensitive_artifact(target: Path) -> bool:
    name = target.name.lower()
    if name in _SENSITIVE_NAMES or name.endswith(_SENSITIVE_SUFFIXES):
        return True
    return "overlay" in name and name.endswith((".yml", ".yaml"))


_SECRET_SNAPSHOT_DIRS = ("baseline_snapshot", "rollback_backup")


def _is_secret_bearing_artifact(target: Path, runs_root: Path) -> bool:
    """Project-copy directories may hold raw user files; `.env*`/`.envrc` are never readable anywhere."""
    if target.name.lower().startswith(".env"):
        return True
    try:
        parts = [p.lower() for p in target.relative_to(runs_root).parts]
    except ValueError:
        return True
    # `.baseline_snapshot.<pid>.<rand>.tmp` staging dirs are covered too.
    return any(
        part == d or (part.startswith(f".{d}.") and part.endswith(".tmp"))
        for part in parts
        for d in _SECRET_SNAPSHOT_DIRS
    )


@mcp.tool()
def oh_bros_artifact(
    ref: str,
    offset: int = 0,
    limit: int = 12_000,
) -> str:
    """Paginate an artifact file (`report.md`, `diff.patch`, `blind-*.md`, `MISSION.md`, `_roster_full.json`)
    within the 16 KiB artifact envelope. Only files under the Oh-Bros runs directory are readable
    (ledger DB / overlays are blocked). The default 12 KB page fits most reports in one host turn.
    """
    paths = resolve_paths()
    denied = "Access denied: artifact path must reside inside the Oh-Bros runs directory."
    try:
        target = Path(str(ref)).expanduser().resolve()
        runs_root = paths.runs_dir.resolve()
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

    try:
        safe_offset = int(offset)
        safe_limit = int(limit)
    except (TypeError, ValueError):
        return _err("offset and limit must be integers.")
    slice_kwargs = _supported_kwargs(read_artifact_slice, max_json_bytes=ARTIFACT_MAX_BYTES)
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
    return cap_mcp_json(payload, max_bytes=ARTIFACT_MAX_BYTES)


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
        try:
            is_p4, _, _ = detect_p4_repo(project_root)
        except Exception:
            is_p4 = False
        if not is_p4:
            info["git"] = "not a git repository (unverified)"
            return info
        info["vcs"] = "p4"
        claimed_rels = [_claimed_rel_path(project_root, item) for item in claimed]
        try:
            opened, opened_ok = list_p4_opened(project_root)
            inspected = inspect_p4_concrete_paths(project_root, claimed_rels) if claimed_rels else {}
            diffs = diff_p4_files(project_root, claimed_rels, force_unopened=True) if claimed_rels else {}
        except Exception:
            info["p4_verified"] = []
            info["unverified"] = claimed[:20]
            return info
        opened_rels = {
            os.path.normcase((entry.rel_path or "").replace("\\", "/"))
            for entry in opened
            if entry.rel_path
        }
        verified: list[str] = []
        for original, rel in zip(claimed, claimed_rels, strict=False):
            key = os.path.normcase(rel)
            rec = inspected.get(rel) or next(
                (value for name, value in inspected.items() if os.path.normcase(name) == key),
                {},
            )
            diff_item = diffs.get(rel)
            if diff_item is None:
                diff_item = next(
                    (value for name, value in diffs.items() if os.path.normcase(name) == key),
                    None,
                )
            blob, is_binary = diff_item if diff_item is not None else ("", False)
            if (
                (opened_ok and key in opened_rels)
                or bool(rec.get("action") or rec.get("depotFile") or rec.get("haveRev"))
                or bool(blob.strip())
                or is_binary
            ):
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


@mcp.tool()
@_serialize_task_mutation
def oh_bros_report_submit(
    run_id: str,
    task_id: str,
    raw_report: str,
    files_touched: list[str] | None = None,
    duration_s: float = 0.0,
    succeeded: bool = True,
) -> str:
    """Submit results from a native Antigravity subagent (`native:research|browser|self`) into the
    unified SQLite ledger, telemetry scorecards, and MISSION.md view. Accepts PREPARED or RUNNING native tasks.
    """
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
    if not str(task_row["agent_id"]).startswith("native:"):
        return _err(
            f"Task '{task_id}' is routed to CLI agent '{task_row['agent_id']}'; only native subagent tasks accept "
            "oh_bros_report_submit (CLI results are observed by `oh-bros exec`)."
        )
    if task_row["state"] not in (TaskState.PREPARED.value, TaskState.RUNNING.value):
        return _err(
            f"Task '{task_id}' is in state '{task_row['state']}'; only prepared or running native tasks accept reports."
        )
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
    touched = [str(f) for f in (files_touched or [])]

    self_edit: dict[str, Any] | None = None
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except ValidationError as exc:
        return _err(f"Invalid stored brief: {exc}")

    unmet = ledger.get_unmet_dependencies(task_id)
    if unmet:
        return _err(
            f"Task '{task_id}' has unmet dependencies: {unmet}",
            task_id=task_id,
            state=task_row["state"],
            revision=task_row["revision"],
        )

    pre_submit_seq: int | None = None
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
        cwd=str(run_row["project_root"]),
        exit_code=0 if succeeded else 1,
        duration_s=round(duration, 2),
        failure_kind=FailureKind.NONE if succeeded else FailureKind.CRASH,
        diff_files=[] if brief.access == AccessMode.READ_ONLY else touched,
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

    if brief.role == TaskRole.VERIFY_REVIEW:
        review_meta: dict[str, str] = {}
        if brief.exclude_families and str(task_row["family"]).casefold() in {"", "unknown", *(s.casefold() for s in brief.exclude_families)}:
            observed.review_independence = "degraded"
        if brief.review_target:
            reviews_dir = (run_dir / "reviews").resolve()
            pack_ref: Path | None = None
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
        diff_truncated = (
            str(review_meta.get("diff_truncated") or review_meta.get("truncated") or "").strip().lower() == "true"
        )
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
        review_ev = evaluate_review_evidence(
            raw_report,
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
            receipts = replay_cited_frozen_checks(
                run_id=run_id,
                review_target=brief.review_target,
                review_text=raw_report,
                findings=claimed.findings,
                review_verdict=observed.review_verdict,
                review_meta=review_meta,
                ledger=ledger,
                paths=paths,
                project_root=Path(str(run_row["project_root"])),
                review_paths=brief.review_paths or None,
            )
            observed.replay_receipts = receipts
            if brief.review_target == "workspace_diff" and observed.review_verdict == "pass":
                if any(receipt.verdict == "contradicted" for receipt in receipts):
                    observed.review_verdict = "fail"
                elif any(receipt.verdict == "inconclusive" for receipt in receipts):
                    observed.review_verdict = "unverified"

    if state == TaskState.SUCCEEDED and claimed.status == "needs_decision":
        # Native ambiguity must block an accidental `accept` exactly like a CLI worker's needs_decision.
        state = TaskState.NEEDS_DECISION
    summary = " ".join((claimed.summary or "").split())[:150]
    cs_part = f" cs={claimed.status}" if claimed.status not in ("done", "unknown", "") else ""
    files_count = len(observed.diff_files) + len(observed.untracked_files)
    raw_digest = (
        f"[oh-bros] task={task_id} attempt={attempt_num} agent={observed.agent_id} "
        f"state={state.value} dur={observed.duration_s:.1f}s files={files_count}{cs_part} | {summary}"
    )
    digest = _truncate_utf8(raw_digest, 512)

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
    # Commit FIRST (state + attempt validated atomically in the ledger TX), then publish report.md,
    # so a rejected/late submission never leaves an orphan artifact behind.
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
    phase_timings_persisted = "phase_timings" in submit_kwargs
    try:
        updated = ledger.submit_native_result(result, **submit_kwargs)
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

    report_error: str | None = None
    try:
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
        update_mission_file(
            run_dir,
            run=run_row,
            tasks=submit_tasks,
            breakers=[b.model_dump() for b in ledger.list_breakers()],
            task_risk_meta=submit_risk_meta,
        )
    except OSError:
        pass

    response: dict[str, Any] = {
        "ok": True,
        "task_id": task_id,
        "state": updated["state"],
        "revision": updated["revision"],
        "attempt": updated["attempt"],
        "findings_count": len(claimed.findings),
        "report_ref": str(report_file),
    }
    if report_error:
        response["report_write_error"] = report_error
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


def _release_native_ack_claim(
    ledger: Ledger, *, run_id: str, task_id: str, claimed_row: dict[str, Any]
) -> None:
    """Release a just-acquired native ack lease so a failed post-ack refresh never leaves RUNNING."""
    expected_rev = int(claimed_row["revision"])
    claimed_attempt = int(claimed_row["attempt"])
    slot_id = f"native-{task_id}-{claimed_attempt}"
    now = utc_now_iso()
    with ledger._tx(immediate=True) as conn:
        cur = conn.execute(
            """
            UPDATE tasks
            SET state = ?, revision = revision + 1, updated_at = ?
            WHERE task_id = ? AND run_id = ? AND state = ? AND revision = ? AND attempt = ?
            """,
            (
                TaskState.PREPARED.value,
                now,
                task_id,
                run_id,
                TaskState.RUNNING.value,
                expected_rev,
                claimed_attempt,
            ),
        )
        if cur.rowcount:
            conn.execute(
                "DELETE FROM leases WHERE task_id = ? AND (slot_id = ? OR attempt = ?)",
                (task_id, slot_id, claimed_attempt),
            )
            return
    current = ledger.get_task(task_id)
    if current is not None and str(current["state"]) == TaskState.RUNNING.value:
        try:
            ledger.record_decision(
                run_id=run_id,
                task_id=task_id,
                expected_revision=int(current["revision"]),
                decision=DecisionKind.CANCEL,
                feedback="Cancelled after post-ack native workspace refresh failed",
            )
        except (ConflictError, KeyError, ValueError):
            pass


@mcp.tool()
@_serialize_task_mutation
def oh_bros_native_ack(run_id: str, task_id: str, note: str = "") -> str:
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
    contract = load_project_contract(Path(run_row["project_root"])) if run_row is not None else ProjectContract()
    was_prepared = str(task_row["state"]) == TaskState.PREPARED.value
    brief = _task_brief_or_none(task_row.get("brief_json"))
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
        updated = ledger.ack_native_task(run_id, task_id, max_parallel_writers=contract.verification.max_parallel_writers)
    except (ConflictError, KeyError, ValueError) as exc:
        return _err(str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc))
    newly_claimed = was_prepared and int(updated["attempt"]) > initial_attempt
    if newly_claimed:
        try:
            post_unmet = ledger.get_unmet_dependencies(task_id)
        except sqlite3.Error as exc:
            _release_native_ack_claim(ledger, run_id=run_id, task_id=task_id, claimed_row=updated)
            current = ledger.get_task(task_id) or updated
            return _err(
                f"Failed to verify dependencies after concurrent update: {exc}",
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
            )
        if post_unmet:
            _release_native_ack_claim(ledger, run_id=run_id, task_id=task_id, claimed_row=updated)
            current = ledger.get_task(task_id) or updated
            return _err(
                f"Task '{task_id}' has unmet dependencies after concurrent update: {post_unmet}",
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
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
            _release_native_ack_claim(ledger, run_id=run_id, task_id=task_id, claimed_row=updated)
            current = ledger.get_task(task_id) or updated
            return _err(
                f"Task '{task_id}' has unmet dependencies after concurrent update: {post_unmet_loop}",
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
            )
        if post_err is not None:
            _release_native_ack_claim(ledger, run_id=run_id, task_id=task_id, claimed_row=updated)
            current = ledger.get_task(task_id) or updated
            return _err(
                f"Native workspace refresh failed after concurrent upstream integration: {post_err}",
                task_id=task_id,
                state=current["state"],
                revision=current["revision"],
            )
    payload: dict[str, Any] = {
        "ok": True, "run_id": run_id, "task_id": task_id,
        "state": updated["state"], "revision": updated["revision"], "attempt": updated["attempt"],
    }
    if note:
        payload["note"] = str(note)[:160]
    return cap_mcp_json(payload)


# ─────────────────────────────────────────────────────────────────────────────
# MCP App: `ui://oh-bros/dashboard.html` + `oh_bros_dashboard` entrypoint + 8 app-only `oh_bros_ui_*` tools
# (registered last so the 6 core model tools above keep their order and contracts).
# ─────────────────────────────────────────────────────────────────────────────

from oh_bros.ui.app_tools import register_ui_app  # noqa: E402 - needs the helpers defined above

register_ui_app(mcp)


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
