"""Domain service behind the Oh-Bros MCP App dashboard (read views + guarded UI actions).

Every public function returns a JSON-serializable dict. Mutations reuse the exact ledger / integrator / setup code
paths of the CLI and the core MCP tools. MCP wiring and the recursion guard live in `oh_bros.ui.app_tools`.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import closing, suppress
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from oh_bros import __version__
from oh_bros import audit as audit_module
from oh_bros import setup_cmd, task_ops
from oh_bros.adapters.antigravity import build_antigravity_env
from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS, apply_safe_env_overrides, env_override_has_value, is_auth_env_key, is_identity_env_key
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BreakerState, CredentialStatus, ExecutorKind, FailureKind, HealthLevel, ModelOption, RiskLevel, TaskBrief,
    TaskRole, normalize_task_summary, utc_now_iso,
)
from oh_bros.discovery.credentials import _DEFAULT_IDENTITY_ENV_KEYS, antigravity_adc_enabled, capture_credential_fingerprint
from oh_bros.discovery.engine import (
    DiscoveryEngine, _apply_antigravity_catalog, _configured_env, _credential_paths, inspect_antigravity_auth,
    resolve_host_native_family,
)
from oh_bros.execution.sandbox_policy import (
    SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, VALID_SANDBOX_MODES, get_configured_agent_sandbox_mode,
)
from oh_bros.paths import (
    OhBrosPaths,
    ensure_dirs,
    host_config_lock,
    load_yaml_file,
    resolve_paths,
    resolve_worktree_root,
)
from oh_bros.routing.circuit_breaker import account_breaker_key, channel_breaker_key, mode_breaker_key, model_breaker_key
from oh_bros.routing.lanes import ProcessLane, select_lane
from oh_bros.routing.policy import ROUTING_PRESETS, RoutingPolicy, _PreferencesLoader, load_routing_policy_safe
from oh_bros.routing.router import Router
from oh_bros.runner import _file_mutex
from oh_bros.setup_cmd import _agent_is_usable, run_doctor
from oh_bros.storage.artifacts import (
    is_arena_unblind_artifact, is_secret_bearing_artifact, is_sensitive_artifact, write_bytes_atomic, write_text_atomic,
)
from oh_bros.storage.mission_view import compact_ratchet_events, compute_task_risk_meta
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, normalize_project_root
from oh_bros.storage.live_state import read_live_events, read_live_state
from oh_bros.workspace import integrator
from oh_bros.workspace.integrator import apply_run_to_main, rollback_run
from oh_bros.workspace.isolation import _run_git
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

SNAPSHOT_MAX_BYTES = 256 * 1024
WORKTREE_SUMMARY_CACHE_TTL_S = 30.0
_TIERS = ("flagship", "workhorse", "fast")
_COUNT_STATES = ("running", "queued", "prepared", "succeeded", "accepted", "failed", "needs_decision", "cancelled")
_SETTLED_STATES = frozenset({"accepted", "cancelled"})
_MAX_CONFIG_BYTES = 1 << 20
_MAX_PAGE_BYTES = 128 * 1024
_MACHINE_KEYS = frozenset({"agents", "sandbox", "worktree_root", "host_model_family", "cursor_agent"})
_MACHINE_AGENT_KEYS = frozenset({"binary", "candidates"})
_HOST_FAMILY_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
_PHASE_FLOAT_KEYS = (
    "prepare_s",
    "worktree_s",
    "hydrate_s",
    "baseline_s",
    "spawn_s",
    "ttft_s",
    "agent_exec_s",
    "checks_s",
    "integration_s",
    "total_s",
    "dead_air_s",
)
_PHASE_BOOL_KEYS = ("process_warm_hit", "session_resume_hit", "output_buffered")
_PHASE_STR_KEYS = ("agent_transport", "pool_miss_reason")
_PHASE_STR_MAX_CHARS = 64
_RISK_RANK: dict[RiskLevel, int] = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.CRITICAL: 3,
}
_ROLE_LABEL_ZH = {
    "explore": "代码调研",
    "design": "方案设计",
    "implement": "代码实现",
    "verify_review": "独立评审",
    "verify_ui": "界面验证",
}
_SUMMARY_ROLE_FALLBACK_ZH = "任务执行"
_MD_LEADING_RE = re.compile(r"^(?:(?:#{1,6}|\*|-|\+|>|\d+[.)])\s*)+")
# Interactive CLI login allowlist: official commands only, keyed by adapter.
_LOGIN_ARGV: dict[str, tuple[list[str], str]] = {
    "claude-code": (["auth", "login"], "claude auth login"),
    "codex": (["login"], "codex login"),
    "kimi-code": (["login"], "kimi login"),
    "omp": (["login"], "omp login"),
    "antigravity": (["login"], "agy login"),
    "cursor-agent": (["login"], "cursor-agent login"),
}
_NPM_LOGIN_ENTRIES = {
    "codex": {"@openai/codex/bin/codex.js", "codex/bin/codex.js"},
    "claude-code": {"@anthropic-ai/claude-code/cli.js", "claude-code/cli.js"},
    "kimi-code": {"kimi/bin/kimi.js"},
}
_TRUSTED_SHIM_SOURCES = frozenset({"path", "localappdata", "known", "msix", "registry"})
_ISSUE_STATUSES = ("needs_login", "quota_exhausted", "rate_limited", "breaker_open", "degraded")
_LOGIN_JOB_TTL_S = 600.0
_MAX_FINISHED_LOGIN_JOBS = 16
_PREFERENCES_LOCK = threading.Lock()
_LOGIN_WRAPPER_PY = (
    "import subprocess, sys\n"
    "code = subprocess.call(sys.argv[1:])\n"
    "print()\n"
    "print('登录命令已结束（退出码 %d）。' % code)\n"
    "input('按回车键关闭本窗口…')\n"
)

_WORKTREE_CACHE_LOCK = threading.Lock()
_WORKTREE_ROOTS_CACHE: dict[Any, tuple[float, list[Path]]] = {}
_WORKTREE_SUMMARY_CACHE: dict[Any, tuple[float, dict[str, Any]]] = {}


def clear_worktree_summary_cache() -> None:
    """Clear cached worktree root resolutions and disk summaries."""
    with _WORKTREE_CACHE_LOCK:
        _WORKTREE_ROOTS_CACHE.clear()
        _WORKTREE_SUMMARY_CACHE.clear()


def _val(value: Any) -> Any:
    return getattr(value, "value", value)


def _paths(paths: OhBrosPaths | None) -> OhBrosPaths:
    paths = paths or resolve_paths()
    ensure_dirs(paths)
    return paths


def _rows(ledger: Ledger, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    """Read-only ad-hoc query (the ledger exposes no global active-task / per-state count view)."""
    conn = ledger._connect()
    try:
        return [dict(row) for row in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _loads(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def _brief(row: dict[str, Any]) -> TaskBrief | None:
    try:
        return TaskBrief.model_validate_json(row.get("brief_json") or "")
    except (ValidationError, TypeError, ValueError):
        return None


def _strs(value: Any, limit: int = 200) -> list[str]:
    return [str(v) for v in value[:limit]] if isinstance(value, list) else []


def _attempt_dir(paths: OhBrosPaths, row: dict[str, Any]) -> Path | None:
    attempt = int(row.get("attempt") or 0)
    if attempt < 1:
        return None
    return paths.runs_dir / str(row["run_id"]) / "tasks" / str(row["task_id"]) / f"a{attempt}"


def jsonable(obj: Any) -> Any:
    """Normalize enums / datetimes / pydantic leftovers into plain JSON values."""
    return json.loads(json.dumps(obj, ensure_ascii=False, default=str))


def _size(obj: Any) -> int:
    return len(json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8", "replace"))


class _View:
    """Per-request caches shared by task / worker / agent projections."""

    def __init__(self, paths: OhBrosPaths, ledger: Ledger) -> None:
        self.paths = paths
        self.ledger = ledger
        self._modes: dict[str, str] = {}
        self._min_lane_loaded = False
        self._min_lane: str | None = None
        self._run_contracts: dict[str, tuple[Path | None, ProjectContract]] = {}

    def min_lane(self) -> str | None:
        if not self._min_lane_loaded:
            self._min_lane_loaded = True
            try:
                policy, _, err = load_routing_policy_safe(self.paths)
                self._min_lane = None if err else policy.min_lane
            except Exception:
                self._min_lane = None
        return self._min_lane

    def run_contract(self, run_id: str) -> tuple[Path | None, ProjectContract]:
        if run_id not in self._run_contracts:
            project_root: Path | None = None
            contract = ProjectContract()
            try:
                run_row = self.ledger.get_run(run_id)
                raw_root = str(run_row.get("project_root") or "") if run_row else ""
                if raw_root:
                    candidate = Path(raw_root)
                    if candidate.is_dir():
                        project_root = candidate
                        contract = load_project_contract(candidate)
            except Exception:
                project_root = None
                contract = ProjectContract()
            self._run_contracts[run_id] = (project_root, contract)
        return self._run_contracts[run_id]

    def machine_mode(self, agent_id: str) -> str:
        if agent_id.startswith("native:"):
            return SANDBOX_NATIVE
        if agent_id not in self._modes:
            self._modes[agent_id] = get_configured_agent_sandbox_mode(agent_id, paths=self.paths)
        return self._modes[agent_id]

    def live(self, row: dict[str, Any], *, current_only: bool = True) -> dict[str, Any] | None:
        directory = _attempt_dir(self.paths, row)
        if directory is None or (current_only and row.get("state") in ("queued", "prepared")):
            return None  # the next attempt has not started; the directory belongs to a finished one
        return read_live_state(directory)

    def sandbox_mode(self, row: dict[str, Any], brief: TaskBrief | None, live: dict[str, Any] | None,
                     obs: dict[str, Any]) -> str:
        agent_id = str(row.get("agent_id") or "")
        if agent_id.startswith("native:") or brief is None or brief.access != AccessMode.WRITE:
            return SANDBOX_NATIVE
        if live and live.get("sandbox_mode"):
            return str(live["sandbox_mode"])
        if row.get("state") not in ("prepared", "queued", "running") and obs.get("sandbox_mode_used"):
            return str(obs["sandbox_mode_used"])
        return self.machine_mode(agent_id)


# ─────────────────────────────────────────────────────────────────────────────
# Task projections
# ─────────────────────────────────────────────────────────────────────────────


def allowed_actions(state: str, *, is_native: bool, has_result: bool, integrated: bool) -> list[str]:
    if state in ("running", "queued"):
        return ["cancel"]
    if state == "prepared":
        return ["cancel", "reroute"]
    if state == "succeeded":
        return ["accept", "reroute", "cancel"] if is_native else ["accept", "continue", "reroute", "cancel"]
    if state in ("needs_decision", "failed", "interrupted"):
        actions = ["continue", "reroute", "cancel"]
        return ["accept", *actions] if has_result else actions  # accept needs an audited override_reason
    if state == "accepted" and not integrated:
        return ["reroute"] if is_native else ["continue", "reroute"]
    return []


_MISSING = object()


def _parse_json_float_exact(token: str) -> Decimal | float:
    try:
        return Decimal(token)
    except (InvalidOperation, ValueError):
        return float(token)


def _extract_raw_result_attempt(raw_json: Any) -> Any:
    """Extract `attempt` from raw `result_json` preserving exact JSON decimal precision."""
    if not isinstance(raw_json, (str, bytes, bytearray)) or not raw_json:
        return _MISSING
    try:
        parsed = json.loads(raw_json, parse_float=_parse_json_float_exact)
    except (TypeError, ValueError, RecursionError):
        return _MISSING
    if not isinstance(parsed, dict) or "attempt" not in parsed:
        return _MISSING
    return parsed["attempt"]


def _parse_decimal_attempt(parsed_dec: Decimal) -> int | None:
    if not parsed_dec.is_finite():
        return None
    if parsed_dec != 0 and parsed_dec.adjusted() > 18:
        return None
    try:
        integral = parsed_dec.to_integral_value()
    except InvalidOperation:
        return None
    if parsed_dec == integral:
        return int(integral)
    return None


def _parse_result_attempt(raw_attempt: Any) -> int | None:
    """Strictly parse `result_json['attempt']` as an integer attempt; reject bools/fractional/garbage."""
    if isinstance(raw_attempt, bool):
        return None
    if isinstance(raw_attempt, int):
        return raw_attempt
    if isinstance(raw_attempt, Decimal):
        return _parse_decimal_attempt(raw_attempt)
    if isinstance(raw_attempt, float):
        if math.isfinite(raw_attempt) and raw_attempt.is_integer():
            return int(raw_attempt)
        return None
    if isinstance(raw_attempt, str):
        stripped = raw_attempt.strip()
        if not stripped:
            return None
        try:
            return int(stripped)
        except ValueError:
            try:
                parsed_dec = Decimal(stripped)
            except InvalidOperation:
                return None
            return _parse_decimal_attempt(parsed_dec)
    return None


def _result_attempt_matches(row: dict[str, Any], parsed_res: dict[str, Any]) -> bool:
    """True iff `parsed_res` belongs to `row`'s current attempt (fails closed on invalid/mismatched `attempt`)."""
    raw_attempt = _extract_raw_result_attempt(row.get("result_json"))
    if raw_attempt is _MISSING:
        if "attempt" not in parsed_res:
            return True
        raw_attempt = parsed_res.get("attempt")
    try:
        task_attempt = int(row.get("attempt") or 0)
    except (TypeError, ValueError):
        return False
    res_attempt = _parse_result_attempt(raw_attempt)
    if res_attempt is None:
        return False
    return res_attempt == task_attempt


def _result_parts(row: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    res = _loads(row.get("result_json"))
    if not res or not _result_attempt_matches(row, res):
        return {}, {}
    raw_obs = res.get("observed")
    raw_claimed = res.get("claimed")
    obs = raw_obs if isinstance(raw_obs, dict) else {}
    claimed = raw_claimed if isinstance(raw_claimed, dict) else {}
    return obs, claimed


def _changed_files(obs: dict[str, Any], live: dict[str, Any] | None) -> list[str]:
    files = _strs(obs.get("diff_files"))
    files += [f for f in _strs(obs.get("untracked_files")) if f not in files]
    return files or _strs((live or {}).get("files_preview"))


def _parse_risk(value: Any) -> RiskLevel | None:
    if isinstance(value, RiskLevel):
        return value
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return RiskLevel(value.strip().lower())
    except ValueError:
        return None


def _parse_phase_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value in (0, 1):
            return bool(value)
        return None
    if isinstance(value, str):
        token = value.strip().lower()
        if token in ("true", "1", "yes"):
            return True
        if token in ("false", "0", "no", ""):
            return False
        return None
    return None


def _parse_phase_str(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    token = value.strip()
    if not token:
        return None
    return token[:_PHASE_STR_MAX_CHARS]


def _normalize_phase_timings(raw: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in _PHASE_FLOAT_KEYS:
        if key in raw and raw[key] is not None:
            val = raw[key]
            if isinstance(val, bool):
                continue
            try:
                parsed = float(val)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(parsed):
                out[key] = parsed
    for key in _PHASE_BOOL_KEYS:
        if key in raw and raw[key] is not None:
            parsed_bool = _parse_phase_bool(raw[key])
            if parsed_bool is not None:
                out[key] = parsed_bool
    for key in _PHASE_STR_KEYS:
        if key in raw and raw[key] is not None:
            parsed_str = _parse_phase_str(raw[key])
            if parsed_str is not None:
                out[key] = parsed_str
    return out


def _task_phase_timings(view: _View, row: dict[str, Any], obs: dict[str, Any]) -> dict[str, Any]:
    task_id = str(row.get("task_id") or "")
    try:
        attempt = int(row.get("attempt") or 0)
    except (TypeError, ValueError):
        attempt = 0
    db_norm: dict[str, Any] = {}
    if task_id and attempt >= 1 and hasattr(view.ledger, "get_attempt_phases"):
        try:
            rows = view.ledger.get_attempt_phases(task_id)
        except Exception:
            rows = []
        if rows:
            matched: dict[str, Any] | None = None
            for r in reversed(rows):
                if not isinstance(r, dict):
                    continue
                try:
                    row_attempt = int(r.get("attempt") or 0)
                except (TypeError, ValueError):
                    continue
                if row_attempt == attempt:
                    matched = r
                    break
            if matched is not None:
                db_norm = _normalize_phase_timings(matched)

    parsed_res = _loads(row.get("result_json"))
    stale_obs = bool(parsed_res) and not _result_attempt_matches(row, parsed_res)

    raw_obs = None if stale_obs else obs.get("phase_timings")
    obs_norm = _normalize_phase_timings(raw_obs) if isinstance(raw_obs, dict) else {}
    if not db_norm and not obs_norm:
        return {}

    merged: dict[str, Any] = dict(db_norm)
    for key in _PHASE_FLOAT_KEYS:
        if key in obs_norm and (key not in merged or obs_norm[key] != 0.0 or merged[key] == 0.0):
            merged[key] = obs_norm[key]
    for key in _PHASE_BOOL_KEYS:
        if key in obs_norm:
            merged[key] = obs_norm[key]
    for key in _PHASE_STR_KEYS:
        if key in obs_norm:
            merged[key] = obs_norm[key]
    return merged


def _task_risk_projection(
    view: _View, row: dict[str, Any], brief: TaskBrief | None, obs: dict[str, Any],
) -> tuple[str, str, list[dict[str, Any]]]:
    run_id = str(row.get("run_id") or "")
    run_dir = (
        view.paths.runs_dir / run_id
        if run_id and run_id not in (".", "..") and "/" not in run_id and "\\" not in run_id
        else None
    )
    project_root, contract = view.run_contract(run_id) if run_id else (None, ProjectContract())
    min_lane = view.min_lane()
    meta = compute_task_risk_meta(
        row,
        ledger=view.ledger,
        project_root=project_root,
        contract=contract,
        min_lane=min_lane,
        run_dir=run_dir,
    )
    lane = str(meta.get("lane") or ProcessLane.STANDARD.value)
    risk_eff_str = str(meta.get("risk_effective") or (_val(brief.risk) if brief else RiskLevel.MEDIUM.value))
    ratchet_events: list[dict[str, Any]] = list(meta.get("ratchet_events") or [])

    obs_risk = _parse_risk(obs.get("risk_effective"))
    cur_risk = _parse_risk(risk_eff_str) or RiskLevel.MEDIUM
    if obs_risk is not None and _RISK_RANK[obs_risk] > _RISK_RANK[cur_risk]:
        risk_eff_str = obs_risk.value
        if brief is not None:
            has_checks = any((ac.check or "").strip() for ac in brief.acceptance_criteria) or bool(
                contract.verification.frozen_checks
            )
            lane = select_lane(
                risk_effective=obs_risk,
                brief=brief.model_copy(update={"risk": obs_risk}),
                has_checks=has_checks,
                min_lane=min_lane,
            ).lane.value
        elif obs_risk in (RiskLevel.HIGH, RiskLevel.CRITICAL):
            lane = ProcessLane.DEEP.value

    raw_obs_events = obs.get("ratchet_events")
    if not ratchet_events and isinstance(raw_obs_events, list):
        ratchet_events = compact_ratchet_events([e for e in raw_obs_events if isinstance(e, dict)])

    return lane, risk_eff_str, ratchet_events


def _derive_task_summary(brief: TaskBrief | None, role: str | None) -> str:
    """Unified one-line task summary: explicit `brief.summary`, first Markdown line of `goal`, else role label."""
    if brief is not None and brief.summary.strip():
        return normalize_task_summary(brief.summary)
    if brief is not None and brief.goal.strip():
        for line in brief.goal.splitlines():
            text = _MD_LEADING_RE.sub("", line.strip()).replace("`", "").strip()
            text = " ".join(text.split())
            if not text:
                continue
            encoded = text.encode("utf-8")
            if len(encoded) <= 96:
                return text
            cut = _utf8_cut(encoded[:93])  # reserve 3 bytes for the ellipsis
            return cut.decode("utf-8", "ignore") + "…"
    return _ROLE_LABEL_ZH.get(str(role or ""), _SUMMARY_ROLE_FALLBACK_ZH)


def task_view(view: _View, row: dict[str, Any], scope_map: dict[str, list[str]]) -> dict[str, Any]:
    brief = _brief(row)
    obs, claimed = _result_parts(row)
    live = view.live(row)
    checks = [c for c in obs.get("checks") or [] if isinstance(c, dict)]
    diff_files = _changed_files(obs, None)
    is_native = str(row.get("agent_id") or "").startswith("native:")
    integrated = bool(row.get("integrated"))
    depends_on = list(brief.depends_on) if brief else _strs(_loads_list(row.get("depends_on_json")))
    lane, risk_effective, ratchet_events = _task_risk_projection(view, row, brief, obs)
    phase_timings = _task_phase_timings(view, row, obs)
    return {
        "task_id": row["task_id"],
        "request_id": row.get("request_id"),
        "role": row.get("role"),
        "risk": _val(brief.risk) if brief else None,
        "risk_effective": risk_effective,
        "lane": lane,
        "ratchet_events": ratchet_events,
        "phase_timings": phase_timings,
        "access": _val(brief.access) if brief else None,
        "goal": (brief.goal if brief else "")[:4000],
        "summary": _derive_task_summary(brief, row.get("role")),
        "agent_id": row.get("agent_id"),
        "family": row.get("family"),
        "is_native": is_native,
        "model": row.get("model"),
        "effort": row.get("effort"),
        "tier": row.get("tier"),
        "provider_channel": row.get("provider_channel"),
        "state": row.get("state"),
        "revision": int(row.get("revision") or 0),
        "attempt": int(row.get("attempt") or 0),
        "integrated": integrated,
        "integration_commit": row.get("integration_commit"),
        "depends_on": depends_on,
        "write_scope": list(brief.write_scope) if brief else [],
        "scope_leases": scope_map.get(str(row["task_id"]), []),
        "digest": (row.get("digest") or "")[:600],
        "duration_s": obs.get("duration_s"),
        "files_count": len(diff_files),
        "diff_files": diff_files,
        "checks_passed": sum(1 for c in checks if c.get("passed")),
        "checks_total": len(checks),
        "findings_count": len(claimed.get("findings") or []),
        "reverted_count": len(obs.get("reverted_violations") or []),
        "test_tampering": bool(obs.get("test_tampering_detected")),
        "failure_kind": obs.get("failure_kind") or None,
        "failure_streak": int(row.get("failure_streak") or 0),
        "continue_count": int(row.get("continue_count") or 0),
        "sandbox_mode": view.sandbox_mode(row, brief, live, obs),
        "live_state": live,
        "allowed_actions": allowed_actions(
            str(row.get("state")), is_native=is_native, has_result=bool(row.get("result_json")), integrated=integrated,
        ),
        "created_at": row.get("created_at"),
        "updated_at": row.get("updated_at"),
    }


def _loads_list(raw: Any) -> list[Any]:
    try:
        value = json.loads(raw or "[]")
    except (TypeError, ValueError, RecursionError):
        return []
    return value if isinstance(value, list) else []


def _scope_map(ledger: Ledger, run_id: str | None = None) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {}
    for lease in ledger.list_scope_leases(run_id):
        grouped.setdefault(str(lease["task_id"]), []).append(str(lease["pattern"]))
    return grouped


# ─────────────────────────────────────────────────────────────────────────────
# Snapshot
# ─────────────────────────────────────────────────────────────────────────────


def _discover(ledger: Ledger, paths: OhBrosPaths, mode: str = "quick") -> list[AgentRecord]:
    return list(DiscoveryEngine(ledger, paths=paths).discover(mode=mode))


def _router(ledger: Ledger, paths: OhBrosPaths) -> Router | None:
    try:
        return Router(ledger, paths=paths)
    except Exception:  # routing views are advisory
        return None


def simulate_routes(
    router: Router, records: list[AgentRecord], paths: OhBrosPaths | None = None,
) -> list[dict[str, Any]]:
    """Route a medium-risk probe brief for every role (doctor semantics: `verify_review` excludes host family)."""
    host_family = resolve_host_native_family(paths)[0]
    routes: list[dict[str, Any]] = []
    for role in TaskRole:
        access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
        excluded = [host_family] if role == TaskRole.VERIFY_REVIEW else []
        entry: dict[str, Any] = {"role": role.value, "ok": False, "risk": RiskLevel.MEDIUM.value,
                                 "access": access.value, "exclude_families": excluded,
                                 "agent_id": None, "family": None, "executor": None, "model": None, "effort": None,
                                 "tier": None, "provider_channel": None, "degraded": None, "policy_override": False}
        try:
            brief = TaskBrief(goal="dashboard routing check", role=role, risk=RiskLevel.MEDIUM, access=access,
                              exclude_families=excluded)
            decision = router.route(brief, records)
        except Exception as exc:  # one broken role never hides the others
            routes.append({**entry, "degraded": f"route error: {exc}"[:300]})
            continue
        entry["degraded"] = decision.degraded_reason
        if decision.selected_agent is not None:
            meta = task_ops._route_meta(decision)
            entry.update(ok=True, agent_id=decision.selected_agent.agent_id, family=meta["family"],
                         executor=_val(decision.selected_agent.executor), model=decision.selected_model,
                         effort=decision.selected_effort, tier=meta["tier"], provider_channel=meta["channel"],
                         policy_override=bool(getattr(decision, "policy_override", False)))
        routes.append(entry)
    return routes


def policy_warnings(policy: RoutingPolicy, prefs: dict[str, Any], records: list[AgentRecord]) -> list[str]:
    """`run_doctor` per-agent tier/credential warnings (role-routability is appended by the callers)."""
    disabled_raw = prefs.get("disabled_agents")
    disabled = {str(a) for a in disabled_raw} if isinstance(disabled_raw, list) else set()
    allowed = _TIERS[:_TIERS.index(_val(policy.min_tier)) + 1]
    warnings: list[str] = []
    for r in records:
        if r.agent_id in disabled or r.executor != ExecutorKind.CLI or not _agent_is_usable(r):
            continue
        matches = [o for o in r.model_options if _val(o.tier) in allowed]
        if not matches and any(o.tier_src == "inferred" for o in r.model_options):
            warnings.append(f"{r.agent_id}: no models meet min_tier '{_val(policy.min_tier)}'. "
                            "Map inferred slugs under model_tiers: in preferences.yaml.")
        if matches and all(_val(o.credential) == "unknown" for o in matches):
            warnings.append(f"{r.agent_id}: all models meeting min_tier '{_val(policy.min_tier)}' have "
                            "credential=unknown. Run oh-bros doctor --probe.")
    return warnings


def _agent_owns_breaker(r: AgentRecord, channels: set[str], key: str) -> bool:
    """Breakers surfaced on (and reset with) an agent: its mode probes, account, channels and channel models."""
    return (key == f"account:{r.vendor}:{r.account_fingerprint}" or key.startswith(f"mode:{r.agent_id}:")
            or any(key == f"channel:{c}" or key.startswith(f"model:{c}#") for c in channels))


def _agent_breakers(r: AgentRecord, channels: set[str], breakers: list[Any]) -> list[dict[str, Any]]:
    found = [r.breaker] if r.breaker is not None else []
    found += [b for b in breakers if _agent_owns_breaker(r, channels, b.key)]
    out: dict[str, dict[str, Any]] = {}
    for b in found:
        if b.state != BreakerState.CLOSED and b.key not in out:
            out[b.key] = {"key": b.key, "state": _val(b.state), "failure_kind": _val(b.failure_kind), "reason": b.reason,
                          "cooldown_until": b.cooldown_until, "remediation": b.remediation}
    return list(out.values())


_FAILURE_KIND_ZH = {
    FailureKind.AUTH_EXPIRED: "凭证已过期",
    FailureKind.QUOTA_EXHAUSTED: "额度已用尽",
    FailureKind.RATE_LIMITED: "触发限流冷却",
    FailureKind.SANDBOX_BROKEN: "沙箱不可用",
    FailureKind.UNINSTALLED: "CLI 已被卸载",
    FailureKind.TOOL_DEGRADED: "工具能力降级",
    FailureKind.PERMISSION_BLOCKED: "权限被阻止",
}


def _agent_env_config(agent_id: str, paths: OhBrosPaths) -> dict[str, Any]:
    """`custom_agents.yaml` entry for `agent_id` (built-in adapters have no entry)."""
    custom = load_yaml_file(paths.config_dir / "custom_agents.yaml").get("agents")
    if isinstance(custom, dict):
        entry = custom.get(agent_id)
        if isinstance(entry, dict):
            return entry
    return {}


def _agent_api_key_mode(env: dict[str, str]) -> bool:
    """Custom env overrides configuring API keys / Bedrock force the manual credential guide (no interactive login)."""
    for key, value in env.items():
        if key.upper() == "CLAUDE_CODE_USE_BEDROCK" and str(value).strip().lower() in (
                "1", "true", "yes", "on"):
            return True
        if is_auth_env_key(key) and env_override_has_value(key, value):
            return True
    return False


def _manual_binding_reason(adapter: str | None, config: dict[str, Any], env: dict[str, str]) -> str | None:
    if adapter == "antigravity":
        if _credential_paths(config):
            return "credential_paths_without_cli_home"
        # OAuth lives in the OS keyring. A login window cannot repair a bound profile.
        effective = build_antigravity_env(os.environ, env)
        if (any(is_identity_env_key(k) for k in env) or antigravity_adc_enabled(effective)
                or any(k.upper() in ("GEMINI_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS") for k in env)):
            return "api_key_or_unsupported"
        if effective.get("GEMINI_API_KEY") and inspect_antigravity_auth(None, env, bound=False, allow_live=False)[1] == "api_key":
            return "api_key_or_unsupported"
        return None
    if _agent_api_key_mode(env):
        return "api_key_or_unsupported"
    home_key = {
        "codex": "CODEX_HOME",
        "kimi-code": "KIMI_CODE_HOME",
        "omp": "PI_CODING_AGENT_DIR",
        "claude-code": "CLAUDE_CONFIG_DIR",
        "cursor-agent": {"win32": "APPDATA", "darwin": None}.get(sys.platform, "XDG_CONFIG_HOME"),
    }.get(adapter or "")
    if _credential_paths(config) and not any(
        key.upper() == home_key and env_override_has_value(key, value) for key, value in env.items()
    ):
        return "credential_paths_without_cli_home"
    return None


def _merged_agent_breakers(r: AgentRecord, channels: set[str], breakers: list[Any]) -> list[Any]:
    """Latest ledger breakers deduplicated by key (ledger wins over the stale cached `r.breaker`).

    Mode breakers are scoped to the record's *current* version so stale old-version mode breakers do not false-alarm.
    """
    merged: dict[str, Any] = {}
    if r.breaker is not None and _agent_owns_breaker(r, channels, r.breaker.key):
        merged[r.breaker.key] = r.breaker
    for b in breakers:
        if _agent_owns_breaker(r, channels, b.key):
            merged[b.key] = b
    version_prefix = f"mode:{r.agent_id}:{r.version or 'unknown'}:"
    out = []
    for b in merged.values():
        if b.key.startswith(f"mode:{r.agent_id}:") and not b.key.startswith(version_prefix):
            continue  # stale old-version mode breaker
        if b.state != BreakerState.CLOSED:
            out.append(b)
    return out


def _outage_breakers(r: AgentRecord, options: list[ModelOption], blocking: list[Any], write_sandbox: str) -> list[Any]:
    """Find breakers that exhaust the agent's routes across models or access modes."""
    keyed = {b.key: b for b in blocking}
    channels = {o.provider_channel for o in options}
    account = account_breaker_key(r.vendor, r.account_fingerprint)
    if len(channels) <= 1 and account in keyed:
        return [keyed[account]]

    version = r.version or "unknown"
    modes = []
    if "code_read" in r.capabilities:
        modes.append(mode_breaker_key(r.agent_id, version, "read_only"))
    if "code_write" in r.capabilities:
        modes.append(mode_breaker_key(r.agent_id, version, "write", sandbox_mode=write_sandbox))
    if modes and all(key in keyed for key in modes):
        return [keyed[key] for key in modes]

    causes = set()
    for option in options:
        keys = (channel_breaker_key(option.provider_channel), model_breaker_key(option.provider_channel, option.slug))
        blocked = keyed.keys() & keys
        if not blocked and (option.credential in (CredentialStatus.PRESENT, CredentialStatus.VERIFIED) or not r.model_options):
            return []
        causes.update(blocked)
    return [b for b in blocking if b.key in causes]


def _breaker_zh(breaker: Any) -> str:
    kind = _FAILURE_KIND_ZH.get(breaker.failure_kind, "熔断已打开")
    return f"{kind}（{breaker.key}）"


def _config_guide_zh(adapter: str | None) -> str:
    if adapter == "antigravity":
        return ("请在独立终端运行 agy login 完成登录。也可设置 GEMINI_API_KEY 并在 settings.json 中指定 "
                "modelProvider: gemini，或设置 AGY_ADC_AUTH=true 并配置应用默认凭证（ADC）。")
    if adapter == "claude-code":
        return ("请在独立终端运行 claude auth login 完成登录；使用 Bedrock 时配置 CLAUDE_CODE_USE_BEDROCK，"
                "或使用 API Key 时配置 ANTHROPIC_API_KEY。")
    if adapter == "cursor-agent":
        return "请在独立终端运行 cursor-agent login 完成登录；也可配置 CURSOR_API_KEY 或 GROK_BUILD_API_KEY。"
    if adapter == "codex":
        return "请在独立终端运行 codex login 完成登录；也可配置 OPENAI_API_KEY。"
    if adapter == "kimi-code":
        return "请在独立终端运行 kimi login 完成登录；也可配置 KIMI_API_KEY。"
    if adapter == "omp":
        return "运行 `omp login`（如 `omp login zhipu-coding-plan`）或在 `PI_CODING_AGENT_DIR` 中配置模型凭证。"
    if adapter == "deepseek-harness":
        return "请配置 DEEPSEEK_API_KEY 或完善 deepseek-harness 桌面配置后重新检测。"
    return "请在 custom_agents.yaml 中为该智能体配置凭证环境变量后重新检测。"


def _agent_status_summary(r: AgentRecord, *, options: list[ModelOption], write_sandbox: str, breakers: list[Any], disabled: set[str],
                          paths: OhBrosPaths) -> dict[str, Any]:
    """Canonical 8-state agent status projection (labels/config hints only — never secret values)."""
    is_native = r.executor == ExecutorKind.NATIVE or r.agent_id.startswith("native:")
    adapter = r.adapter or ("antigravity" if r.agent_id == "antigravity" else None)
    config = _agent_env_config(r.agent_id, paths)
    env = _configured_env(config)
    login_supported = adapter in _LOGIN_ARGV and not _manual_binding_reason(adapter, config, env)
    login_command_display = _LOGIN_ARGV.get(adapter or "", (None, None))[1] if login_supported else None
    env_keys = sorted(set(r.env_keys) | set(ADAPTER_AUTH_ENV_KEYS.get(adapter or "", ()))
                      | set(_DEFAULT_IDENTITY_ENV_KEYS.get(adapter or "", ())))
    config_paths = [str(p) for p in (r.credential_fingerprint.paths or [])]

    channels = {o.provider_channel for o in options}
    if adapter == "antigravity" and not options:
        channels.add(r.provider_channel)
    applicable = _merged_agent_breakers(r, channels, breakers)
    open_breakers = [b for b in applicable if b.state == BreakerState.OPEN]
    half_open_breakers = [b for b in applicable if b.state == BreakerState.HALF_OPEN]
    blocking = [b for b in applicable if b.state == BreakerState.OPEN or b.failure_kind == FailureKind.AUTH_EXPIRED]
    blocking_open = _outage_breakers(r, options, blocking, write_sandbox)
    auth_expired = [b for b in blocking_open if b.failure_kind == FailureKind.AUTH_EXPIRED]
    quota_open = [b for b in blocking_open if b.failure_kind == FailureKind.QUOTA_EXHAUSTED]
    rate_open = [b for b in blocking_open if b.failure_kind == FailureKind.RATE_LIMITED]
    partial_open = [b for b in open_breakers if b not in blocking_open]

    write_probe = r.mode_probes.get("write")
    write_broken = write_probe is not None and not write_probe.passed
    sandbox_broken = [b for b in applicable if b.failure_kind == FailureKind.SANDBOX_BROKEN]

    status = "ready"
    severity = "ok"
    label_zh = "内置可用" if is_native else "可用"
    reason_zh = "状态正常，可直接路由任务。"
    cooldown_until: str | None = None
    action_kind: str | None = None
    auth_unverified = False
    secondary: set[str] = set()

    if r.agent_id in disabled:
        status, severity, label_zh = "disabled", "muted", "已手动停用"
        reason_zh = "已在 preferences.yaml 中手动停用，不参与任务路由。"
        action_kind = "enable"
        secondary = {_breaker_zh(b) for b in applicable}  # surface breakers/auth issues underneath
    elif r.health == HealthLevel.ABSENT:
        status, severity, label_zh = "absent", "muted", "未安装"
        reason_zh = "未在本机检测到该 CLI，可尝试刷新或安装后重试。"
        action_kind = "refresh"
    elif not is_native and (auth_expired or r.auth_state in (AuthState.REQUIRED, AuthState.FAILED)):
        status, severity = "needs_login", "error"
        label_zh = "需要登录" if login_supported else "需要配置凭证"
        action_kind = "login" if login_supported else "configure_auth"
        primary = auth_expired[0] if auth_expired else None
        if r.auth_state == AuthState.FAILED:
            reason_zh = "凭证校验失败，请重新登录或更新凭证。"
        elif r.auth_state == AuthState.REQUIRED and primary is None:
            reason_zh = "该 CLI 需要登录授权后才能使用。"
        else:
            reason_zh = "登录凭证已过期或缺失，需要重新认证。"
        cooldown_until = primary.cooldown_until if primary is not None else None
        secondary = {_breaker_zh(b) for b in auth_expired[1:]}
    elif adapter == "antigravity" and not options:
        status, severity = "degraded", "warning"
        if r.auth_state == AuthState.VERIFIED:
            label_zh, action_kind = "能力受限", "refresh"
            reason_zh = "已登录，但未找到可用的 Gemini 模型。请刷新模型列表。"
        else:
            label_zh, action_kind = "待验证", "probe"
            reason_zh = "尚未确认登录状态和可用的 Gemini 模型，请运行深度检测。"
    elif quota_open:
        status, severity, label_zh, action_kind = "quota_exhausted", "error", "额度已用尽", "reset_breaker"
        cooldown_until = quota_open[0].cooldown_until
        reason_zh = "API 额度已用尽，等待冷却或重置熔断后恢复。"
        secondary = {_breaker_zh(b) for b in quota_open[1:]}
    elif rate_open:
        status, severity, label_zh, action_kind = "rate_limited", "warning", "限流冷却中", "reset_breaker"
        cooldown_until = rate_open[0].cooldown_until
        reason_zh = "触发 API 限流，冷却结束后自动恢复。"
        secondary = {_breaker_zh(b) for b in rate_open[1:]}
    elif blocking_open:
        status, severity, label_zh, action_kind = "breaker_open", "error", "已熔断断开", "reset_breaker"
        cooldown_until = blocking_open[0].cooldown_until
        reason_zh = f"熔断器打开：{blocking_open[0].reason or _breaker_zh(blocking_open[0])}"
        secondary = {_breaker_zh(b) for b in blocking_open[1:]}
    elif partial_open or half_open_breakers or write_broken or sandbox_broken:
        status, severity = "degraded", "warning"
        action_kind = "reset_breaker" if applicable else "probe"
        if half_open_breakers:
            label_zh = "待验证恢复"
            cooldown_until = half_open_breakers[0].cooldown_until
            reason_zh = "熔断器半开，等待探测验证恢复。"
        else:
            label_zh = "能力受限"
            if sandbox_broken and all(b in sandbox_broken for b in partial_open):
                cooldown_until = sandbox_broken[0].cooldown_until
                reason_zh = "写入沙箱不可用，只读能力仍可使用。"
            elif partial_open:
                cooldown_until = partial_open[0].cooldown_until
                reason_zh = "部分模型或通道暂不可用，其余能力仍可路由。"
            else:
                reason_zh = "写入模式探测未通过，只读能力仍可使用。"
        secondary = {_breaker_zh(b) for b in applicable}
        if write_broken and not sandbox_broken:
            secondary.add("写入模式探测未通过")
    if r.auth_state == AuthState.UNKNOWN and status in ("ready", "degraded") and not is_native:
        # Never misclassify an unverified agent as needs_login: surface an actionable note instead.
        auth_unverified = True
        secondary.add("尚未验证凭据，可点击深度检测确认")

    return {
        "status": status,
        "severity": severity,
        "label_zh": label_zh,
        "reason_zh": reason_zh,
        "secondary_reasons_zh": sorted(secondary),
        "cooldown_until": cooldown_until,
        "action_kind": action_kind,
        "login_supported": login_supported,
        "login_command_display": login_command_display,
        "config_guide_zh": _config_guide_zh(adapter),
        "config_paths": config_paths,
        "env_keys": env_keys,
        "is_native": is_native,
        "auth_unverified": auth_unverified,
    }


def agent_view(view: _View, r: AgentRecord, *, policy: RoutingPolicy, prefs: dict[str, Any], router: Router | None,
               breakers: list[Any], disabled: set[str]) -> dict[str, Any]:
    options = task_ops.routable_options(router, r, prefs)
    antigravity = r.agent_id == "antigravity" or r.adapter == "antigravity"
    if antigravity and not r.model_options:
        options = []
    usable = _agent_is_usable(r) and (not antigravity or bool(options))
    open_keys = {b.key for b in breakers if b.state == BreakerState.OPEN}
    exempt = policy.is_native_tier_exempt(r.agent_id, r.executor)
    floor = _TIERS.index(_val(policy.min_tier))
    channels = {o.provider_channel for o in options}
    if antigravity and not options:
        channels.add(r.provider_channel)
    write_sandbox = view.machine_mode(r.agent_id)
    tiers = []
    for tier in _TIERS:
        models = [{"slug": o.slug, "channel": o.provider_channel, "family": o.family, "credential": _val(o.credential),
                   "tier_src": o.tier_src, "denied": policy.is_model_denied(o.slug)}
                  for o in options if _val(o.tier) == tier]
        tiers.append({"tier": tier, "blocked": not exempt and _TIERS.index(tier) > floor, "models": models[:40]})
    return {
        "agent_id": r.agent_id,
        "display_name": r.display_name,
        "family": r.family,
        "executor": _val(r.executor),
        "health": _val(r.health),
        "auth_state": _val(r.auth_state),
        "version": r.version,
        "default_model": r.default_model,
        "provider_channel": r.provider_channel,
        "disabled": r.agent_id in disabled,
        "sandbox_mode": write_sandbox,
        "capabilities": list(r.capabilities),
        "efforts": list(r.efforts),
        "channels": task_ops.channel_health(r, open_keys, options, usable=usable),
        "tiers": tiers,
        "probes": {mode: {"passed": p.passed, "status": task_ops.compact_probe(p), "sandbox_mode": p.sandbox_mode,
                          "reason": p.reason, "remediation": p.remediation} for mode, p in r.mode_probes.items()},
        "breakers": _agent_breakers(r, channels, breakers),
        "status_summary": _agent_status_summary(r, options=options, write_sandbox=write_sandbox, breakers=breakers, disabled=disabled,
                                                paths=view.paths),
        "scorecard": r.scorecard,
    }


def _concurrency(paths: OhBrosPaths, leases: list[dict[str, Any]], queue: list[dict[str, Any]]) -> dict[str, Any]:
    try:
        from oh_bros.runner import load_concurrency_config

        cfg = load_concurrency_config(paths)
    except Exception:  # defaults keep the dashboard rendering
        cfg = {"max_global": 6, "max_per_account": 2, "per_channel": {}}
    return {"max_global": cfg["max_global"], "max_per_account": cfg["max_per_account"],
            "per_channel": dict(cfg.get("per_channel") or {}), "active_slots": len(leases), "queued_count": len(queue)}


def _active_rows(ledger: Ledger) -> list[dict[str, Any]]:
    return _rows(ledger, """
        SELECT t.*, r.project_root AS run_project_root, r.objective AS run_objective
        FROM tasks t LEFT JOIN runs r ON r.run_id = t.run_id
        WHERE t.state IN ('running', 'queued') OR (t.state = 'prepared' AND t.agent_id LIKE 'native:%')
        ORDER BY t.updated_at DESC LIMIT 200""")


def _worker_bucket(agent_id: str, state: str) -> str:
    if agent_id.startswith("native:"):
        if state == "running":
            return "native_dispatched"
        if state in ("prepared", "queued"):
            return "prepared_pending"
    return "cli_running"


def _worker_view(view: _View, row: dict[str, Any], leases: dict[tuple[str, int], dict[str, Any]],
                 positions: dict[str, int]) -> dict[str, Any]:
    brief = _brief(row)
    obs, _ = _result_parts(row)
    live = view.live(row)
    agent_id = str(row.get("agent_id") or "")
    state = str(row.get("state") or "")
    attempt = int(row.get("attempt") or 0)
    lease = leases.get((str(row["task_id"]), attempt))
    return {
        "run_id": row["run_id"], "project_root": row.get("run_project_root"), "task_id": row["task_id"],
        "role": row.get("role"), "agent_id": agent_id, "family": row.get("family"),
        "is_native": agent_id.startswith("native:"), "worker_bucket": _worker_bucket(agent_id, state),
        "model": row.get("model"),
        "effort": row.get("effort"), "tier": row.get("tier"), "provider_channel": row.get("provider_channel"),
        "state": state, "revision": int(row.get("revision") or 0), "attempt": attempt,
        "goal": (brief.goal if brief else "")[:600], "summary": _derive_task_summary(brief, row.get("role")),
        "run_objective": str(row.get("run_objective") or "")[:160],
        "write_scope": list(brief.write_scope) if brief else [],
        "sandbox_mode": view.sandbox_mode(row, brief, live, obs),
        "lease": {k: lease.get(k) for k in ("slot_id", "pid", "heartbeat_at", "expires_at")} if lease else None,
        "lease_active": lease is not None,
        "queue_position": positions.get(str(row["task_id"])),
        "live_state": live,
    }


def _queue_positions(queue: list[dict[str, Any]]) -> dict[str, int]:
    positions: dict[str, int] = {}
    per_bucket: dict[str, int] = {}
    for entry in sorted(queue, key=lambda q: int(q.get("ticket") or 0)):
        bucket = str(entry.get("bucket_key"))
        per_bucket[bucket] = per_bucket.get(bucket, 0) + 1
        positions[str(entry["task_id"])] = per_bucket[bucket]
    return positions


def _run_view(paths: OhBrosPaths, run: dict[str, Any], counts: dict[str, int]) -> dict[str, Any]:
    mission = paths.runs_dir / str(run["run_id"]) / "MISSION.md"
    ref = str(mission)
    with suppress(OSError, ValueError):
        if mission.is_file():
            ref = mission.resolve().as_uri()
    return {**run, "mission_ref": ref, "task_counts": counts}


def _task_counts(ledger: Ledger) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    for row in _rows(ledger, "SELECT run_id, state, COUNT(*) AS n FROM tasks GROUP BY run_id, state"):
        counts = out.setdefault(str(row["run_id"]), {s: 0 for s in (*_COUNT_STATES, "interrupted", "total")})
        counts[str(row["state"])] = counts.get(str(row["state"]), 0) + int(row["n"])
        counts["total"] += int(row["n"])
    return out


def _empty_counts() -> dict[str, int]:
    return {s: 0 for s in (*_COUNT_STATES, "interrupted", "total")}


def _file_sig(path: Path, *, hash_small: bool = False) -> Any:
    try:
        st = path.stat()
    except OSError:
        return None
    digest: str | None = None
    if hash_small and stat.S_ISREG(st.st_mode) and st.st_size <= 262144:
        with suppress(OSError):
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return (st.st_mtime_ns, st.st_size, digest)


def build_release_gate_view(run_id: str, ledger: Ledger, paths: OhBrosPaths) -> dict[str, Any]:
    """Compute the UI release-gate projection matching live `integrator.apply_run_to_main` semantics."""
    run = ledger.get_run(run_id)
    try:
        if run is None:
            raw: dict[str, Any] = {"active_failures": [f"run_not_found:{run_id}"]}
        else:
            raw = integrator._evaluate_release_gate(run, paths.runs_dir / run_id, ledger)
    except Exception as exc:
        raw = {"strict": True, "active_failures": [f"release_gate_error:{exc}"[:300]]}
    return _release_gate_view(run, raw)


def _release_gate_view(run: dict[str, Any] | None, raw: dict[str, Any]) -> dict[str, Any]:
    decision = raw.get("release_gate") or integrator.evaluate_release_gate_policy(raw)
    return {**decision, "strict": bool(raw.get("strict")), "proof_ok": bool(raw.get("proof_ok")),
            "active_failures": list(raw.get("active_failures") or []), "state_id": raw.get("state_id"),
            "spec_digest": str(raw.get("spec_digest") or ""),
            "effective_spec_digest": raw.get("effective_spec_digest"),
            "apply_override_reason": str((run or {}).get("apply_override_reason") or "")}


def selected_run_view(view: _View, run: dict[str, Any], counts: dict[str, int]) -> dict[str, Any]:
    run_id = str(run["run_id"])
    rows = view.ledger.list_tasks(run_id)
    integrations = view.ledger.list_integrations(run_id)
    scope_map = _scope_map(view.ledger, run_id)
    non_git_ready = not run.get("base_commit") and any(bool(t.get("integrated")) for t in rows)
    applied = run.get("applied_state") == "applied"
    gate = build_release_gate_view(run_id, view.ledger, view.paths)
    return {
        "run": _run_view(view.paths, run, counts),
        "tasks": [task_view(view, row, scope_map) for row in rows[:300]],
        "integrations": integrations[-100:],
        "decisions": view.ledger.list_decisions(run_id, limit=50),
        "can_apply": bool((run.get("integration_branch") or non_git_ready) and not applied and gate["allowed"]),
        "can_rollback": bool(applied and run.get("rollback_ref")),
        "release_gate": gate,
    }


def _pick_run(runs: list[dict[str, Any]]) -> dict[str, Any] | None:
    for run in runs:
        counts = run["task_counts"]
        if any(n for state, n in counts.items() if state not in (*_SETTLED_STATES, "total")):
            return run
    return runs[0] if runs else None


def _resolved(path: Path) -> Path:
    try:
        return path.expanduser().resolve()
    except (OSError, RuntimeError, ValueError):
        return path


def _recent_project_roots(ledger: Ledger, limit: int = 30) -> list[str]:
    return [str(row["project_root"]) for row in _rows(
        ledger, "SELECT project_root FROM runs GROUP BY project_root ORDER BY MAX(updated_at) DESC LIMIT ?", (limit,))]


def _worktree_roots(paths: OhBrosPaths, projects: list[Any]) -> list[Path]:
    """Distinct worktree roots, primary first: each project's `resolve_worktree_root` (env / `machine.yaml` /
    Windows `<Drive>:\\.oh-bros-wt`), then the configured `machine.yaml` `worktree_root`, then the default root."""
    candidates: list[Path] = []
    for proj in dict.fromkeys(str(p) for p in projects if p):
        with suppress(OSError, RuntimeError, ValueError):
            candidates.append(resolve_worktree_root(Path(proj).expanduser(), paths=paths))
    configured = load_yaml_file(paths.config_dir / "machine.yaml").get("worktree_root")
    if isinstance(configured, str) and configured.strip():
        candidates.append(Path(configured.strip()))
    candidates.append(paths.default_worktree_root)
    return list(dict.fromkeys(_resolved(root) for root in candidates))


def _cached_worktree_roots(paths: OhBrosPaths, projects: list[Any]) -> list[Path]:
    proj_keys = tuple(dict.fromkeys(str(p) for p in projects if p))
    key = (
        str(paths.data_dir),
        str(paths.config_dir),
        str(paths.default_worktree_root),
        os.environ.get("OH_BROS_WORKTREE_ROOT") or "",
        _file_sig(paths.config_dir / "machine.yaml"),
        proj_keys,
    )
    now = time.monotonic()
    with _WORKTREE_CACHE_LOCK:
        entry = _WORKTREE_ROOTS_CACHE.get(key)
        if entry is not None and (now - entry[0]) < WORKTREE_SUMMARY_CACHE_TTL_S:
            return list(entry[1])
    roots = _worktree_roots(paths, list(proj_keys))
    with _WORKTREE_CACHE_LOCK:
        if len(_WORKTREE_ROOTS_CACHE) >= 64:
            _WORKTREE_ROOTS_CACHE.clear()
        _WORKTREE_ROOTS_CACHE[key] = (time.monotonic(), list(roots))
    return roots


def _protected_worktrees(ledger: Ledger) -> list[Path]:
    """Integration worktrees of runs that are not applied yet (`apply` still needs them on disk)."""
    rows = _rows(ledger, "SELECT integration_worktree FROM runs WHERE COALESCE(integration_worktree, '') != '' "
                         "AND applied_state != 'applied'")
    return [_resolved(Path(row["integration_worktree"])) for row in rows]


def _is_protected(path: Path, protected: list[Path]) -> bool:
    return any(path == p or path in p.parents for p in protected)


def _worktree_summary(roots: list[Path], active_ids: set[str], protected: list[Path]) -> dict[str, Any]:
    out: dict[str, Any] = {"root": str(roots[0]), "roots": [str(r) for r in roots], "count": 0,
                           "cleanable_count": 0, "approx_mb": 0.0}
    budget = [20000]
    total = 0
    for root in roots:
        try:
            with os.scandir(root) as it:
                entries = [e for _, e in zip(range(500), it)]
        except OSError:
            continue
        for entry in entries:
            with suppress(OSError):
                if not entry.is_dir(follow_symlinks=False):
                    continue
                out["count"] += 1
                if not any(tid in entry.name for tid in active_ids) and not _is_protected(root / entry.name, protected):
                    out["cleanable_count"] += 1
                total += _dir_size(Path(entry.path), budget)
    out["approx_mb"] = round(total / (1024 * 1024), 2)
    return out


def _cached_worktree_summary(
    paths: OhBrosPaths, roots: list[Path], active_ids: set[str], protected: list[Path],
) -> dict[str, Any]:
    key = (
        str(paths.data_dir),
        tuple(sorted(str(r) for r in roots)),
        tuple(sorted(active_ids)),
        tuple(sorted(str(p) for p in protected)),
    )
    now = time.monotonic()
    with _WORKTREE_CACHE_LOCK:
        entry = _WORKTREE_SUMMARY_CACHE.get(key)
        if entry is not None and (now - entry[0]) < WORKTREE_SUMMARY_CACHE_TTL_S:
            return {
                "root": str(roots[0]),
                "roots": [str(r) for r in roots],
                "count": entry[1]["count"],
                "cleanable_count": entry[1]["cleanable_count"],
                "approx_mb": entry[1]["approx_mb"],
            }
    summary = _worktree_summary(roots, active_ids, protected)
    with _WORKTREE_CACHE_LOCK:
        if len(_WORKTREE_SUMMARY_CACHE) >= 64:
            _WORKTREE_SUMMARY_CACHE.clear()
        _WORKTREE_SUMMARY_CACHE[key] = (
            time.monotonic(),
            {
                "count": summary["count"],
                "cleanable_count": summary["cleanable_count"],
                "approx_mb": summary["approx_mb"],
            },
        )
    return summary


def _dir_size(root: Path, budget: list[int]) -> int:
    total, stack = 0, [root]
    while stack and budget[0] > 0:
        with suppress(OSError):
            with os.scandir(stack.pop()) as it:
                for entry in it:
                    budget[0] -= 1
                    if budget[0] <= 0:
                        break
                    with suppress(OSError):
                        if entry.is_dir(follow_symlinks=False):
                            stack.append(Path(entry.path))
                        else:
                            total += entry.stat(follow_symlinks=False).st_size
    return total


def _truncate_utf8(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8", "replace")
    if len(encoded) <= max_bytes:
        return text
    cut = _utf8_cut(encoded[:max_bytes])
    return cut.decode("utf-8", "replace")


_PROTECTED_ID_KEYS = frozenset({
    "run_id", "task_id", "agent_id", "slot_id", "state_id", "spec_digest",
    "pattern_key", "worker_bucket", "state", "role", "access", "family",
    "lane", "risk_effective", "status", "severity", "action_kind",
    "review_verdict", "review_target", "review_independence", "mode",
    "request_id", "integration_branch", "base_commit", "rollback_ref",
})


def _shrink_strings(obj: Any, max_bytes: int, *, max_list: int | None = None) -> Any:
    if isinstance(obj, str):
        return _truncate_utf8(obj, max_bytes)
    if isinstance(obj, list):
        items = obj[:max_list] if max_list is not None else obj
        return [_shrink_strings(item, max_bytes, max_list=max_list) for item in items]
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k in _PROTECTED_ID_KEYS and isinstance(v, str):
                out[k] = v
            else:
                out[k] = _shrink_strings(v, max_bytes, max_list=max_list)
        return out
    return obj


QUEUE_PAGE_MAX_BYTES = 256 * 1024
_QUEUE_STATES = ("queued", "deferred", "running", "handed_off", "deleted")
_CARD_FIELDS = (
    "item_id", "state", "revision", "sort_key", "norm_project_root", "subdir_hint", "defer_reason",
    "edit_lock_until", "edit_owner", "outcome", "conversation_id", "run_id", "scope_released",
    "requeue_requested", "updated_at", "dispatch_phase", "isolation_path", "isolation_ref", "replaced_item_id",
    "last_verified_ok",
)


def _queue_counts(ledger: Ledger) -> dict[str, int]:
    counts = dict.fromkeys(_QUEUE_STATES, 0)
    for row in _rows(ledger, "SELECT state, COUNT(*) AS n FROM queue_items GROUP BY state"):
        if row["state"] in counts:
            counts[row["state"]] = row["n"]
    return counts


def _queue_error(code: str, message: str, *, refresh: bool = False) -> dict[str, Any]:
    return {"ok": False, "error": code, "message": message, "refresh": refresh}


def _queue_entry(paths: OhBrosPaths | None, project_root: str | None, *, mcp: bool = False) -> Ledger:
    from oh_bros.queue import ag_bridge, dispatcher

    ledger = Ledger(_paths(paths).db_path)
    if mcp and (root := project_root or os.environ.get("ANTIGRAVITY_PROJECT_ROOT")) and all(
        os.environ.get("ANTIGRAVITY_" + key) for key in ("PROJECT_ID", "LS_ADDRESS", "CSRF_TOKEN")
    ) and (os.environ.get("ANTIGRAVITY_WINDOW_PID") or os.environ.get("ANTIGRAVITY_PID")):
        # Only refresh an already verified matching window. Never use tool arguments as credentials.
        with suppress(OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            ag_bridge.refresh_bridge(ledger, root, source="stdio")
    dispatcher.quick_check_and_wake(ledger)
    return ledger


def _queue_policy(row: dict[str, Any]) -> dict[str, Any]:
    keys = ("norm_project_root", "paused", "p4_staging_client") if "norm_project_root" in row else (
        "max_concurrent", "paused", "cooldown_until", "cooldown_reason",
    )
    return {**{k: row[k] for k in keys}, "paused": bool(row["paused"]),
            "revision": row["updated_at"], "updated_at": row["updated_at"]}


def _queue_card(row: dict[str, Any], blockers: list[str], *, preview_bytes: int) -> dict[str, Any]:
    card = {k: row[k] for k in _CARD_FIELDS}
    prompt = row["prompt"]
    title = prompt.partition("\n")[0].strip()
    for field, value, budget in (("title", title, 192), ("prompt_preview", prompt, preview_bytes)):
        card[field] = _truncate_utf8(value, budget)
        card[field + "_truncated"] = len(card[field]) < len(value)
    ignored = _loads_list(row["ignored_blockers_json"])
    for field, ids in (("blockers", blockers), ("ignored_blockers", ignored)):
        shown: list[str] = []
        remaining = min(4096, preview_bytes)
        for key in ids:
            if not isinstance(key, str) or (remaining := remaining - _size(key) - 2) < 0:
                break
            shown.append(key)
        card[field] = shown
        card[field + "_truncated"] = len(shown) != len(ids)
    card["truncated"] = any(v for k, v in card.items() if k.endswith("_truncated"))
    actions: list[str] = []
    if row["state"] in ("queued", "deferred"):
        if (row["edit_lock_until"] or "") > utc_now_iso().replace("+00:00", "Z"):
            actions = ["renew", "save", "cancel"]
        else:
            actions = ["acquire", "reorder", "top", "delete"]
            actions.append("unhold" if row["defer_reason"] == "manual_hold" else "hold")
            if blockers and row["defer_reason"] == "waiting_conflict":
                actions.append("unlock")
    elif row["state"] == "running":
        actions = ["requeue"] if row["requeue_requested"] else ["verify", "requeue"]
    elif row["state"] == "handed_off" and not row["scope_released"]:
        actions = ["verify", "merge", "release"]
    card["actions"] = actions
    return card


def _queue_page(
    ledger: Ledger, cursor: str | None, limit: int, state_filter: str | None, project_root: str | None, budget: int,
) -> dict[str, Any]:
    from oh_bros.queue.ag_bridge import get_binding
    from oh_bros.queue.conflict import WorkspaceConditions, _Recheck
    from oh_bros.queue.dispatcher import resolve_queue_workspace

    if type(limit) is not int or not 1 <= limit <= 100:
        return _queue_error("invalid_limit", "limit must be between 1 and 100")
    if state_filter is not None and state_filter not in _QUEUE_STATES:
        return _queue_error("invalid_state_filter", "Use a queue state or omit state_filter")
    root = resolve_queue_workspace(ledger, project_root).norm_project_root if project_root else None
    filters = (state_filter, state_filter, root, root)
    where = "(? IS NULL OR state=?) AND (? IS NULL OR norm_project_root=?)"
    stale = _queue_error("cursor_stale", "Refresh from the first page", refresh=True)
    after = None
    if cursor is not None:
        try:
            after = json.loads(cursor)
        except (TypeError, ValueError, RecursionError):
            return stale
        if not (isinstance(after, list) and len(after) == 3 and type(after[1]) is int and isinstance(after[2], str)):
            return stale

    # Hash only membership and order, never prompts. The anchor and page share one SQLite snapshot.
    with ledger._tx() as conn:
        digest = hashlib.sha256(json.dumps([state_filter, root]).encode())
        anchor_found = after is None
        for key in conn.execute(
            f"SELECT sort_key,item_id,state FROM queue_items WHERE {where} ORDER BY sort_key,item_id", filters,
        ):
            digest.update(json.dumps(tuple(key)).encode())
            if after and key[0] == after[1] and key[1] == after[2]:
                anchor_found = True
        version = digest.hexdigest()
        if after and (not anchor_found or after[0] != version):
            return stale
        config = _queue_policy(dict(conn.execute("SELECT * FROM queue_global_config").fetchone()))
        config["cooldown_reason"] = _truncate_utf8(config["cooldown_reason"], min(1024, budget // 16))
        policies: list[dict[str, Any]] = []
        items: list[dict[str, Any]] = []
        page = {"ok": True, "global_config": config, "workspaces": policies, "workspaces_truncated": False,
                "items": items, "list_version": version, "next_cursor": None}
        policy_bytes = 0
        for policy in conn.execute(
            """SELECT * FROM queue_workspace_policies WHERE (? IS NULL OR norm_project_root=?)
               ORDER BY norm_project_root""", (root, root),
        ):
            entry = _queue_policy(dict(policy))
            entry["binding_ready"] = get_binding(ledger.db_path.parent, entry["norm_project_root"]) is not None
            policy_bytes += _size(entry) + 2
            if policy_bytes > budget // 3:
                page["workspaces_truncated"] = True
                break
            policies.append(entry)

        preview = min(8192, budget // 8)
        params: tuple[Any, ...] = filters
        if after:
            where += " AND (sort_key,item_id) > (?,?)"
            params += tuple(after[1:])
        fields = ",".join(_CARD_FIELDS)
        rows = conn.execute(
            f"""SELECT {fields},ignored_blockers_json,base_fingerprint,substr(prompt,1,?) AS prompt
                FROM queue_items WHERE {where} ORDER BY sort_key,item_id LIMIT ?""",
            (preview + 1, *params, limit + 1),
        ).fetchall()
        checks: dict[str, _Recheck] = {}
        # Replace the serialized null cursor with the exact cursor after each accepted key.
        used = _size(page) - len("null")
        for i, raw in enumerate(rows[:limit]):
            row = dict(raw)
            norm = row["norm_project_root"]
            blockers = []
            if row["state"] in ("queued", "deferred"):
                if norm not in checks:
                    checks[norm] = _Recheck(conn, norm, WorkspaceConditions())
                blockers = checks[norm].blockers(row)
            nxt = json.dumps([version, row["sort_key"], row["item_id"]]) if i + 1 < len(rows) else None
            size = preview
            while True:
                card = _queue_card(row, blockers, preview_bytes=size)
                added = _size(card) + (2 if items else 0)
                if used + added + _size(nxt) <= budget:
                    break
                if items:
                    return page
                if not size:
                    return _queue_error("item_too_large", "Queue item metadata exceeds page budget")
                size //= 2
            items.append(card)
            used += added
            page["next_cursor"] = nxt
        return page


def queue_snapshot(
    cursor: str | None = None, limit: int = 25, state_filter: str | None = None, project_root: str | None = None,
    *, paths: OhBrosPaths | None = None, mcp: bool = False,
) -> dict[str, Any]:
    from oh_bros.storage.artifacts import MCP_MAX_BYTES

    try:
        ledger = _queue_entry(paths, project_root, mcp=mcp)
        # Leave room for the app's compact text and CallToolResult envelope.
        return _queue_page(ledger, cursor, limit, state_filter, project_root,
                           MCP_MAX_BYTES if mcp else QUEUE_PAGE_MAX_BYTES - 512)
    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError):
        return _queue_error("queue_unavailable", "Could not read the queue")


def queue_mutate(
    action: str, *, item_id: str | None = None, expected_revision: int | str | None = None,
    project_root: str | None = None, prompt: str = "", owner: str = "", ttl: int = 120,
    before_id: str | None = None, blocker: str | None = None, max_concurrent: int | None = None,
    p4_staging_client: str | None = None, changelist: str | None = None,
    confirm_release: bool = False, confirm_destroy: bool = False,
    paths: OhBrosPaths | None = None, source: str = "ui",
) -> dict[str, Any]:
    """Shared mutation boundary. UI writes must refer to the version displayed in the app."""
    from oh_bros.queue import conflict, delivery, dispatcher

    try:
        ledger = _queue_entry(paths, project_root, mcp=source == "mcp")
        action = {"add": "enqueue", "edit": "acquire", "edit_start": "acquire", "edit_renew": "renew",
                  "edit_cancel": "cancel", "edit_save": "save", "reorder": "move"}.get(action, action)
        if action == "watch" and source == "cli":
            dispatcher.Watcher(ledger).run()
            return {"ok": True}
        if action == "release" and confirm_release is not True:
            return _queue_error("confirm_release_required", "Release ends cleanup protection without merging.")
        if action == "requeue" and confirm_destroy is not True:
            return _queue_error("confirm_destroy_required", "Requeue destroys the conversation and isolated work.")
        if project_root is not None and not project_root.strip():
            return _queue_error("invalid_project_root", "Provide a workspace path")
        if action in ("config", "pause", "resume"):
            if action == "config":
                if not ((type(max_concurrent) is int and max_concurrent in (1, 2) and project_root is None
                         and p4_staging_client is None) or
                        (project_root and p4_staging_client and p4_staging_client.strip() and max_concurrent is None)):
                    return _queue_error("invalid_config", "Set global max_concurrent (1 or 2) or workspace p4_staging_client")
            elif max_concurrent is not None or p4_staging_client is not None:
                return _queue_error("invalid_config", "Use config to change settings")
            norm = dispatcher.resolve_queue_workspace(ledger, project_root).norm_project_root if project_root else None
            policy = ledger.get_queue_workspace_policy(norm) if norm else ledger.get_queue_global_config()
            if not policy:
                return _queue_error("unknown_workspace", "No queue policy for this workspace")
            if expected_revision is None and source != "ui":
                expected_revision = policy["updated_at"]
            if not isinstance(expected_revision, str) or expected_revision != policy["updated_at"]:
                return _queue_error("stale_revision", "Refresh the queue policy and retry", refresh=True)
            updated = dispatcher.configure_queue(
                ledger, expected_revision=expected_revision, paused=None if action == "config" else action == "pause",
                max_concurrent=max_concurrent, norm_project_root=norm, p4_staging_client=p4_staging_client,
            )
            dispatcher.quick_check_and_wake(ledger)
            return {"ok": True, "config": _queue_policy(updated)}

        result: dict[str, Any] = {"ok": True}
        if action == "enqueue":
            if not project_root or not Path(project_root).expanduser().is_dir() or not prompt.strip():
                return _queue_error("invalid_enqueue", "An existing workspace and non-empty prompt are required")
            row = dispatcher.enqueue_item(ledger, project_root, prompt)
        else:
            if action not in ("acquire", "renew", "cancel", "save", "move", "top", "hold", "unhold", "unlock",
                              "delete", "verify", "merge", "release", "requeue"):
                return _queue_error("unknown_action", "Unknown queue operation")
            if not item_id or not (current := ledger.get_queue_item(item_id)):
                return _queue_error("unknown_item", "Refresh the queue and select a card", refresh=True)
            if expected_revision is None and source != "ui" and action not in ("save", "renew", "cancel"):
                expected_revision = current["revision"]
            if type(expected_revision) is not int:
                return _queue_error("revision_required", "Refresh and pass the card revision", refresh=True)
            if current["revision"] != expected_revision and not (action == "requeue" and current["state"] == "deleted"):
                return _queue_error("stale_revision", "Refresh the card and retry", refresh=True)
            if action == "verify":
                row = delivery.verify_queue_item_isolation(ledger, item_id, expected_revision=expected_revision)
            elif action == "merge":
                result["receipt"] = delivery.merge_handed_off_item(
                    ledger, item_id, expected_revision=expected_revision, pending_cl=changelist,
                )
                row = dispatcher._card(ledger, item_id)
            elif action == "release":
                conflict.release_scope(ledger, item_id, expected_revision=expected_revision)
                dispatcher._wake(ledger)
                row = dispatcher._card(ledger, item_id)
                result["message"] = "Scope released. Cleanup protection has ended. No merge was performed."
            elif action == "requeue":
                row = dispatcher.delete_and_requeue_running_item(
                    ledger, item_id, expected_revision=expected_revision, owner=owner or uuid.uuid4().hex,
                )
                if row["state"] == "running":
                    result = _queue_error("requeue_pending", "Destruction unconfirmed. Refresh and retry.", refresh=True)
                elif source == "ui" and row["edit_owner"] and current["state"] == "running":
                    # The replacement opens in the editor. Never save a truncated preview as its prompt.
                    result["prompt"] = row["prompt"]
            elif action == "unlock":
                if not blocker:
                    return _queue_error("blocker_required", "Select one blocking card")
                row = conflict.unlock_blocker(ledger, item_id, blocker, expected_revision=expected_revision)
                dispatcher._wake(ledger)
            else:
                if action == "acquire" and not owner:
                    owner = uuid.uuid4().hex
                row = dispatcher.mutate_candidate(
                    ledger, item_id, "release" if action == "cancel" else action, expected_revision=expected_revision,
                    owner=owner, ttl=ttl, prompt=prompt, before_id=before_id,
                )
                if action == "acquire" and source != "mcp":
                    result["prompt"] = row["prompt"]
        # An entry probe can finish before the first card is committed.
        dispatcher.quick_check_and_wake(ledger)
        blockers = conflict.find_blockers(ledger, row["item_id"]) if row["state"] in ("queued", "deferred") else []
        result["item"] = _queue_card(row, blockers, preview_bytes=256 if source == "mcp" else 8192)
        return result
    except ConflictError as exc:
        code = "stale_revision" if "stale" in str(exc) else "queue_conflict"
        return _queue_error(code, f"{str(exc)[:1024]}. Refresh and retry.", refresh=True)
    except (TypeError, ValueError, OverflowError):
        return _queue_error("invalid_argument", "Check the queue operation arguments")
    except (OSError, RuntimeError, sqlite3.Error, subprocess.SubprocessError):
        return _queue_error("queue_unavailable", "Queue operation failed. Refresh before retrying.", refresh=True)


def _fit_snapshot(payload: dict[str, Any], limit: int = SNAPSHOT_MAX_BYTES) -> dict[str, Any]:
    """Degrade deterministically until the snapshot fits the MCP App structured-content budget."""
    selected = payload.get("selected_run")
    sel = selected if isinstance(selected, dict) else {}

    def drop_audit() -> None:
        payload["audit"] = None

    def drop_live() -> None:
        for item in (*sel.get("tasks", []), *payload.get("active_workers", [])):
            if isinstance(item, dict):
                item["live_state"] = None

    def trim_lists() -> None:
        if "decisions" in sel and isinstance(sel["decisions"], list):
            sel["decisions"] = sel["decisions"][:10]
        if "integrations" in sel and isinstance(sel["integrations"], list):
            sel["integrations"] = sel["integrations"][-10:]
        telemetry = payload.get("telemetry")
        if isinstance(telemetry, dict) and isinstance(telemetry.get("by_agent"), list):
            telemetry["by_agent"] = telemetry["by_agent"][:20]
        for agent in payload.get("agents", []):
            if isinstance(agent, dict):
                for tier in agent.get("tiers", []):
                    if isinstance(tier, dict) and isinstance(tier.get("models"), list):
                        tier["models"] = tier["models"][:5]

    def trim_rows() -> None:
        if isinstance(payload.get("runs"), list):
            payload["runs"] = payload["runs"][:10]
        if isinstance(payload.get("active_workers"), list):
            payload["active_workers"] = payload["active_workers"][:30]
            for worker in payload["active_workers"]:
                if isinstance(worker, dict) and isinstance(worker.get("write_scope"), list):
                    worker["write_scope"] = worker["write_scope"][:20]
        if "tasks" in sel and isinstance(sel["tasks"], list):
            sel["tasks"] = sel["tasks"][:60]
            for task in sel["tasks"]:
                if isinstance(task, dict):
                    for list_key in ("diff_files", "write_scope", "scope_leases", "depends_on"):
                        if isinstance(task.get(list_key), list):
                            task[list_key] = task[list_key][:20]
                    if isinstance(task.get("ratchet_events"), list):
                        task["ratchet_events"] = task["ratchet_events"][:10]

    def shrink_content(
        max_bytes: int, max_runs: int, max_workers: int, max_tasks: int, max_agents: int, *, max_list: int,
    ) -> None:
        if isinstance(payload.get("runs"), list):
            payload["runs"] = _shrink_strings(payload["runs"][:max_runs], max_bytes, max_list=max_list)
        if isinstance(payload.get("active_workers"), list):
            payload["active_workers"] = _shrink_strings(
                payload["active_workers"][:max_workers], max_bytes, max_list=max_list,
            )
        if isinstance(payload.get("agents"), list):
            payload["agents"] = _shrink_strings(payload["agents"][:max_agents], max_bytes, max_list=max_list)
        if isinstance(payload.get("selected_run"), dict):
            cur_sel = payload["selected_run"]
            if isinstance(cur_sel.get("tasks"), list):
                cur_sel["tasks"] = cur_sel["tasks"][:max_tasks]
            payload["selected_run"] = _shrink_strings(cur_sel, max_bytes, max_list=max_list)
        for key in ("policy", "telemetry"):
            if key in payload:
                payload[key] = _shrink_strings(payload[key], max_bytes, max_list=max_list)

    def trim_metadata() -> None:
        conc = payload.get("concurrency")
        if isinstance(conc, dict) and _size(conc) > 4096:
            payload["concurrency"] = {
                k: conc[k]
                for k in ("max_global", "max_per_account", "active_slots", "queued_count")
                if k in conc
            }
            payload["concurrency"]["per_channel"] = {}
        policy = payload.get("policy")
        if isinstance(policy, dict) and _size(policy) > 4096:
            err = policy.get("error")
            payload["policy"] = {
                "compact": {},
                "full": {},
                "error": _truncate_utf8(str(err), 256) if err else None,
                "warnings": [],
            }
        paths_obj = payload.get("paths")
        if isinstance(paths_obj, dict) and _size(paths_obj) > 4096:
            payload["paths"] = {}
        telemetry = payload.get("telemetry")
        if isinstance(telemetry, dict) and _size(telemetry.get("worktrees")) > 4096:
            telemetry["worktrees"] = {}

    def emergency_trim() -> None:
        payload["runs"] = []
        payload["active_workers"] = []
        payload["agents"] = []
        payload["selected_run"] = None
        payload["audit"] = None
        payload["paths"] = {}
        payload["policy"] = {}
        payload["concurrency"] = {}
        payload["telemetry"] = {"totals": {}, "by_agent": [], "worktrees": {}}

    steps = (
        drop_audit,
        drop_live,
        trim_lists,
        trim_rows,
        lambda: shrink_content(1024, 10, 30, 60, 20, max_list=20),
        lambda: shrink_content(256, 5, 10, 20, 10, max_list=10),
        lambda: shrink_content(64, 3, 5, 5, 5, max_list=5),
        trim_metadata,
        emergency_trim,
    )
    for step in steps:
        if _size(payload) <= limit:
            break
        payload["truncated"] = True
        step()

    if _size(payload) > limit:
        raw_counts = payload.get("summary_counts")
        safe_counts: dict[str, int] = {
            k: 0 for k in (
                "running", "queued", "needs_decision", "cli_running",
                "native_dispatched", "prepared_pending", "native_active",
                "failed", "open_breakers",
            )
        }
        if isinstance(raw_counts, dict):
            for k in safe_counts:
                v = raw_counts.get(k)
                if isinstance(v, int) and not isinstance(v, bool):
                    safe_counts[k] = v
        raw_version = payload.get("version")
        safe_version = _truncate_utf8(str(raw_version), 32) if raw_version is not None else __version__
        raw_overview = payload.get("overview_summary")
        safe_overview = raw_overview if isinstance(raw_overview, dict) else {}
        minimal: dict[str, Any] = {
            "ok": bool(payload.get("ok", True)),
            "version": safe_version,
            "truncated": True,
            "paths": {},
            "policy": {},
            "concurrency": {},
            "summary_counts": safe_counts,
            "queue_counts": payload.get("queue_counts", dict.fromkeys(_QUEUE_STATES, 0)),
            "overview_summary": _shrink_strings(safe_overview, 256, max_list=20),
            "active_workers": [],
            "selected_run": None,
            "runs": [],
            "agents": [],
            "telemetry": {"totals": {}, "by_agent": [], "worktrees": {}},
            "audit": None,
        }
        if _size(minimal) > limit:
            minimal["summary_counts"] = {}
        payload.clear()
        payload.update(minimal)
    return payload


def _peek_selected_project_root(db_path: Path, wanted: str | None, project_root: str | None) -> str | None:
    """Resolve the selected run's project_root strictly read-only without instantiating `Ledger()`."""
    if not db_path.is_file():
        return None
    norm: str | None = None
    if project_root:
        with suppress(OSError, ValueError):
            norm = normalize_project_root(project_root)
    try:
        uri = f"{db_path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=1.0)) as conn:
            conn.row_factory = sqlite3.Row
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "runs" not in tables:
                return None
            if wanted is not None:
                row = conn.execute("SELECT project_root FROM runs WHERE run_id = ?", (wanted,)).fetchone()
                return str(row["project_root"]) if row and row["project_root"] else None
            run_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(runs)")}
            sel_norm = "norm_project_root" if "norm_project_root" in run_cols else "NULL AS norm_project_root"
            raw_runs = conn.execute(
                f"SELECT run_id, project_root, {sel_norm} FROM runs ORDER BY updated_at DESC LIMIT ?",
                (200 if norm else 30,),
            ).fetchall()
            matched: list[dict[str, Any]] = []
            for r in raw_runs:
                pr = str(r["project_root"] or "")
                r_norm = str(r["norm_project_root"] or "")
                if norm:
                    cmp_norm = r_norm or (normalize_project_root(pr) if pr else "")
                    if cmp_norm != norm:
                        continue
                matched.append({"run_id": str(r["run_id"]), "project_root": pr})
                if len(matched) >= 30:
                    break
            if not matched:
                return None
            counts: dict[str, dict[str, int]] = {}
            if "tasks" in tables:
                for row in conn.execute("SELECT run_id, state, COUNT(*) AS n FROM tasks GROUP BY run_id, state"):
                    bucket = counts.setdefault(str(row["run_id"]), {})
                    bucket[str(row["state"])] = bucket.get(str(row["state"]), 0) + int(row["n"])
            for item in matched:
                c = counts.get(item["run_id"], {})
                if any(n for state, n in c.items() if state not in (*_SETTLED_STATES, "total")):
                    return str(item["project_root"]) or None
            return str(matched[0]["project_root"]) or None
    except (sqlite3.Error, OSError, ValueError):
        return None


def _overview_summary(state_totals: dict[str, int], *, native_prepared: int,
                      selected_counts: dict[str, int], agents: list[dict[str, Any]]) -> dict[str, Any]:
    """Pre-truncation authoritative counts for the dashboard overview header.

    `running_count` counts strictly `state == "running"` ledger tasks — queued CLI work is never double-counted.
    """
    installed_cli = [
        a for a in agents
        if a.get("executor") == "cli" and not str(a.get("agent_id") or "").startswith("native:")
        and a.get("health") != "absent" and not a.get("disabled")
    ]
    issue_agents = [
        {"agent_id": a["agent_id"], "display_name": a.get("display_name"), "status": ss.get("status"),
         "label_zh": ss.get("label_zh"), "action_kind": ss.get("action_kind")}
        for a in installed_cli
        if (ss := a.get("status_summary") or {}).get("status") in _ISSUE_STATUSES
    ]
    return {
        "running_count": state_totals.get("running", 0),
        "queued_count": state_totals.get("queued", 0) + native_prepared,
        "selected_attention_count": selected_counts.get("needs_decision", 0) + selected_counts.get("failed", 0),
        "global_attention_count": state_totals.get("needs_decision", 0) + state_totals.get("failed", 0),
        "agents_ready": sum(1 for a in installed_cli if (a.get("status_summary") or {}).get("status") == "ready"),
        "agents_total": len(installed_cli),
        "agents_issue_count": len(issue_agents),
        "issue_agents": issue_agents[:20],
    }


def build_snapshot(run_id: str | None = None, project_root: str | None = None, *,
                   paths: OhBrosPaths | None = None) -> dict[str, Any]:
    paths = _paths(paths)
    wanted: str | None = None
    if run_id is not None and str(run_id).strip():
        try:
            wanted = task_ops._validated_run_id(str(run_id).strip(), paths)
        except (ValueError, TypeError) as exc:
            return {"ok": False, "error": str(exc)}

    selected_project_root = _peek_selected_project_root(paths.db_path, wanted, project_root)
    audit = audit_module.compute_audit_report(paths.db_path, repo=selected_project_root)

    ledger = Ledger(paths.db_path)
    view = _View(paths, ledger)

    policy, prefs, policy_err = load_routing_policy_safe(paths)
    records = _discover(ledger, paths)
    router = _router(ledger, paths)
    warnings = [] if policy_err else policy_warnings(policy, prefs, records)
    if not policy_err and not policy.is_default() and router is not None:
        warnings += [f"{r['role']}: {r['degraded']}" for r in simulate_routes(router, records, paths=paths) if not r["ok"]]

    leases = ledger.list_active_leases()
    queue = ledger.list_lease_queue()
    lease_map = {(str(lease["task_id"]), int(lease.get("attempt") or 0)): lease for lease in leases}
    active = _active_rows(ledger)
    positions = _queue_positions(queue)
    workers = [_worker_view(view, row, lease_map, positions) for row in active]

    counts = _task_counts(ledger)
    norm = None
    if project_root:
        with suppress(OSError, ValueError):
            norm = normalize_project_root(project_root)
    runs: list[dict[str, Any]] = []
    for run in ledger.list_runs(limit=200 if norm else 30):
        if norm and (run.get("norm_project_root") or normalize_project_root(run["project_root"])) != norm:
            continue
        runs.append(_run_view(paths, run, counts.get(str(run["run_id"]), _empty_counts())))
        if len(runs) >= 30:
            break

    selected: dict[str, Any] | None = None
    if wanted is not None:
        run_row = ledger.get_run(wanted)
        if run_row is None:
            return {"ok": False, "error": f"Run '{wanted}' not found."}
        selected = selected_run_view(view, run_row, counts.get(wanted, _empty_counts()))
    elif (picked := _pick_run(runs)) is not None:
        base = {k: v for k, v in picked.items() if k not in ("mission_ref", "task_counts")}
        selected = selected_run_view(view, base, picked["task_counts"])

    breakers = ledger.list_breakers()
    disabled_raw = prefs.get("disabled_agents")
    disabled = {str(a) for a in disabled_raw} if isinstance(disabled_raw, list) else set()
    agents = [agent_view(view, r, policy=policy, prefs=prefs, router=router, breakers=breakers, disabled=disabled)
              for r in records]

    state_totals: dict[str, int] = {}
    for per_run in counts.values():
        for state, n in per_run.items():
            state_totals[state] = state_totals.get(state, 0) + n
    telemetry = ledger.list_telemetry_summary(limit_recent=0)
    active_ids = {str(row["task_id"]) for row in active} | {str(lease["task_id"]) for lease in leases
                                                            if lease.get("task_id")}
    selected_project = ((selected or {}).get("run") or {}).get("project_root")
    roots = _cached_worktree_roots(paths, [project_root, selected_project, *(w["project_root"] for w in workers),
                                           *_recent_project_roots(ledger)])
    cli_running = sum(1 for w in workers if w["worker_bucket"] == "cli_running")
    native_dispatched = sum(1 for w in workers if w["worker_bucket"] == "native_dispatched")
    prepared_pending = sum(1 for w in workers if w["worker_bucket"] == "prepared_pending")
    native_prepared = _rows(ledger, "SELECT COUNT(*) AS n FROM tasks WHERE state = 'prepared' AND agent_id LIKE 'native:%'")[0]["n"]
    selected_counts = selected["run"]["task_counts"] if selected else {}
    overview_summary = _overview_summary(state_totals, native_prepared=native_prepared,
                                         selected_counts=selected_counts, agents=agents)
    payload = {
        "ok": True,
        "version": __version__,
        "server_time": utc_now_iso(),
        "initial_tab": "monitor",
        "overview_summary": overview_summary,
        "queue_counts": _queue_counts(ledger),
        "paths": {"data_dir": str(paths.data_dir), "config_dir": str(paths.config_dir),
                  "worktree_root": str(roots[0])},
        "policy": {"compact": {} if policy_err else policy.compact_dict(), "full": policy.model_dump(mode="json"),
                   "error": policy_err, "warnings": warnings},
        "concurrency": _concurrency(paths, leases, queue),
        "summary_counts": {
            "running": state_totals.get("running", 0),
            "queued": state_totals.get("queued", 0),
            "needs_decision": state_totals.get("needs_decision", 0),
            "cli_running": cli_running,
            "native_dispatched": native_dispatched,
            "prepared_pending": prepared_pending,
            "native_active": native_dispatched + prepared_pending,
            "failed": state_totals.get("failed", 0),
            "open_breakers": sum(1 for b in breakers if b.state == BreakerState.OPEN),
        },
        "active_workers": workers,
        "runs": runs,
        "selected_run": selected,
        "agents": agents,
        "audit": audit,
        "telemetry": {"totals": telemetry.get("totals", {}), "by_agent": telemetry.get("by_agent", [])[:100],
                      "worktrees": _cached_worktree_summary(paths, roots, active_ids, _protected_worktrees(ledger))},
    }
    return _fit_snapshot(jsonable(payload))


def dashboard_summary(snapshot: dict[str, Any]) -> str:
    """Concise text for the model (the full snapshot travels in `structured_content`)."""
    if not snapshot.get("ok"):
        return f"Oh-Bros dashboard error: {snapshot.get('error')}"
    counts = snapshot["summary_counts"]
    selected = (snapshot.get("selected_run") or {}).get("run") or {}
    parts = [f"{counts['running']} running", f"{counts['queued']} queued", f"{counts['needs_decision']} needs_decision",
             f"{counts['native_active']} native active", f"{counts['failed']} failed",
             f"{counts['open_breakers']} open breakers"]
    text = f"Oh-Bros v{snapshot['version']} dashboard opened: " + ", ".join(parts)
    text += f"; {len(snapshot.get('runs', []))} runs, {len(snapshot.get('agents', []))} agents"
    if selected:
        text += f"; selected run {selected.get('run_id')} ({selected.get('applied_state', 'unapplied')})"
    if snapshot["policy"].get("error"):
        text += f". Policy error: {str(snapshot['policy']['error'])[:200]}"
    return text + "."


# ─────────────────────────────────────────────────────────────────────────────
# Task detail
# ─────────────────────────────────────────────────────────────────────────────


def _utf8_cut(raw: bytes) -> bytes:
    """Drop a trailing incomplete UTF-8 sequence so the next page starts on a character boundary."""
    for back in range(1, min(4, len(raw)) + 1):
        byte = raw[-back]
        if byte & 0xC0 != 0x80:
            need = 1 if byte < 0x80 else 2 if byte >> 5 == 0b110 else 3 if byte >> 4 == 0b1110 else 4
            return raw if need <= back else raw[:-back]
    return raw


def read_page(ref: Any, runs_dir: Path, offset: int, limit: int) -> dict[str, Any]:
    """Bounded artifact page with `oh_bros_artifact` containment / sensitive-file rules."""
    page: dict[str, Any] = {"text": "", "offset": max(0, offset), "total_bytes": 0, "has_more": False}
    try:
        target = Path(str(ref)).expanduser().resolve()
        runs_root = runs_dir.resolve()
    except (OSError, RuntimeError, ValueError):
        return {**page, "error": "Access denied: invalid artifact path."}
    if runs_root not in target.parents:
        return {**page, "error": "Access denied: artifact path must reside inside the Oh-Bros runs directory."}
    if is_arena_unblind_artifact(target, runs_root):
        return {**page, "error": "Access denied: artifact is host-sealed."}
    if is_sensitive_artifact(target) or is_secret_bearing_artifact(target, runs_root):
        return {**page, "error": "Access denied: ledger databases, overlays, snapshots and secrets are not readable."}
    try:
        if not target.is_file():
            return {**page, "exists": False}
        total = target.stat().st_size
        with target.open("rb") as fh:
            fh.seek(page["offset"])
            raw = fh.read(max(1, min(limit, _MAX_PAGE_BYTES)))
    except OSError as exc:
        return {**page, "error": f"Failed to read artifact: {exc}"}
    if page["offset"] + len(raw) < total:
        raw = _utf8_cut(raw) or raw
    end = page["offset"] + len(raw)
    return {"text": raw.decode("utf-8", errors="replace"), "offset": page["offset"], "total_bytes": total,
            "has_more": end < total, "next_offset": end if end < total else None}


def _file_entries(row: dict[str, Any], run: dict[str, Any] | None, rels: list[str]) -> list[dict[str, Any]]:
    bases: list[Path] = []
    for raw in (row.get("worktree_path"), (run or {}).get("project_root")):
        with suppress(OSError, RuntimeError, ValueError):
            if raw and Path(raw).is_dir():
                bases.append(Path(raw).resolve())
    entries = []
    for rel in rels[:200]:
        entry: dict[str, Any] = {"path": rel, "file_uri": None, "exists": False}
        for base in bases:
            try:
                candidate = (base / rel).resolve()
            except (OSError, RuntimeError, ValueError):
                continue
            if base not in candidate.parents:
                continue  # never hand out URIs escaping the worktree / project root
            if candidate.exists():
                entry.update(file_uri=candidate.as_uri(), exists=True)
                break
            entry["file_uri"] = entry["file_uri"] or candidate.as_uri()
        entries.append(entry)
    return entries


def task_detail(run_id: str, task_id: str, since_seq: int = 0, include_diff: bool = False,
                include_report: bool = False, diff_offset: int = 0, diff_limit: int = 32768, *,
                paths: OhBrosPaths | None = None) -> dict[str, Any]:
    paths = _paths(paths)
    try:
        run_id = task_ops._validated_run_id(run_id, paths)
        since, offset, limit = int(since_seq or 0), int(diff_offset or 0), int(diff_limit or 32768)
    except (ValueError, TypeError) as exc:
        return {"ok": False, "error": str(exc)}
    ledger = Ledger(paths.db_path)
    row = ledger.get_task(str(task_id))
    if row is None or row["run_id"] != run_id:
        return {"ok": False, "error": f"Task '{task_id}' not found in run '{run_id}'."}
    view = _View(paths, ledger)
    run = ledger.get_run(run_id)
    obs, claimed = _result_parts(row)
    attempt_dir = _attempt_dir(paths, row)
    live = read_live_state(attempt_dir) if attempt_dir else None
    events = read_live_events(attempt_dir, since_seq=since, limit=200) if attempt_dir else []
    if attempt_dir and since > 0 and not events:
        tail = read_live_events(attempt_dir, since_seq=0, limit=1)
        if tail and tail[-1]["seq"] < since:  # cursor from an earlier (longer) attempt: replay this one
            since = 0
            events = read_live_events(attempt_dir, since_seq=0, limit=200)
    brief = _brief(row)
    checks = [c for c in obs.get("checks") or [] if isinstance(c, dict)]
    findings = [f for f in claimed.get("findings") or [] if isinstance(f, dict)]

    def _check_view(c: dict[str, Any]) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "id": c.get("id"),
            "command": c.get("cmd"),
            "passed": bool(c.get("passed")),
            "exit_code": c.get("exit_code"),
            "excerpt": str(c.get("excerpt") or "")[:2000],
        }
        if c.get("mode"):
            entry["mode"] = str(c["mode"])
        if c.get("baseline_exit_code") is not None:
            entry["baseline_exit_code"] = c["baseline_exit_code"]
        return entry

    def artifact(key: str, name: str, page_offset: int, page_limit: int) -> dict[str, Any] | None:
        ref = obs.get(key) or (attempt_dir / name if attempt_dir else None)
        return read_page(ref, paths.runs_dir, page_offset, page_limit) if ref else None

    raw_liveness = obs.get("liveness_diagnostics")
    liveness_diagnostics = raw_liveness if isinstance(raw_liveness, dict) and raw_liveness else None

    return {
        "ok": True,
        "task": task_view(view, row, _scope_map(ledger, run_id)),
        "brief": brief.model_dump(mode="json") if brief else None,
        "live_state": live,
        "events": events,
        "last_seq": events[-1]["seq"] if events else since,
        "files": _file_entries(row, run, _changed_files(obs, live)),
        "checks": [_check_view(c) for c in checks],
        "findings": [{"severity": f.get("severity"), "category": f.get("kind"), "location": f.get("location"),
                      "message": f.get("detail")} for f in findings[:200]],
        "open_questions": _strs(claimed.get("open_questions"), 50),
        "reverted_files": _strs(obs.get("reverted_violations")),
        "decisions": ledger.list_decisions(run_id, task_id=str(task_id), limit=50),
        "review_verdict": obs.get("review_verdict"),
        "review_target": obs.get("review_target") if obs.get("review_target") is not None else (brief.review_target if brief else None),
        "review_independence": obs.get("review_independence"),
        "budget_violations": _strs(obs.get("budget_violations")),
        "added_lines": obs.get("added_lines"),
        "removed_lines": obs.get("removed_lines"),
        "diff_sha256": obs.get("diff_sha256"),
        "inner_heal_rounds": obs.get("inner_heal_rounds"),
        "input_tokens": obs.get("input_tokens"),
        "output_tokens": obs.get("output_tokens"),
        "cost_usd": obs.get("cost_usd"),
        "liveness_diagnostics": liveness_diagnostics,
        "task_profile": brief.task_profile if brief else None,
        "competing_group": brief.competing_group if brief else (row.get("competing_group") or None),
        "diff": artifact("diff_artifact_ref", "diff.patch", offset, limit) if include_diff else None,
        "report": artifact("report_artifact_ref", "report.md", 0, _MAX_PAGE_BYTES) if include_report else None,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Actions
# ─────────────────────────────────────────────────────────────────────────────


def _parse_tool_json(raw: str) -> dict[str, Any]:
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return {"ok": False, "error": "Unparseable core tool response.", "raw": str(raw)[:500]}
    return value if isinstance(value, dict) else {"ok": False, "error": "Unexpected core tool response."}


def task_decide(run_id: str, task_id: str, revision: int, decision: str, feedback: str = "",
                reroute_agent: str | None = None, escalate_tier: bool = False, rework_reason: str = "",
                override_reason: str = "", *, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    return _parse_tool_json(task_ops.decide_task_operation(
        run_id=run_id, task_id=task_id, revision=revision, decision=decision, feedback=feedback or "",
        reroute_agent=reroute_agent or "auto", rework_reason=rework_reason or "", escalate_tier=bool(escalate_tier),
        override_reason=override_reason or "", paths=paths, _resolve_paths=resolve_paths,
    ))


def _git_out(project: Path, args: list[str]) -> str:
    res = _run_git(project, args, timeout=60.0)
    if res.returncode != 0:
        raise RuntimeError(f"git {' '.join(args[:2])} failed: {(res.stderr or res.stdout or '').strip()[:300]}")
    return res.stdout or ""


def _file_uri(base: Path, rel: str) -> str | None:
    with suppress(OSError, RuntimeError, ValueError):
        root = base.resolve()
        candidate = (root / rel).resolve()
        if root in candidate.parents:
            return candidate.as_uri()
    return None


def apply_preview(run_id: str | None, *, paths: OhBrosPaths) -> dict[str, Any]:
    try:
        rid = task_ops._validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return {"ok": False, "error": str(exc)}
    ledger = Ledger(paths.db_path)
    if ledger.get_run(rid) is None:
        return {"ok": False, "error": f"Run '{rid}' not found."}
    run_dir = paths.runs_dir / rid
    with integrator._locked_run(rid, ledger, paths) as run:
        int_wt = Path(run["integration_worktree"]) if run.get("integration_worktree") else None
        for _ in range(2):
            try:
                evidence = integrator.collect_release_gate_evidence(run, run_dir, ledger)
                gate = _release_gate_view(run, evidence)
            except Exception as exc:
                return {"ok": False, "run_id": rid, "error": f"release_gate_error:{exc}"[:300], "release_gate": None}
            payload = _apply_preview_payload(run, ledger, evidence, gate)
            post_state = (integrator._integration_state_id(run_dir, int_wt, git=bool(run.get("base_commit")))
                          if int_wt is not None and int_wt.is_dir() else None)
            if post_state == gate["state_id"] and "manifest_error:changed_during_gate" not in gate["active_failures"]:
                return payload
        return {"ok": False, "error": "preview_conflict", "retryable": True, "run_id": rid,
                "state_id": post_state, "spec_digest": gate["spec_digest"],
                "detail": "Integration state changed while building the preview; refresh preview.", "release_gate": None}


def _apply_preview_payload(run: dict[str, Any], ledger: Ledger, evidence: dict[str, Any],
                           gate: dict[str, Any]) -> dict[str, Any]:
    project = Path(run["project_root"])
    branch, base = run.get("integration_branch"), run.get("base_commit")
    holder = ledger.get_apply_lock(project)
    payload: dict[str, Any] = {
        "ok": True, "run_id": run["run_id"], "project_root": str(project), "integration_branch": branch, "base_commit": base,
        "applied_state": run.get("applied_state", "unapplied"), "workspace_clean": None,
        "apply_lock_holder": {"run_id": holder.get("run_id"), "pid": holder.get("pid")} if holder else None,
        "diff_stat": "", "changed_files": [],
        "release_gate": gate, "state_id": gate["state_id"], "spec_digest": gate["spec_digest"],
    }
    if not base:
        files = evidence.get("approved_manifest_files") or {}
        payload["changed_files"] = [{"path": rel, "status": str((info or {}).get("op") or "M"),
                                     "file_uri": _file_uri(project, rel)} for rel, info in list(files.items())[:2000]]
        payload["diff_stat"] = f"{len(files)} file(s) in the integrated non-Git snapshot"
        return payload
    try:
        payload["workspace_clean"] = not _git_out(project, ["status", "--porcelain"]).strip()
        if branch:
            # Older runs can have a branch but no worktree. Pin their informational diff too.
            tip = (str(gate["state_id"]).removeprefix("git:") if gate["state_id"] is not None else
                   _git_out(project, ["rev-parse", "--verify", f"refs/heads/{branch}^{{commit}}"]).strip())
            payload["diff_stat"] = _git_out(project, ["diff", "--stat", base, tip, "--"])[-20000:]
            for line in _git_out(project, ["diff", "--name-status", base, tip, "--"]).splitlines()[:2000]:
                parts = line.split("\t")
                if len(parts) >= 2:
                    payload["changed_files"].append(
                        {"path": parts[-1], "status": parts[0], "file_uri": _file_uri(project, parts[-1])})
    except (RuntimeError, OSError, ValueError) as exc:
        return {**payload, "ok": False, "error": str(exc)}
    except Exception as exc:  # e.g. git timeout
        return {**payload, "ok": False, "error": f"{type(exc).__name__}: {exc}"[:400]}
    return payload


def clean_worktrees(ledger: Ledger, paths: OhBrosPaths, project_root: str | None = None) -> dict[str, Any]:
    """Delegate worktree cleanup to the shared safe cleaner and invalidate poll caches."""
    _ = ledger
    proj_dir = Path(project_root).expanduser() if project_root and str(project_root).strip() else None
    result = setup_cmd.clean_safe_worktrees(paths, project_dir=proj_dir, remove_empty_default_root=False)
    clear_worktree_summary_cache()
    out: dict[str, Any] = {
        "ok": bool(result.get("ok")),
        "removed": list(result.get("removed") or []),
        "skipped": list(result.get("skipped") or []),
        "approx_mb_freed": float(result.get("approx_mb_freed") or 0.0),
    }
    if result.get("error"):
        out["error"] = str(result["error"])
    return out


def run_action(action: str, run_id: str | None = None, mode: str = "apply", project_root: str | None = None,
               confirm: bool = False, override_reason: str = "", expected_state_id: str | None = None,
               expected_spec_digest: str | None = None, *, require_preview_binding: bool = True,
               paths: OhBrosPaths | None = None) -> dict[str, Any]:
    if action == "apply_preview":
        return apply_preview(run_id, paths=_paths(paths))
    if action not in ("apply", "rollback", "clean_worktrees"):
        return {"ok": False, "error": f"Unknown action '{action}'. Allowed: apply_preview, apply, rollback, clean_worktrees."}
    if confirm is not True:
        return {"ok": False, "error": "confirm=True required"}
    paths = paths or resolve_paths()
    if action == "clean_worktrees":
        ensure_dirs(paths)
        return clean_worktrees(Ledger(paths.db_path), paths, project_root)
    try:
        rid = task_ops._validated_run_id(run_id, paths)
    except (ValueError, TypeError) as exc:
        return {"ok": False, "error": str(exc)}
    if action == "apply":
        if mode not in ("apply", "branch", "patch"):
            return {"ok": False, "mode": mode, "error": f"Invalid mode '{mode}'. Allowed: apply, branch, patch."}
        if require_preview_binding and not (isinstance(expected_state_id, str) and expected_state_id.strip()
                                            and isinstance(expected_spec_digest, str) and expected_spec_digest.strip()):
            return {**integrator._missing_preview_binding(rid, mode), "action": action}
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    if ledger.get_run(rid) is None:
        return {"ok": False, "error": f"Run '{rid}' not found."}
    if action == "apply":
        try:
            extra: dict[str, Any] = {}
            if isinstance(override_reason, str) and override_reason.strip():
                extra["override_reason"] = override_reason
            return apply_run_to_main(
                rid, mode=mode, ledger=ledger, paths=paths, expected_state_id=expected_state_id,
                expected_spec_digest=expected_spec_digest, require_preview_binding=require_preview_binding, **extra,
            )
        finally:
            clear_worktree_summary_cache()
    try:
        return rollback_run(rid, ledger=ledger, paths=paths)
    finally:
        clear_worktree_summary_cache()


# ── Agent actions & background probe jobs ───────────────────────────────────

_JOBS: dict[str, dict[str, Any]] = {}
_JOBS_LOCK = threading.Lock()
_MAX_FINISHED_JOBS = 8


def _run_probe_job(job: dict[str, Any], paths: OhBrosPaths) -> None:
    try:
        update: dict[str, Any] = {"status": "done", "result": jsonable(run_doctor(probe=True, paths=paths))}
    except Exception as exc:  # surfaced through poll_job
        update = {"status": "error", "error": f"{type(exc).__name__}: {exc}"[:500]}
    with _JOBS_LOCK:
        job.update(update, finished_at=utc_now_iso())


def start_probe_job(paths: OhBrosPaths) -> dict[str, Any]:
    with _JOBS_LOCK:
        running = next((j for j in _JOBS.values() if j["status"] == "running"), None)
        if running is not None:
            return {"ok": True, "job_id": running["job_id"], "status": "running"}
        finished = [k for k, j in _JOBS.items() if j["status"] != "running"]
        for key in finished[:max(0, len(finished) - _MAX_FINISHED_JOBS + 1)]:
            del _JOBS[key]
        job_id = f"probe-{uuid.uuid4().hex[:12]}"
        job = {"job_id": job_id, "kind": "probe", "status": "running", "started_at": utc_now_iso(),
               "finished_at": None, "error": None, "result": None}
        _JOBS[job_id] = job
        try:
            threading.Thread(target=_run_probe_job, args=(job, paths), name=f"oh-bros-{job_id}", daemon=True).start()
        except RuntimeError as exc:
            job.update(status="error", error=str(exc), finished_at=utc_now_iso())
            return {"ok": False, "job_id": job_id, "status": "error", "error": str(exc)}
    return {"ok": True, "job_id": job_id, "status": "running"}


def poll_job(job_id: str | None) -> dict[str, Any]:
    with _JOBS_LOCK:
        job = _JOBS.get(str(job_id or ""))
        if job is None:
            return {"ok": False, "error": "Unknown job_id"}
        return {"ok": True, **{k: job[k] for k in ("job_id", "status", "started_at", "finished_at", "error", "result")}}


def _clean_agent_id(agent_id: Any) -> str:
    value = str(agent_id or "").strip()
    if not value or len(value) > 128 or value == "*" or any(ch in value for ch in "*?[]\r\n\t\x00"):
        raise ValueError(f"Invalid agent_id {agent_id!r}.")
    return value


def _backup(path: Path) -> str | None:
    if not path.is_file():
        return None
    backup = path.with_name(path.name + ".bak")
    write_bytes_atomic(backup, path.read_bytes())
    return str(backup)


def toggle_disabled(agent_id: Any, *, paths: OhBrosPaths) -> dict[str, Any]:
    try:
        agent = _clean_agent_id(agent_id)
        path = paths.config_dir / "preferences.yaml"
        with _PREFERENCES_LOCK, host_config_lock(paths.config_dir), _file_mutex(paths.config_dir / ".preferences.lock"):
            active = active_unconfined_task_ids(Ledger(paths.db_path), paths)
            if active:
                return {
                    "ok": False,
                    "error": f"Cannot modify preferences.yaml while unconfined worker(s) are running: {', '.join(active[:10])}",
                    "active_unconfined_task_ids": active,
                }
            data = parse_yaml_strict(read_config_text(path), "preferences.yaml")
            current = data.get("disabled_agents")
            if current is not None and not isinstance(current, list):
                raise ValueError("preferences.yaml: disabled_agents must be a list.")
            items = [str(a) for a in current or []]
            disabled = agent not in items
            data["disabled_agents"] = [*items, agent] if disabled else [a for a in items if a != agent]
            backup = _backup(path)
            write_text_atomic(path, yaml.safe_dump(data, allow_unicode=True, sort_keys=False))
    except (ValueError, OSError, sqlite3.Error) as exc:
        return {"ok": False, "error": str(exc)}
    return {"ok": True, "agent_id": agent, "disabled": disabled, "backup_path": backup}


def reset_agent_breakers(ledger: Ledger, paths: OhBrosPaths, agent_id: str) -> dict[str, Any]:
    """Clear every breaker the agent view surfaces (mode / account / channel / model), then refresh discovery."""
    record = next((r for r in _discover(ledger, paths) if r.agent_id == agent_id), None)
    channels = {c for c in ([record.provider_channel, *(o.provider_channel for o in record.model_options)]
                            if record else []) if c}
    cleared = sorted({b.key for b in ledger.list_breakers()
                      if agent_id in b.key or (record is not None and _agent_owns_breaker(record, channels, b.key))})
    for key in cleared:
        ledger.delete_breaker(key)
    _discover(ledger, paths)  # re-evaluate cached health / credential states without the cleared breakers
    return {"ok": True, "reset": agent_id, "cleared_keys": cleared}


# ── Interactive login (allowlisted CLIs only, fail-closed binary trust) ─────

_LOGIN_JOBS: dict[str, dict[str, Any]] = {}
_LOGIN_JOBS_LOCK = threading.Lock()


_LOGIN_MESSAGES = {
    "unchanged": "登录窗口已打开，等待完成认证…",
    "exited_unchanged": "登录窗口已关闭，未检测到凭据变更。如已完成登录，请点击“我已登录，立即检测”。",
    "expired": "登录任务已过期，请重新发起登录。",
    "verified": "登录验证成功，凭证已恢复可用。",
    "still_blocked": "凭证校验仍未通过，请重新检测。",
}
_NATIVE_LOGIN_ERROR = "Native built-in agents do not require (or support) interactive login."


def _login_status(job: dict[str, Any]) -> str:
    """Read or expire a job while holding _LOGIN_JOBS_LOCK."""
    if job["status"] == "running" and time.time() >= job["expires_at"]:
        job["status"] = "expired"
    return str(job["status"])


def _login_reply(job: dict[str, Any], status: str) -> dict[str, Any]:
    return {"ok": True, "job_id": job["job_id"], "agent_id": job["agent_id"], "status": status,
            "message_zh": _LOGIN_MESSAGES[status]}


def _find_login_job(agent_id: str, job_id: str | None) -> dict[str, Any] | None:
    if job_id is not None:
        job = _LOGIN_JOBS.get(job_id)
        return job if job is not None and job["agent_id"] == agent_id else None
    return next((j for j in reversed(_LOGIN_JOBS.values()) if j["agent_id"] == agent_id), None)


def _login_binding_matches(job: dict[str, Any], record: AgentRecord) -> bool:
    return (job["agent_id"] == record.agent_id and job["adapter_kind"] == (record.adapter or record.agent_id)
            and job["account_fingerprint"] == record.account_fingerprint and job["active_channel"] == record.provider_channel)


def _prune_login_jobs() -> None:
    finished = [k for k, j in _LOGIN_JOBS.items() if _login_status(j) != "running"]
    for key in finished[:-_MAX_FINISHED_LOGIN_JOBS]:
        del _LOGIN_JOBS[key]


def _manual_login_guide(r: AgentRecord, adapter: str | None, env: dict[str, str], paths: OhBrosPaths,
                        reason: str) -> dict[str, Any]:
    bound_identity = sorted({key for key in env if key in _DEFAULT_IDENTITY_ENV_KEYS.get(adapter or "", ())})
    guide = _config_guide_zh(adapter)
    if bound_identity and adapter != "antigravity":
        guide += f" 当前已绑定独立配置目录：{', '.join(bound_identity)}。"
    return {
        "ok": True,
        "mode": "manual_guide",
        "agent_id": r.agent_id,
        "reason": reason,
        "guide_zh": guide,
        "config_paths": [str(p) for p in (r.credential_fingerprint.paths or [])],
        "env_keys": sorted(set(env) | set(bound_identity) | set(ADAPTER_AUTH_ENV_KEYS.get(adapter or "", ()))),
        "login_command_display": _LOGIN_ARGV.get(adapter or "", (None, None))[1],
    }


_NPM_SHIM_ENTRY_RE = re.compile(
    r"%\~?dp0%?[\\/]+([^\"\r\n]+?\.(?:js|mjs|cjs))", re.IGNORECASE,
)


def _resolve_node_exe(cmd_dir: Path) -> Path | None:
    local = cmd_dir / "node.exe"
    with suppress(OSError):
        if local.is_file():
            return local
    which = shutil.which("node")
    if which:
        resolved = Path(which)
        with suppress(OSError):
            if resolved.is_file() and resolved.name.lower() == "node.exe":
                return resolved
    return None


def _resolve_login_argv(
    r: AgentRecord, login_args: list[str], *, launcher_env: dict[str, str] | None = None,
) -> list[str] | None:
    """Resolve a verified executable or the direct Node entrypoint for a trusted Windows shim.

    Returns `None` when the binary is not safely resolvable (caller falls back to the manual guide).
    """
    binary = (r.selected_binary or "").strip()
    if not binary:
        return None
    candidate = next((c for c in r.candidates if c.path == binary), None)
    if os.name != "nt" or candidate is None or candidate.source not in _TRUSTED_SHIM_SOURCES:
        return None
    try:
        path = Path(binary).expanduser()
        if not path.is_absolute() or not path.is_file():
            return None
        if path.suffix.lower() == ".exe" and path.resolve().suffix.lower() == ".exe":
            return [str(path), *login_args]
        cmd_dir = path.parent.resolve()
        if (r.adapter or r.agent_id) == "cursor-agent" and path.suffix.lower() in (".cmd", ".bat", ".ps1"):
            from oh_bros.adapters.cursor_agent import resolve_cursor_agent_direct_launch

            direct = resolve_cursor_agent_direct_launch(path)
            if direct is None:
                return None
            direct_argv, direct_env = direct
            cursor_node, cursor_entry = (Path(arg).resolve(strict=True) for arg in direct_argv)
            if cmd_dir not in cursor_node.parents or cmd_dir not in cursor_entry.parents:
                return None
            if cursor_node.name.lower() != "node.exe" or cursor_entry.name.lower() != "index.js":
                return None
            if launcher_env is not None:
                launcher_env.update(direct_env)
            return [str(cursor_node), str(cursor_entry), *login_args]
        if path.suffix.lower() not in (".cmd", ".bat"):
            return None
        match = _NPM_SHIM_ENTRY_RE.search(path.read_text(encoding="utf-8", errors="replace"))
        if match is None:
            return None
        entry = (cmd_dir / match.group(1)).resolve()
        modules = cmd_dir / "node_modules"
        if not entry.is_relative_to(cmd_dir) or not entry.is_relative_to(modules) or not entry.is_file():
            return None
        if entry.relative_to(modules).as_posix().lower() not in _NPM_LOGIN_ENTRIES.get(r.adapter or r.agent_id, set()):
            return None
        node = _resolve_node_exe(cmd_dir)
        if node is None:
            return None
        node = node.resolve(strict=True)
        if node.suffix.lower() != ".exe" or not node.is_file():
            return None
        return [str(node), str(entry), *login_args]
    except (OSError, RuntimeError, ValueError):
        return None


def launch_agent_login(agent_id: Any, *, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    """Launch an allowlisted interactive CLI login in an isolated console window (or a manual guide)."""
    paths = _paths(paths)
    try:
        agent = _clean_agent_id(agent_id)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}
    ledger = Ledger(paths.db_path)
    record = next((r for r in _discover(ledger, paths) if r.agent_id == agent), None)
    if record is None:
        return {"ok": False, "error": f"Agent '{agent}' not found in the current roster."}
    if record.executor == ExecutorKind.NATIVE or agent.startswith("native:"):
        return {"ok": False, "error": _NATIVE_LOGIN_ERROR}
    adapter = record.adapter or agent
    config = _agent_env_config(agent, paths)
    env = _configured_env(config)
    reason = "unsupported_adapter" if adapter not in _LOGIN_ARGV else _manual_binding_reason(adapter, config, env)
    if reason:
        return _manual_login_guide(record, adapter, env, paths, reason)
    login_args, display = _LOGIN_ARGV[adapter]
    credential_paths = _credential_paths(config)
    fingerprint = capture_credential_fingerprint(agent, adapter_kind=adapter, credential_paths=credential_paths,
                                                 env_overrides=env, paths=paths)
    with _LOGIN_JOBS_LOCK:
        _prune_login_jobs()
        for job in _LOGIN_JOBS.values():
            if job["status"] == "running" and _login_binding_matches(job, record):
                proc = job["proc"]
                if proc is None or proc.poll() is None:
                    return {"ok": True, "mode": "launched", "job_id": job["job_id"], "agent_id": agent,
                            "command_display": display, "status": "running", "deduplicated": True,
                            "message_zh": "该账号的登录窗口已在运行中。"}
                job["status"] = "exited_unchanged"
        launcher_env: dict[str, str] = {}
        if adapter == "cursor-agent":
            argv = _resolve_login_argv(record, login_args, launcher_env=launcher_env)
        else:
            argv = _resolve_login_argv(record, login_args)
        if argv is None:
            return _manual_login_guide(record, adapter, env, paths, "binary_not_trusted")
        isolate = bool(credential_paths) or any(is_identity_env_key(k) for k in env)
        if adapter == "antigravity":
            child_env = build_antigravity_env(os.environ, env, strip_inherited_auth=isolate)
        elif adapter == "omp":
            from oh_bros.adapters.omp import build_omp_env

            # Keep the login console interactive (no PI_NO_PTY) while neutralizing an
            # absolute PI_CONFIG_DIR and isolating any bound custom omp identity.
            child_env = build_omp_env(os.environ, env, strip_inherited_auth=isolate, set_no_pty=False)
        else:
            child_env = apply_safe_env_overrides({**os.environ, **launcher_env}, env, adapter_kind=adapter,
                                                 strip_inherited_auth=isolate)
        cwd = paths.data_dir if paths.data_dir.is_dir() else Path(tempfile.gettempdir())
        try:
            if os.name == "nt":
                new_console = getattr(subprocess, "CREATE_NEW_CONSOLE", 0)
                proc = subprocess.Popen(
                    [sys.executable, "-c", _LOGIN_WRAPPER_PY, *argv],
                    cwd=str(cwd), env=child_env, stdin=None, stdout=None, stderr=None,
                    creationflags=new_console, close_fds=True,
                )
            else:
                proc = None
        except OSError as exc:
            return {"ok": False, "error": f"Failed to launch login console: {exc}"}
        if proc is None:
            return _manual_login_guide(record, adapter, env, paths, "no_verified_terminal")
        job_id = f"login-{uuid.uuid4().hex[:12]}"
        _LOGIN_JOBS[job_id] = {
            "job_id": job_id, "agent_id": agent, "adapter_kind": adapter,
            "account_fingerprint": record.account_fingerprint, "active_channel": record.provider_channel,
            "credential_paths": credential_paths, "before_digest": fingerprint.digest,
            "status": "running", "proc": proc, "started_at": utc_now_iso(), "expires_at": time.time() + _LOGIN_JOB_TTL_S,
        }
        if adapter == "antigravity":
            _LOGIN_JOBS[job_id].update(
                binary=record.selected_binary, before_present=record.auth_state == AuthState.VERIFIED,
                before_identity=record.credential_fingerprint.identity_digest if record.credential_fingerprint else None,
            )
    return {"ok": True, "mode": "launched", "job_id": job_id, "agent_id": agent, "command_display": display,
            "status": "running", "pid": proc.pid, "message_zh": "已在新窗口打开登录命令，请在其中完成认证。"}


def check_agent_login(agent_id: Any, job_id: str | None = None, *, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    """Lightweight login poll: unchanged / exited_unchanged / expired / (digest change -> verify)."""
    paths = _paths(paths)
    try:
        agent = _clean_agent_id(agent_id)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}
    if agent.startswith("native:"):
        return {"ok": False, "error": _NATIVE_LOGIN_ERROR}
    record = Ledger(paths.db_path).get_agent_record(agent)
    if record and record.executor == ExecutorKind.NATIVE:
        return {"ok": False, "error": _NATIVE_LOGIN_ERROR}
    with _LOGIN_JOBS_LOCK:
        job = _find_login_job(agent, job_id)
        if job is None:
            return {"ok": False, "error": f"No login job found for agent '{agent}'."}
        if record and not _login_binding_matches(job, record):
            return {"ok": False, "error": "Login job no longer matches the active credential binding."}
        status = _login_status(job)
        if status != "running":
            return _login_reply(job, status)
        config = _agent_env_config(agent, paths)
        env = _configured_env(config)
        current = capture_credential_fingerprint(agent, adapter_kind=job["adapter_kind"], paths=paths,
                                                 credential_paths=_credential_paths(config), env_overrides=env).digest
        changed = current != job["before_digest"]
        check_keyring = not changed and job["adapter_kind"] == "antigravity"
        if check_keyring:
            if time.monotonic() < job.get("next_check", 0):
                return _login_reply(job, "unchanged")
            job["next_check"] = float("inf")
    if check_keyring:
        # Never hold the shared job lock while waiting for a CLI or the OS keyring.
        try:
            auth, tag = inspect_antigravity_auth(
                job.get("binary") or (record.selected_binary if record else None), env,
                bound=job["account_fingerprint"] != "default", allow_live=True,
            )
            if auth == CredentialStatus.PRESENT:
                identity = capture_credential_fingerprint(
                    agent, paths=paths, adapter_kind="antigravity", identity_tag=tag, env_overrides=env,
                ).identity_digest
                changed = not job.get("before_present") or (identity is not None and identity != job.get("before_identity"))
        finally:
            with _LOGIN_JOBS_LOCK:
                job["next_check"] = time.monotonic() + 2.0
    if not changed:
        with _LOGIN_JOBS_LOCK:
            if (status := _login_status(job)) != "running":
                return _login_reply(job, status)
            if check_keyring and auth == CredentialStatus.MISSING:
                job["before_present"] = False
            proc = job["proc"]
            if proc is None or proc.poll() is None:
                return _login_reply(job, "unchanged")
            job["status"] = "exited_unchanged"
            return _login_reply(job, job["status"])
    return verify_agent_login(agent, job_id=job["job_id"], paths=paths)


def verify_agent_login(agent_id: Any, job_id: str | None = None, *, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    """Targeted AUTH_EXPIRED-only recovery for one agent: probe it, clear only its auth-expired breakers."""
    paths = _paths(paths)
    try:
        agent = _clean_agent_id(agent_id)
    except ValueError as exc:
        return {"ok": False, "error": str(exc)}
    if agent.startswith("native:"):
        return {"ok": False, "error": _NATIVE_LOGIN_ERROR}

    ledger = Ledger(paths.db_path)
    cached = ledger.get_agent_record(agent)
    if cached and cached.executor == ExecutorKind.NATIVE:
        return {"ok": False, "error": _NATIVE_LOGIN_ERROR}
    with _LOGIN_JOBS_LOCK:
        job = _find_login_job(agent, job_id) if job_id is not None else None
        if job_id is not None and job is None:
            return {"ok": False, "error": f"No login job found for agent '{agent}'."}
        if job is not None and (status := _login_status(job)) != "running":
            return _login_reply(job, status)

    # Even quick discovery evaluates cooldowns. Keep discovery passes and their caches
    # private until the probe proves the active binding, then publish only the target record.
    with tempfile.TemporaryDirectory(dir=paths.cache_dir) as tmp:
        shadow = Ledger(Path(tmp) / "login.sqlite")
        target = next((r for r in _discover(shadow, paths) if r.agent_id == agent), None)
        if target is None:
            return {"ok": False, "error": f"Agent '{agent}' not found in the current roster."}
        if target.executor == ExecutorKind.NATIVE:
            return {"ok": False, "error": _NATIVE_LOGIN_ERROR}
        if job is not None and not _login_binding_matches(job, target):
            return {"ok": False, "error": "Login job no longer matches the active credential binding."}
        keys = {account_breaker_key(target.vendor, target.account_fingerprint), channel_breaker_key(target.provider_channel)}
        observed = [b for b in ledger.list_breakers() if b.key in keys and b.failure_kind == FailureKind.AUTH_EXPIRED]
        if job is not None:
            with _LOGIN_JOBS_LOCK:
                if (status := _login_status(job)) != "running":
                    return _login_reply(job, status)
        records = DiscoveryEngine(shadow, paths=paths).discover(mode="probe", probe_agents=[agent])
        record = next((r for r in records if r.agent_id == agent), None)
        if (record is None or record.executor == ExecutorKind.NATIVE or record.adapter != target.adapter
                or record.vendor != target.vendor or record.account_fingerprint != target.account_fingerprint
                or record.provider_channel != target.provider_channel):
            return {"ok": False, "error": "Agent binding changed during login verification."}
        probe_breakers = shadow.list_breakers()
        if record.breaker is not None:
            probe_breakers.append(record.breaker)
        open_auth = [b for b in probe_breakers if b.key in keys and b.state != BreakerState.CLOSED
                     and b.failure_kind == FailureKind.AUTH_EXPIRED]
        verified = record.auth_state == AuthState.VERIFIED and not open_auth and any(
            o.provider_channel == record.provider_channel and o.credential == CredentialStatus.VERIFIED
            for o in record.model_options
        )
        with _LOGIN_JOBS_LOCK:
            if job is not None and (status := _login_status(job)) != "running":
                return _login_reply(job, status)
            if not verified:
                if job is not None:
                    job["status"] = "still_blocked"
                blocked = {b.key for b in [*open_auth, *observed] if b.state != BreakerState.CLOSED}
                reason = "登录尚未生效，请在登录窗口中完成授权后再检测。"
                if blocked:
                    reason = "仍存在凭证过期熔断：" + "、".join(sorted(blocked))
                elif record.auth_state == AuthState.FAILED:
                    reason = "凭证校验仍未通过，请检查账号状态或网络后重试。"
                return {"ok": True, "agent_id": agent, "status": "still_blocked", "auth_state": _val(record.auth_state),
                        "reason_zh": reason}
            deleted = sorted(b.key for b in observed if ledger.delete_breaker_if_matches(
                b.key, failure_kind=FailureKind.AUTH_EXPIRED.value, opened_at=b.opened_at or "",
            ))
            if job is not None:
                job["status"] = "verified"

        for breaker in ledger.list_breakers():
            shadow.save_breaker(breaker)
        refreshed = next((r for r in _discover(shadow, paths) if r.agent_id == agent), None)
        if refreshed is not None:
            ledger.save_agent_record(refreshed.model_copy(update={"scorecard": ledger.get_scorecard(agent)}))
        task_ops.invalidate_quick_discovery_cache()
        return {"ok": True, "agent_id": agent, "status": "verified", "auth_state": _val(record.auth_state),
                "cleared_breakers": deleted, "message_zh": _LOGIN_MESSAGES["verified"]}


def agent_action(action: str, agent_id: str | None = None, job_id: str | None = None, *,
                 paths: OhBrosPaths | None = None) -> dict[str, Any]:
    paths = _paths(paths)
    if action == "poll_job":
        return poll_job(job_id)
    if action == "start_probe":
        return start_probe_job(paths)
    if action == "toggle_disabled":
        return toggle_disabled(agent_id, paths=paths)
    if action == "launch_login":
        return launch_agent_login(agent_id, paths=paths)
    if action == "check_login":
        return check_agent_login(agent_id, job_id, paths=paths)
    if action == "verify_login":
        return verify_agent_login(agent_id, job_id, paths=paths)
    ledger = Ledger(paths.db_path)
    if action == "refresh":
        return {"ok": True, "count": len(_discover(ledger, paths, "full"))}
    if action == "reset_breaker":
        target = str(agent_id).strip() if agent_id and str(agent_id).strip() else "all"
        if target == "all":
            DiscoveryEngine(ledger, paths=paths).discover(mode="quick", reset_breaker=target)
            return {"ok": True, "reset": target}
        return reset_agent_breakers(ledger, paths, target)
    return {"ok": False, "error": f"Unknown action '{action}'. Allowed: refresh, reset_breaker, toggle_disabled, "
                                  "start_probe, poll_job, launch_login, check_login, verify_login."}


# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────


def _read_config_bytes(path: Path) -> bytes:
    try:
        with path.open("rb") as stream:
            raw = stream.read(_MAX_CONFIG_BYTES + 1)
    except FileNotFoundError:
        return b""
    if len(raw) > _MAX_CONFIG_BYTES:
        raise ValueError(f"{path.name} exceeds {_MAX_CONFIG_BYTES} bytes.")
    return raw


def _config_text(raw: bytes) -> str:
    return raw.decode("utf-8-sig").replace("\r\n", "\n").replace("\r", "\n")


def read_config_text(path: Path) -> str:
    return _config_text(_read_config_bytes(path))


def parse_yaml_strict(text: str, label: str) -> dict[str, Any]:
    """Duplicate-key-safe YAML mapping parse (same loader as the routing policy); fails closed."""
    try:
        data = yaml.load(text, Loader=_PreferencesLoader)
    except (yaml.YAMLError, ValueError, TypeError, RecursionError) as exc:
        raise ValueError(f"Invalid YAML in {label}: {exc}") from exc
    if data is None and all(not line.partition("#")[0].strip() for line in text.splitlines()):
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"{label}: expected a YAML mapping at the document root.")
    return data


def _positive_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def validate_preferences(data: dict[str, Any]) -> RoutingPolicy:
    routing = data.get("routing")
    try:
        policy = RoutingPolicy.model_validate({} if routing is None else routing)
    except ValidationError as exc:
        first = exc.errors(include_input=False)[0]
        raise ValueError(".".join(str(k) for k in ("routing", *first["loc"])) + ": " + first["msg"]) from exc
    except (TypeError, ValueError) as exc:
        raise ValueError(f"routing: {exc}") from exc
    conc = data.get("concurrency")
    if conc is not None:
        if not isinstance(conc, dict):
            raise ValueError("concurrency must be a mapping.")
        for key in ("max_global", "max_per_account", "max_worktree_pool"):
            if key in conc and not _positive_int(conc[key]):
                raise ValueError(f"concurrency.{key} must be an integer >= 1.")
        timeout = conc.get("lease_wait_timeout_s", 0)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0:
            raise ValueError("concurrency.lease_wait_timeout_s must be a number >= 0.")
        per_channel = conc.get("per_channel")
        if per_channel is not None and not (isinstance(per_channel, dict) and all(
                isinstance(k, str) and k.strip() and _positive_int(v) for k, v in per_channel.items())):
            raise ValueError("concurrency.per_channel must map channel keys to integers >= 1.")
    disabled = data.get("disabled_agents")
    if disabled is not None and not (isinstance(disabled, list) and all(isinstance(a, str) for a in disabled)):
        raise ValueError("disabled_agents must be a list of agent ids.")
    return policy


def _candidate_preferences(data: dict[str, Any] | None, raw: str | None,
                           paths: OhBrosPaths) -> tuple[dict[str, Any], str]:
    if raw is not None:
        if len(raw.encode("utf-8", "replace")) > _MAX_CONFIG_BYTES:
            raise ValueError("preferences.yaml candidate is too large.")
        return parse_yaml_strict(raw, "preferences.yaml"), raw
    if data is not None:
        if not isinstance(data, dict):
            raise ValueError("preferences_data must be a mapping.")
        try:
            return data, yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
        except yaml.YAMLError as exc:
            raise ValueError(f"preferences_data is not YAML-serializable: {exc}") from exc
    text = read_config_text(paths.config_dir / "preferences.yaml")
    return parse_yaml_strict(text, "preferences.yaml"), text


def _reclassified(engine: Any, rec: AgentRecord, prefs: dict[str, Any]) -> AgentRecord:
    """In-memory re-summary of a cached record under candidate `model_tiers` / `model_catalog` (no DB write)."""
    summarize, supplement = getattr(engine, "_summarize", None), getattr(engine, "_supplement_catalog", None)
    if not callable(summarize):
        return rec
    copy = rec.model_copy(deep=True)
    try:
        if callable(supplement):
            copy.model_options = [o for o in copy.model_options if o.catalog_src != "user"]
            supplement(copy, prefs, False)
        if copy.agent_id == "antigravity" or copy.adapter == "antigravity":
            preferred = copy.default_model if copy.agent_id != "antigravity" and any(
                o.slug == copy.default_model for o in copy.model_options
            ) else None
            _apply_antigravity_catalog(copy, preferred)
        summarize(copy, prefs)
    except Exception:  # fall back to the live classification
        return rec
    return copy


def config_preview(preferences_data: dict[str, Any] | None = None, raw_preferences_yaml: str | None = None, *,
                   paths: OhBrosPaths | None = None) -> dict[str, Any]:
    """Dry-run a candidate `preferences.yaml` through the real Router (the config dir is never written)."""
    paths = _paths(paths)
    try:
        data, text = _candidate_preferences(preferences_data, raw_preferences_yaml, paths)
        policy = validate_preferences(data)
    except (ValueError, OSError) as exc:
        return {"ok": True, "valid": False, "error": str(exc), "policy_compact": {}, "routes": [], "warnings": []}
    ledger = Ledger(paths.db_path)
    engine = DiscoveryEngine(ledger, paths=paths)
    records = [_reclassified(engine, r, data) for r in engine.discover(mode="quick")]
    with tempfile.TemporaryDirectory(prefix="oh-bros-preview-") as tmp:
        config_dir = Path(tmp)
        write_text_atomic(config_dir / "preferences.yaml", text)
        for name in ("machine.yaml", "custom_agents.yaml"):
            if (paths.config_dir / name).is_file():
                shutil.copyfile(paths.config_dir / name, config_dir / name)
        routes = simulate_routes(
            Router(ledger, paths=dataclasses.replace(paths, config_dir=config_dir)), records, paths=paths,
        )
    warnings = policy_warnings(policy, data, records) + [f"{r['role']}: {r['degraded']}" for r in routes if not r["ok"]]
    return jsonable({"ok": True, "valid": True, "error": None, "policy_compact": policy.compact_dict(),
                     "routes": routes, "warnings": warnings})


def active_unconfined_task_ids(ledger: Ledger, paths: OhBrosPaths) -> list[str]:
    """Running write tasks whose worker uses (or is about to resolve to) `worktree_unconfined`."""
    view = _View(paths, ledger)
    ids = {str(lease["task_id"]) for lease in ledger.list_active_leases() if lease.get("task_id")}
    ids |= {str(r["task_id"]) for r in _rows(ledger, "SELECT task_id FROM tasks WHERE state = 'running'")}
    found = []
    for task_id in sorted(ids):
        row = ledger.get_task(task_id)
        if row is None or row.get("state") != "running":
            continue
        brief = _brief(row)
        if brief is None or brief.access != AccessMode.WRITE or str(row["agent_id"]).startswith("native:"):
            continue
        live = view.live(row)
        mode = (live or {}).get("sandbox_mode") or view.machine_mode(str(row["agent_id"]))
        if mode == SANDBOX_WORKTREE_UNCONFINED:
            found.append(task_id)
    return found


def config_get(*, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    paths = _paths(paths)
    pref_path, machine_path = paths.config_dir / "preferences.yaml", paths.config_dir / "machine.yaml"
    prefs: dict[str, Any] = {"raw_yaml": "", "parsed": None, "routing_policy": None, "error": None, "raw_sha256": None}
    try:
        raw = _read_config_bytes(pref_path)
        prefs["raw_sha256"] = hashlib.sha256(raw).hexdigest()
        prefs["raw_yaml"] = _config_text(raw)
        prefs["parsed"] = parse_yaml_strict(prefs["raw_yaml"], "preferences.yaml")
        prefs["routing_policy"] = validate_preferences(prefs["parsed"]).model_dump(mode="json")
    except (ValueError, OSError) as exc:
        prefs["error"] = str(exc)
    machine: dict[str, Any] = {"raw_yaml": "", "parsed": None, "error": None}
    try:
        machine["raw_yaml"] = read_config_text(machine_path)
        machine["parsed"] = parse_yaml_strict(machine["raw_yaml"], "machine.yaml")
    except (ValueError, OSError) as exc:
        machine["error"] = str(exc)
    active = active_unconfined_task_ids(Ledger(paths.db_path), paths)
    machine.update(has_active_unconfined_workers=bool(active), active_unconfined_task_ids=active)
    return jsonable({"ok": True, "config_dir": str(paths.config_dir), "preferences_path": str(pref_path),
                     "machine_path": str(machine_path), "preferences": prefs, "machine": machine,
                     "presets": ROUTING_PRESETS})


def _check_machine_agent_key(agent: Any) -> None:
    if not isinstance(agent, str) or "*" in agent or agent != _clean_agent_id(agent):
        raise ValueError(f"machine.yaml: wildcard / invalid agent key {agent!r} is not allowed.")


def _validate_machine_agents(agents: Any) -> None:
    """`agents.<agent_id>.{binary, candidates}` binary overrides read by `discovery.locators`."""
    if not isinstance(agents, dict):
        raise ValueError("machine.yaml: agents must be a mapping of agent_id -> {binary, candidates}.")
    for agent, entry in agents.items():
        _check_machine_agent_key(agent)
        if not isinstance(entry, dict) or any(k not in _MACHINE_AGENT_KEYS for k in entry):
            raise ValueError(f"machine.yaml: agents.{agent} must be a mapping with optional binary / candidates.")
        binary, candidates = entry.get("binary"), entry.get("candidates")
        if binary is not None and not (isinstance(binary, str) and binary.strip()):
            raise ValueError(f"machine.yaml: agents.{agent}.binary must be a non-empty path string.")
        if candidates is not None and not (isinstance(candidates, list) and all(
                isinstance(c, str) and c.strip() for c in candidates)):
            raise ValueError(f"machine.yaml: agents.{agent}.candidates must be a list of path strings.")


def validate_machine(data: dict[str, Any]) -> list[str]:
    """Strict `machine.yaml` schema. Returns agent ids opted into `worktree_unconfined`."""
    unknown = sorted(str(k) for k in data if k not in _MACHINE_KEYS)
    if unknown:
        raise ValueError(f"machine.yaml: unsupported top-level key(s) {unknown}; "
                         f"allowed: {', '.join(sorted(_MACHINE_KEYS))}.")
    root = data.get("worktree_root")
    if "worktree_root" in data and not (isinstance(root, str) and root.strip()):
        raise ValueError("machine.yaml: worktree_root must be a non-empty path string.")
    if "host_model_family" in data:
        family = data["host_model_family"]
        if family is not None:
            if not isinstance(family, str):
                raise ValueError("machine.yaml: host_model_family must be a string or null.")
            trimmed = family.strip()
            if trimmed == "auto" or not _HOST_FAMILY_RE.fullmatch(trimmed):
                raise ValueError(
                    "machine.yaml: host_model_family must match ^[a-z0-9][a-z0-9_-]{0,31}$ and must not be 'auto'."
                )
    if "agents" in data:
        _validate_machine_agents(data["agents"])
    if "sandbox" not in data:
        return []
    sandbox = data["sandbox"]
    if not isinstance(sandbox, dict) or any(k != "per_agent" for k in sandbox):
        raise ValueError("machine.yaml: sandbox must be a mapping containing only per_agent.")
    per_agent = sandbox.get("per_agent")
    if per_agent is None:
        per_agent = {}
    if not isinstance(per_agent, dict):
        raise ValueError("machine.yaml: sandbox.per_agent must be a mapping of agent_id -> mode.")
    unconfined = []
    for agent, mode in per_agent.items():
        _check_machine_agent_key(agent)
        if mode not in VALID_SANDBOX_MODES:
            raise ValueError(f"machine.yaml: sandbox.per_agent.{agent} must be 'native' or 'worktree_unconfined'.")
        if mode == SANDBOX_WORKTREE_UNCONFINED:
            unconfined.append(agent)
    return unconfined


def config_save(target: str, data: dict[str, Any] | None = None, raw_yaml: str | None = None,
                confirm_unconfined: bool = False, preset: str | None = None,
                expected_sha256: str | None = None, *, paths: OhBrosPaths | None = None) -> dict[str, Any]:
    paths = _paths(paths)
    if target == "preferences":
        if raw_yaml is None and data is None and preset is None:
            return {"ok": False, "error": "Provide preferences.yaml content via data (mapping) or raw_yaml."}
        if preset is not None and (data is not None or raw_yaml is not None):
            return {"ok": False, "error": "preset cannot be combined with data or raw_yaml."}
        path = paths.config_dir / "preferences.yaml"
        try:
            with _PREFERENCES_LOCK, host_config_lock(paths.config_dir), _file_mutex(paths.config_dir / ".preferences.lock"):
                active = active_unconfined_task_ids(Ledger(paths.db_path), paths)
                if active:
                    return {
                        "ok": False,
                        "error": f"Cannot modify preferences.yaml while unconfined worker(s) are running: {', '.join(active[:10])}",
                        "active_unconfined_task_ids": active,
                    }
                if preset is not None and preset not in ROUTING_PRESETS:
                    return {"ok": False, "error": f"Unknown routing preset '{preset}'. "
                                                  f"Allowed: {', '.join(sorted(ROUTING_PRESETS))}."}
                raw = _read_config_bytes(path) if expected_sha256 is not None or preset is not None else b""
                if expected_sha256 is not None and expected_sha256 != hashlib.sha256(raw).hexdigest():
                    return {"ok": False, "conflict": True, "error": "配置文件已被其他操作更新，请刷新后重试。"}
                if preset is not None:
                    data = parse_yaml_strict(raw.decode("utf-8-sig"), "preferences.yaml")
                    routing = data.get("routing")
                    routing = dict(routing) if isinstance(routing, dict) else {}
                    routing.pop("min_tier", None)
                    routing.pop("min_effort", None)
                    routing["preset"] = preset
                    data["routing"] = routing
                preview = config_preview(data, raw_yaml, paths=paths)
                if not preview.get("valid"):
                    return {"ok": False, "error": preview.get("error") or "Invalid preferences.", "preview": preview}
                text = raw_yaml if raw_yaml is not None else yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
                backup = _backup(path)
                write_text_atomic(path, text)
                new_sha256 = hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()
        except (ValueError, OSError, sqlite3.Error) as exc:
            return {"ok": False, "error": f"Failed to save preferences.yaml: {exc}"}
        return {"ok": True, "path": str(path), "backup_path": backup, "preview": preview, "raw_sha256": new_sha256}
    if target != "machine":
        return {"ok": False, "error": f"Unknown target '{target}'. Allowed: preferences, machine."}
    try:
        if raw_yaml is not None:
            parsed, text = parse_yaml_strict(raw_yaml, "machine.yaml"), raw_yaml
        elif isinstance(data, dict):
            parsed, text = data, yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
        else:
            raise ValueError("Provide machine.yaml content via data (mapping) or raw_yaml.")
        unconfined = validate_machine(parsed)
    except (ValueError, yaml.YAMLError) as exc:
        return {"ok": False, "error": str(exc)}
    path = paths.config_dir / "machine.yaml"
    try:
        with _PREFERENCES_LOCK, host_config_lock(paths.config_dir), _file_mutex(paths.config_dir / ".preferences.lock"):
            active = active_unconfined_task_ids(Ledger(paths.db_path), paths)
            if active:
                return {"ok": False, "error": f"Cannot modify machine.yaml while unconfined worker(s) are running: "
                                              f"{', '.join(active[:10])}", "active_unconfined_task_ids": active}
            if expected_sha256 is not None:
                raw = _read_config_bytes(path)
                if expected_sha256 != hashlib.sha256(raw).hexdigest():
                    return {"ok": False, "conflict": True, "error": "配置文件已被其他操作更新，请刷新后重试。"}
            if unconfined and confirm_unconfined is not True:
                return {"ok": False, "error": "Explicit confirm_unconfined=True required to enable worktree_unconfined.",
                        "unconfined_agents": unconfined}
            backup = _backup(path)
            write_text_atomic(path, text)
            new_sha256 = hashlib.sha256(text.encode("utf-8", errors="replace")).hexdigest()
    except (OSError, sqlite3.Error) as exc:
        return {"ok": False, "error": f"Failed to save machine.yaml: {exc}"}
    clear_worktree_summary_cache()
    return {"ok": True, "path": str(path), "backup_path": backup, "raw_sha256": new_sha256}


# ─────────────────────────────────────────────────────────────────────────────
# MCP App resource
# ─────────────────────────────────────────────────────────────────────────────

_MAX_HTML_BYTES = 10 * 1024 * 1024
FALLBACK_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Oh-Bros</title><style>body{font:14px/1.5 system-ui,sans-serif;margin:24px;color:#1f2328}
code{background:#f0f1f3;padding:1px 4px;border-radius:4px}</style></head>
<body><h1>Oh-Bros</h1><p>The Oh-Bros dashboard UI bundle is not built yet
(<code>oh_bros/assets/ui/dashboard.html</code> is missing).</p>
<p>Build the frontend, or point <code>OH_BROS_UI_HTML</code> at a built <code>dashboard.html</code>.</p></body></html>
"""


def load_dashboard_html() -> str:
    """`OH_BROS_UI_HTML` (dev override) -> packaged `assets/ui/dashboard.html` -> minimal fallback page."""
    override = os.environ.get("OH_BROS_UI_HTML", "").strip()
    if override:
        with suppress(OSError, ValueError):
            candidate = Path(override).expanduser()
            info = candidate.stat()
            if stat.S_ISREG(info.st_mode) and info.st_size < _MAX_HTML_BYTES:
                return candidate.read_text(encoding="utf-8")
    with suppress(OSError, ValueError, ModuleNotFoundError):
        from importlib import resources

        bundled = resources.files("oh_bros") / "assets" / "ui" / "dashboard.html"
        if bundled.is_file():
            return bundled.read_text(encoding="utf-8")
    return FALLBACK_HTML
