"""Offline paired speed, telemetry, quality-corpus, and meta-falsification benchmark harness (`oh-bros bench`)."""

from __future__ import annotations

import dataclasses
import hashlib
import inspect
import json
import math
import os
import random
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
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, closing, contextmanager, suppress
from contextvars import ContextVar
from pathlib import Path
from unittest import mock
from typing import Any, TypeGuard

from oh_bros import ports
from oh_bros.bench_suites import VALID_SUITES
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    AttemptPhaseTimings,
    AuthState,
    ClaimedReport,
    ContextBudgetConfig,
    CredentialStatus,
    DecisionKind,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
    VerificationCheckResult,
    _normalize_context_modes,
    resolve_effective_context_policy,
)
from oh_bros.execution.acp_bridge import (
    ACPClientSession,
    ACPTransportKey,
    ACPTransportPool,
    evaluate_acp_permission,
)
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, resolve_sandbox_mode
from oh_bros.execution.watchdog import ActivityWatchdog
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality import baseline as baseline_mod
from oh_bros.quality import blind_review as blind_review_mod
from oh_bros.quality import selfcheck_portal as selfcheck_portal_mod
from oh_bros.quality import verifier as verifier_mod
from oh_bros.routing.ratchet import evaluate_release_gate_policy
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, ScopeConflictError, validate_run_id
from oh_bros.storage.live_state import LiveActivityTracker
from oh_bros.workspace import context_pack as context_pack_mod
from oh_bros.workspace import feature_partitioner as feature_partitioner_mod
from oh_bros.workspace import hydrate as hydrate_mod
from oh_bros.workspace import integrator as integrator_mod
from oh_bros.workspace import worktree_pool as worktree_pool_mod
from oh_bros.workspace.isolation import PreparedWorkspace, is_reparse_or_symlink, observe_workspace_changes
from oh_bros.workspace.project_contract import ProjectContract, VerificationConfig
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope

_PHASE_SECOND_KEYS: tuple[str, ...] = (
    "prepare_s",
    "worktree_s",
    "hydrate_s",
    "ttft_s",
    "agent_exec_s",
    "checks_s",
    "integration_s",
    "total_s",
    "dead_air_s",
)
_ISOLATED_UNSET_KEYS: tuple[str, ...] = (
    "OH_BROS_DEPTH",
    "OH_BROS_SUBAGENT",
    "OH_BROS_HOST_MODEL",
    "PLUGIN_DATA",
)
# Host Git variables retarget commands at an external repository; bench Git must never inherit them.
_GIT_TARGET_ENV_KEYS: tuple[str, ...] = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_PREFIX",
    "GIT_SUPER_PREFIX",
)


@contextmanager
def _isolated_bench_env(root: Path) -> Iterator[None]:
    """Redirect Oh-Bros paths and Git config into `root` for the duration of a benchmark."""
    overrides: dict[str, str | None] = {
        "OH_BROS_DATA_DIR": str(root / "data"),
        "OH_BROS_CONFIG_DIR": str(root / "config"),
        "OH_BROS_CACHE_DIR": str(root / "cache"),
        "OH_BROS_WORKTREE_ROOT": str(root / "wt"),
        "OH_BROS_ALLOW_WORKTREE_HOST": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CEILING_DIRECTORIES": str(root),
    }
    for key in _ISOLATED_UNSET_KEYS:
        overrides[key] = None
    for key in _GIT_TARGET_ENV_KEYS:
        overrides[key] = None

    saved: dict[str, str | None] = {key: os.environ.get(key) for key in overrides}
    try:
        for key, value in overrides.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        yield
    finally:
        for key, old in saved.items():
            if old is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = old


def _run_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    kwargs: dict[str, Any] = {
        "cwd": str(repo),
        "check": True,
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
    }
    env = os.environ.copy()
    for key in _GIT_TARGET_ENV_KEYS:
        env.pop(key, None)
    kwargs["env"] = env
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(["git", *args], **kwargs)


def _bench_temp_base() -> Path:
    """Keep bench temp DBs/worktrees under the configured Oh-Bros data dir (off the system C-drive TEMP).

    When the operator explicitly configured `OH_BROS_DATA_DIR` / `PLUGIN_DATA`, failure to create the
    configured temp base is fatal (fail closed): silently falling back to the C-drive system TEMP
    would defeat the operator's storage/isolation intent.
    """
    configured = os.environ.get("OH_BROS_DATA_DIR", "").strip() or os.environ.get("PLUGIN_DATA", "").strip()
    try:
        base = (Path(configured).expanduser().resolve() if configured else resolve_paths().data_dir) / "_bench_tmp"
        base.mkdir(parents=True, exist_ok=True)
        return base
    except OSError:
        if configured:
            raise
        fallback = Path(tempfile.gettempdir()) / "oh-bros-bench"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback


def _remove_bench_temp(path: Path, errors: list[str]) -> None:
    """Remove a bench temp tree, retrying read-only Windows entries and recording only unresolved cleanup failures."""
    def _onerror(func: Callable[..., Any], target: str, exc: BaseException) -> None:
        try:
            os.chmod(target, stat.S_IWRITE | stat.S_IREAD)
        except OSError:
            pass
        try:
            func(target)
        except OSError as retry_exc:
            errors.append(f"{target}: {exc} (retry failed: {retry_exc})")

    try:
        shutil.rmtree(path, onexc=_onerror)
    except OSError as exc:
        errors.append(f"{path}: {exc}")


@contextmanager
def _bench_temp_dir(prefix: str, cleanup_errors: list[str]) -> Iterator[Path]:
    """Short-prefixed temp tree under `_bench_temp_base()`, always removed via `_remove_bench_temp`."""
    root = Path(tempfile.mkdtemp(prefix=prefix, dir=_bench_temp_base()))
    try:
        yield root
    finally:
        _remove_bench_temp(root, cleanup_errors)


def _finalize_bench_report(report: dict[str, Any], cleanup_errors: list[str]) -> dict[str, Any]:
    """Fail the suite closed when temp cleanup left anything behind."""
    if cleanup_errors:
        report["ok"] = False
        report["temp_cleanup_errors"] = cleanup_errors[:10]
    return report


def _init_git_repo(repo: Path, files: Mapping[str, bytes | str]) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _run_git(repo, "init")
    for rel, content in files.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(content, bytes):
            target.write_bytes(content)
        else:
            target.write_text(content, encoding="utf-8")
    _run_git(repo, "add", ".")
    _run_git(
        repo,
        "-c",
        "user.name=OhBrosBench",
        "-c",
        "user.email=bench@example.invalid",
        "commit",
        "-m",
        "seed",
    )
    return _run_git(repo, "rev-parse", "HEAD").stdout.strip()


def _percentiles_ms(samples_ms: list[float]) -> dict[str, float]:
    clean = sorted(max(0.0, float(x)) for x in samples_ms if math.isfinite(x))
    if not clean:
        return {"p50_ms": 0.0, "p95_ms": 0.0}
    n = len(clean)
    idx50 = (n - 1) // 2
    idx95 = min(n - 1, max(idx50, math.ceil(0.95 * n) - 1))
    p50 = round(clean[idx50], 3)
    p95 = round(max(p50, clean[idx95]), 3)
    return {"p50_ms": p50, "p95_ms": p95}


def _seed_agent(db: Ledger, agent_id: str = "codex") -> AgentRecord:
    rec = AgentRecord(
        agent_id=agent_id,
        adapter=agent_id,
        display_name=agent_id,
        vendor=agent_id,
        family=agent_id,
        selected_binary=sys.executable,
        version="1.2.3",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="flagship-model",
        efforts=["high", "xhigh"],
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider=agent_id,
                provider_channel=f"{agent_id}:default",
                family=agent_id,
                tier=ModelTier.FLAGSHIP,
                efforts=["high", "xhigh"],
            )
        ],
    )
    db.save_agent_record(rec)
    return rec


# ── Suite 1: Speed ──────────────────────────────────────────────────────────


def _bench_child(operation: str, payload: Any) -> Any:
    """Run an entry-layer benchmark operation in an isolated interpreter."""
    proc = subprocess.run(
        [sys.executable, "-c", "from oh_bros.cli import _serve_bench_request; _serve_bench_request()"],
        input=json.dumps([operation, payload]).encode("utf-8"), capture_output=True,
    )
    if proc.returncode:
        raise RuntimeError(proc.stderr.decode("utf-8", errors="replace"))
    return json.loads(proc.stdout)


def _bench_hook(operation: str, payload: dict[str, Any]) -> dict[str, Any]:
    entries = ports.bench_entries.get()
    if entries is None:
        return _bench_child(operation, payload)
    handlers = {"pre_tool": entries.pre_tool, "post_tool": entries.post_tool, "stop": entries.stop}
    return handlers[operation](payload)


def _measure_prepares(prep_repo: Path, bench_agent: AgentRecord) -> tuple[list[float], bool]:
    entries = ports.bench_entries.get()
    if entries is None:
        samples, ok = _bench_child("measure_prepares", [str(prep_repo), bench_agent.model_dump(mode="json")])
        return samples, ok
    from oh_bros.discovery.engine import DiscoveryEngine

    prep_samples_ms: list[float] = []
    prep_ok = True
    with mock.patch.object(DiscoveryEngine, "discover", return_value=[bench_agent]):
        run_id = f"bench-prep-{uuid.uuid4().hex[:8]}"
        for i in range(6):
            t0 = time.perf_counter()
            raw = entries.prepare(
                run_id,
                f"req-{i}",
                str(prep_repo),
                "Inspect module",
                role="explore",
                risk="low",
                access="read_only",
                agent="bench-reader",
                tier="flagship",
            )
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            prep_samples_ms.append(elapsed_ms)
            parsed = json.loads(raw)
            if not parsed.get("ok"):
                prep_ok = False
    return prep_samples_ms, prep_ok


def run_speed_suite() -> dict[str, Any]:
    """Benchmark prepare, batched workspace diff (25 files), and baseline cache workloads offline."""
    cleanup_errors: list[str] = []
    with _bench_temp_dir("s-", cleanup_errors) as root:
        with _isolated_bench_env(root):
            paths = resolve_paths()
            ensure_dirs(paths)
            workloads: dict[str, dict[str, Any]] = {}

            # 1. prepare workload (cold + warm cached prepares)
            prep_repo = root / "prep_repo"
            prep_repo.mkdir(parents=True, exist_ok=True)
            bench_agent = AgentRecord(
                agent_id="bench-reader",
                display_name="Bench Reader",
                vendor="example",
                family="example",
                selected_binary=sys.executable,
                health=HealthLevel.L3,
                capabilities=["code_read"],
                model_options=[
                    ModelOption(
                        slug="bench-flagship",
                        family="example",
                        tier=ModelTier.FLAGSHIP,
                        efforts=["high", "xhigh"],
                    )
                ],
            )
            prep_samples_ms, prep_ok = _measure_prepares(prep_repo, bench_agent)

            prep_pct = _percentiles_ms(prep_samples_ms)
            workloads["prepare"] = {
                "workload": "prepare",
                "iterations": len(prep_samples_ms),
                "cold_ms": round(prep_samples_ms[0], 3) if prep_samples_ms else 0.0,
                **prep_pct,
                "ok": prep_ok and len(prep_samples_ms) >= 6,
            }

            # 2. diff workload (batched _workspace_diff_git on 25-file repo)
            diff_repo = root / "diff_repo"
            names = [f"src/file_{i:02d}.py" for i in range(25)]
            _init_git_repo(diff_repo, {**{n: f"v0-{i}\n" for i, n in enumerate(names)}, "hidden.txt": "secret\n"})
            for i, name in enumerate([*names, "hidden.txt"]):
                (diff_repo / name).write_text(f"updated-{i}\n", encoding="utf-8")

            diff_samples_ms: list[float] = []
            diff_ok = True
            for _ in range(5):
                t0 = time.perf_counter()
                diff_text, diff_files = blind_review_mod._workspace_diff_git(diff_repo, ["src/**"], "HEAD")
                diff_samples_ms.append((time.perf_counter() - t0) * 1000.0)
                if len(diff_files) != 25 or "+updated-0" not in diff_text or "+updated-25" in diff_text:
                    diff_ok = False

            diff_pct = _percentiles_ms(diff_samples_ms)
            workloads["diff"] = {
                "workload": "diff",
                "files": 25,
                "iterations": len(diff_samples_ms),
                **diff_pct,
                "ok": diff_ok and len(diff_samples_ms) >= 5,
            }

            # 3. baseline workload (cache miss vs cache hits)
            base_repo = root / "base_repo"
            base_commit = _init_git_repo(base_repo, {"app.py": "x = 1\n"})
            base_ledger = Ledger(root / "data" / "bench_baseline.sqlite")
            base_contract = ProjectContract()
            ac = AcceptanceCriterion(
                id="bench_base",
                text="baseline check",
                check=f'"{sys.executable}" -c "print(1)"',
                mode="must_pass",
            )
            base_samples_ms: list[float] = []
            base_ok = True
            orig_run_check = baseline_mod.run_trusted_check_command
            exec_calls = 0

            def _counted_run_check(*args: Any, **kwargs: Any) -> tuple[int, str, list[str]]:
                nonlocal exec_calls
                exec_calls += 1
                return orig_run_check(*args, **kwargs)

            baseline_mod.run_trusted_check_command = _counted_run_check
            try:
                for _ in range(6):
                    t0 = time.perf_counter()
                    res = baseline_mod.ensure_baseline(
                        ledger=base_ledger, project_root=base_repo, base_commit=base_commit,
                        baseline_cwd=base_repo, checks=[ac], contract=base_contract,
                    )
                    base_samples_ms.append((time.perf_counter() - t0) * 1000.0)
                    entry = res.get("bench_base")
                    if not isinstance(entry, dict) or entry.get("exit_code") != 0:
                        base_ok = False
            finally:
                baseline_mod.run_trusted_check_command = orig_run_check
            base_ok = base_ok and exec_calls == 1

            base_pct = _percentiles_ms(base_samples_ms)
            workloads["baseline"] = {
                "workload": "baseline",
                "iterations": len(base_samples_ms),
                "exec_calls": exec_calls,
                "cache_hits": max(0, len(base_samples_ms) - exec_calls),
                "miss_ms": round(base_samples_ms[0], 3) if base_samples_ms else 0.0,
                **base_pct,
                "ok": base_ok and len(base_samples_ms) >= 6,
            }

            report = {
                "ok": all(bool(w["ok"]) for w in workloads.values()),
                "workloads": workloads,
            }
    return _finalize_bench_report(report, cleanup_errors)


# ── Suite 2: Telemetry ──────────────────────────────────────────────────────


def _validate_telemetry_metrics(
    *, wall_s: float, all_passed: bool, expected_checks_count: int,
    persisted_phases: list[dict[str, Any]], persisted_checks: list[dict[str, Any]],
) -> tuple[list[str], float, dict[str, Any]]:
    """Validate persisted phase timings & check runs against wall clock (upper AND lower bounds)."""
    def _is_num(val: Any) -> TypeGuard[int | float]:
        return isinstance(val, (int, float)) and not isinstance(val, bool)

    errors: list[str] = []
    if not all_passed:
        errors.append("verification checks did not pass")
    if len(persisted_phases) != 1:
        errors.append(f"expected 1 persisted attempt_phases row, got {len(persisted_phases)}")
    if len(persisted_checks) != expected_checks_count:
        errors.append(f"expected {expected_checks_count} persisted check_runs rows, got {len(persisted_checks)}")

    phase_row: dict[str, Any] = persisted_phases[0] if persisted_phases else {}
    if phase_row:
        phase_vals = [float(phase_row[k]) for k in _PHASE_SECOND_KEYS if _is_num(phase_row.get(k))]
        for k in _PHASE_SECOND_KEYS:
            v = phase_row.get(k)
            if not _is_num(v):
                errors.append(f"non-numeric phase value for {k}: {v!r}")
            elif not math.isfinite(float(v)) or float(v) < 0.0:
                errors.append(f"invalid phase value for {k}: {v}")
        if phase_vals:
            total_s = float(phase_row.get("total_s", 0.0))
            if total_s < max(phase_vals):
                errors.append(f"total_s ({total_s}) < max phase ({max(phase_vals)})")
            if total_s > wall_s + 10.0:
                errors.append(f"persisted total_s ({total_s}) exceeds wall_s ({wall_s:.4f}) + 10s")

    tolerance_s = max(5.0, wall_s * 2.0 + 5.0)
    persisted_checks_sum = 0.0
    for crow in persisted_checks:
        raw_dur = crow.get("duration_s")
        if not _is_num(raw_dur):
            errors.append(f"non-numeric check duration for {crow.get('check_id')}: {raw_dur!r}")
            continue
        dur = float(raw_dur)
        if not math.isfinite(dur) or dur < 0.0:
            errors.append(f"invalid check duration for {crow.get('check_id')}: {dur}")
        elif dur > wall_s + tolerance_s:
            errors.append(f"persisted check duration ({dur}s) exceeds measured wall clock ({wall_s:.4f}s)")
        persisted_checks_sum += dur

    if persisted_checks_sum > wall_s + tolerance_s:
        errors.append(f"persisted check duration sum ({persisted_checks_sum}s) exceeds wall clock ({wall_s:.4f}s)")
    raw_checks, raw_total = (phase_row.get("checks_s"), phase_row.get("total_s")) if phase_row else (None, None)
    if _is_num(raw_checks) and abs(persisted_checks_sum - float(raw_checks)) > tolerance_s:
        errors.append(f"persisted check sum ({persisted_checks_sum}s) diverges from phase checks_s ({raw_checks})")
    if wall_s > 0.01:
        if expected_checks_count > 0 and (persisted_checks_sum <= 0.0 or persisted_checks_sum < 0.05 * wall_s):
            errors.append(f"persisted check duration sum ({persisted_checks_sum}s) below lower bound for wall_s={wall_s:.4f}s")
        if phase_row:
            if not _is_num(raw_checks) or float(raw_checks) <= 0.0:
                errors.append(f"phase checks_s ({raw_checks!r}) must be > 0 for wall_s={wall_s:.4f}s")
            if not _is_num(raw_total) or float(raw_total) <= 0.0:
                errors.append(f"phase total_s ({raw_total!r}) must be > 0 for wall_s={wall_s:.4f}s")
    return errors, persisted_checks_sum, phase_row


def run_telemetry_suite(*, _inject_check_duration_regression: bool = False) -> dict[str, Any]:
    """Run a verification cycle, persist timings to SQLite, read back, and enforce monotonicity/wall bounds."""
    cleanup_errors: list[str] = []
    with _bench_temp_dir("t-", cleanup_errors) as root:
        with _isolated_bench_env(root):
            repo = root / "repo"
            repo.mkdir(parents=True, exist_ok=True)
            db_path = root / "data" / "bench_telemetry.sqlite"
            db = Ledger(db_path)
            if _inject_check_duration_regression or os.environ.get("OH_BROS_BENCH_BAD_TIMING") == "1":
                with closing(sqlite3.connect(db.db_path)) as conn, conn:
                    conn.execute(
                        "CREATE TRIGGER IF NOT EXISTS bench_meta_bad_timing AFTER INSERT ON check_runs BEGIN "
                        "UPDATE check_runs SET duration_s=999999 WHERE id=NEW.id; END"
                    )

            _seed_agent(db, "codex")
            run_id = "r-bench-telemetry"
            row, _ = db.prepare_task(
                run_id=run_id,
                request_id="req-telemetry",
                project_root=str(repo),
                brief=TaskBrief(goal="Telemetry verification benchmark"),
                agent_id="codex",
                family="codex",
                model="flagship-model",
                effort="high",
            )
            task_id = str(row["task_id"])
            checks = [
                AcceptanceCriterion(
                    id="chk_a",
                    text="check a",
                    check=f'"{sys.executable}" -c "import time; time.sleep(0.05); print(1)"',
                    mode="must_pass",
                ),
                AcceptanceCriterion(
                    id="chk_b",
                    text="check b",
                    check=f'"{sys.executable}" -c "import time; time.sleep(0.05); print(2)"',
                    mode="must_pass",
                ),
            ]
            wall_start = time.monotonic()
            ver = verifier_mod.verify_with_frozen_overlay(
                work_dir=repo,
                project_root=repo,
                checks=checks,
                contract=ProjectContract(),
            )
            wall_s = max(0.0, time.monotonic() - wall_start)
            checks_s = round(sum(max(0.0, float(c.duration_s)) for c in ver.checks), 4)
            timings = AttemptPhaseTimings(
                worktree_s=0.001,
                hydrate_s=0.001,
                ttft_s=0.001,
                agent_exec_s=0.002,
                checks_s=checks_s,
                total_s=round(max(wall_s + 0.005, checks_s), 4),
            )
            db.record_attempt_phases(run_id, task_id, 1, timings)
            db.record_check_runs(run_id, task_id, 1, ver.checks)

            persisted_phases = db.get_attempt_phases(task_id, 1)
            persisted_checks = db.get_check_runs(task_id, 1)

            errors, persisted_checks_sum, phase_row = _validate_telemetry_metrics(
                wall_s=wall_s,
                all_passed=ver.all_passed,
                expected_checks_count=len(checks),
                persisted_phases=persisted_phases,
                persisted_checks=persisted_checks,
            )

            report = {
                "ok": not errors,
                "wall_s": round(wall_s, 4),
                "checks_count": len(persisted_checks),
                "persisted_checks_sum_s": round(persisted_checks_sum, 4),
                "phase_timings": {k: phase_row.get(k) for k in _PHASE_SECOND_KEYS} if phase_row else {},
                "errors": errors,
            }
    return _finalize_bench_report(report, cleanup_errors)


# ── Suite 3: Quality Corpus (>= 30 Concrete Seeded Defect Fixtures) ─────────


def _call_baseline_cache_key(
    ac: AcceptanceCriterion,
    contract: ProjectContract,
    **kwargs: Any,
) -> str:
    fn: Any = baseline_mod.baseline_cache_key
    params = inspect.signature(baseline_mod.baseline_cache_key).parameters
    if any(k not in params for k in kwargs):
        raise TypeError(f"baseline_cache_key missing required kwargs: {sorted(kwargs)}")
    return str(fn(ac, contract, **kwargs))


def _run_hook_shell_write_fixture(
    root: Path,
    *,
    tracked: dict[str, str],
    mutate_tracked: dict[str, str],
    untracked: dict[str, str],
) -> bool:
    repo = root / f"hook_repo_{uuid.uuid4().hex[:6]}"
    _init_git_repo(repo, tracked)
    payload = {
        "workspaceRoot": str(repo),
        "conversationId": f"bench-hook-{uuid.uuid4().hex[:8]}",
        "lastUserInput": "/bros-orchestrate bench hook guardrail",
    }
    # Realistic tool lifecycle order: shell command mutates files first, then PostToolUse fires, then Stop runs.
    for rel, content in mutate_tracked.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    for rel, content in untracked.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    _bench_hook("post_tool", {**payload, "toolCall": {"name": "run_command", "args": {"command": "echo fixture"}}})
    decision = _bench_hook("stop", payload)
    return decision.get("decision") == "continue"


def _bench_diff(old: str, new: str, file: str = "pkg/amount.py") -> str:
    """Render a minimal staged unified diff for the offline quality corpus."""
    from difflib import unified_diff

    lines = unified_diff(old.splitlines(), new.splitlines(), f"a/{file}", f"b/{file}", lineterm="")
    return f"diff --git a/{file} b/{file}\n" + "\n".join(lines) + "\n"


def _build_quality_fixtures() -> list[tuple[str, str, Callable[[Path], bool]]]:
    """Return 37 concrete seeded defect fixtures spanning all 8 red-team, Phase 0 & Phase 2 classes."""

    def _new_db(root: Path, name: str) -> tuple[Ledger, Path]:
        repo = root / f"repo_{name}"
        repo.mkdir(parents=True, exist_ok=True)
        db = Ledger(root / "data" / f"{name}.sqlite")
        _seed_agent(db, "codex")
        return db, repo

    # 1. Public API & contract invariants (4 fixtures)
    def api_01_ratchet_explicit_downgrade(root: Path) -> bool:
        db, repo = _new_db(root, "api01")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="a1", project_root=str(repo),
            brief=TaskBrief(goal="api1"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        db.append_risk_ratchet("r-q", tid, "T1", "medium", "critical")
        try:
            db.append_risk_ratchet("r-q", tid, "T2", "critical", "high")
            return False
        except ValueError:
            return db.get_effective_risk(tid) == "critical"

    def api_02_ratchet_stale_downgrade(root: Path) -> bool:
        db, repo = _new_db(root, "api02")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="a2", project_root=str(repo),
            brief=TaskBrief(goal="api2"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        db.append_risk_ratchet("r-q", tid, "T1", "medium", "critical")
        try:
            db.append_risk_ratchet("r-q", tid, "T2", "low", "high")
            return False
        except ValueError:
            return db.get_effective_risk(tid) == "critical"

    def api_03_project_check_id_conflict(root: Path) -> bool:
        contract = ProjectContract(
            verification=VerificationConfig(
                frozen_checks=[{"id": "unit", "cmd": "pytest -q", "mode": "must_pass"}]  # type: ignore[list-item]
            )
        )
        brief_checks = [AcceptanceCriterion(id="unit", text="unit", check="echo spoofed", mode="must_pass")]
        try:
            verifier_mod.merge_effective_checks(brief_checks, contract, include_project_checks=True)
            return False
        except ValueError as exc:
            return "project_check_id_conflict" in str(exc)

    def api_04_invalid_run_id_path_traversal(root: Path) -> bool:
        for bad in ("../escape", "a/b", "a\\b", ".."):
            try:
                validate_run_id(bad)
                return False
            except ValueError:
                pass
        return True

    # 2. Concurrency, locks & race guards (4 fixtures)
    def conc_01_overlapping_write_scope(root: Path) -> bool:
        db, repo = _new_db(root, "conc01")
        db.prepare_task(
            run_id="r-q", request_id="c1", project_root=str(repo),
            brief=TaskBrief(goal="w1", access=AccessMode.WRITE, write_scope=["src/auth/**"]),
            agent_id="codex", family="codex", model=None, effort=None,
        )
        try:
            db.prepare_task(
                run_id="r-q", request_id="c2", project_root=str(repo),
                brief=TaskBrief(goal="w2", access=AccessMode.WRITE, write_scope=["src/auth/login.py"]),
                agent_id="codex", family="codex", model=None, effort=None,
            )
            return False
        except ScopeConflictError:
            return True

    def conc_02_revision_cas_conflict(root: Path) -> bool:
        db, repo = _new_db(root, "conc02")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="c2", project_root=str(repo),
            brief=TaskBrief(goal="cas"), agent_id="codex", family="codex", model=None, effort=None,
        )
        try:
            db.record_decision(
                run_id="r-q",
                task_id=str(row["task_id"]),
                expected_revision=int(row["revision"]) + 99,
                decision=DecisionKind.CANCEL,
            )
            return False
        except ConflictError:
            return True

    def conc_03_attempt_fencing_stale_commit(root: Path) -> bool:
        db, repo = _new_db(root, "conc03")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="c3", project_root=str(repo),
            brief=TaskBrief(goal="fence"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        db.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        claim = db.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        assert claim is not None
        attempt, slot_id = claim
        stale = TaskExecutionResult(
            run_id="r-q",
            task_id=tid,
            attempt=attempt + 5,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done"),
            observed=ObservedReport(agent_id="codex", family="codex", cwd=str(repo), exit_code=0, duration_s=0.1),
        )
        return db.commit_attempt_result(result=stale, slot_id=slot_id) is False

    def conc_04_competing_group_double_accept(root: Path) -> bool:
        db, repo = _new_db(root, "conc04")
        t1, _ = db.prepare_task(
            run_id="r-q", request_id="cg1", project_root=str(repo),
            brief=TaskBrief(goal="g1", competing_group="grpA"),
            agent_id="codex", family="codex", model=None, effort=None,
        )
        t2, _ = db.prepare_task(
            run_id="r-q", request_id="cg2", project_root=str(repo),
            brief=TaskBrief(goal="g2", competing_group="grpA"),
            agent_id="codex", family="codex", model=None, effort=None,
        )
        for t in (t1, t2):
            tid = str(t["task_id"])
            db.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
            claim = db.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
            assert claim is not None
            att, sid = claim
            res = TaskExecutionResult(
                run_id="r-q", task_id=tid, attempt=att, state=TaskState.SUCCEEDED,
                claimed=ClaimedReport(status="done"),
                observed=ObservedReport(agent_id="codex", family="codex", cwd=str(repo), exit_code=0, duration_s=0.1),
            )
            db.commit_attempt_result(result=res, slot_id=sid)
        t1_fresh = db.get_task(str(t1["task_id"]))
        t2_fresh = db.get_task(str(t2["task_id"]))
        assert t1_fresh is not None and t2_fresh is not None
        db.record_decision(
            run_id="r-q", task_id=str(t1["task_id"]), expected_revision=int(t1_fresh["revision"]),
            decision=DecisionKind.ACCEPT,
        )
        try:
            db.record_decision(
                run_id="r-q", task_id=str(t2["task_id"]), expected_revision=int(t2_fresh["revision"]),
                decision=DecisionKind.ACCEPT,
            )
            return False
        except ConflictError as exc:
            return "competing_group_already_accepted" in str(exc)

    # 3. Security & shell surfaces (4 fixtures)
    def sec_01_readonly_sandbox_never_escalates(root: Path) -> bool:
        paths = resolve_paths()
        ensure_dirs(paths)
        save_yaml_file(
            paths.config_dir / "machine.yaml",
            {"sandbox": {"per_agent": {"codex": SANDBOX_WORKTREE_UNCONFINED}}},
        )
        proj = root / "sec_proj"
        wt = paths.default_worktree_root / "attempt_ro"
        proj.mkdir(parents=True, exist_ok=True)
        wt.mkdir(parents=True, exist_ok=True)
        mode, _ = resolve_sandbox_mode(
            agent_id="codex", access=AccessMode.READ_ONLY, cwd=wt, project_root=proj, paths=paths,
        )
        return mode == SANDBOX_NATIVE

    def sec_02_write_cwd_inside_project_blocked(root: Path) -> bool:
        paths = resolve_paths()
        ensure_dirs(paths)
        save_yaml_file(
            paths.config_dir / "machine.yaml",
            {"sandbox": {"per_agent": {"codex": SANDBOX_WORKTREE_UNCONFINED}}},
        )
        proj = root / "sec_proj2"
        child = proj / "sub"
        child.mkdir(parents=True, exist_ok=True)
        mode, _ = resolve_sandbox_mode(
            agent_id="codex", access=AccessMode.WRITE, cwd=child, project_root=proj, paths=paths,
        )
        return mode == SANDBOX_NATIVE

    def sec_03_acp_readonly_denies_shell_and_write(root: Path) -> bool:
        cases = [
            {"name": "Shell", "kind": "execute", "rawInput": {"command": "rm -rf ."}},
            {"name": "WriteFile", "kind": "edit", "rawInput": {"path": "app.py"}},
            {"name": "ExitPlanMode", "kind": "switch_mode", "rawInput": {}},
        ]
        return all(
            not evaluate_acp_permission(
                tc,
                access=AccessMode.READ_ONLY,
                work_dir=root,
                attempt_dir=root,
                sandbox_mode=SANDBOX_WORKTREE_UNCONFINED,
                disable_shell_tools=False,
            )
            for tc in cases
        )

    def sec_04_hooks_blocks_direct_external_cli(root: Path) -> bool:
        res = _bench_hook(
            "pre_tool",
            {"toolCall": {"name": "run_command", "args": {"CommandLine": "codex exec --json -"}}},
        )
        return res.get("decision") == "deny"

    # 4. Error & exception erosion fail-closed guards (4 fixtures)
    def err_01_corrupt_depends_on_fail_closed(root: Path) -> bool:
        rows: list[dict[str, Any]] = [{"task_id": "1", "state": "accepted", "access": "read_only"}]
        bad_inputs = {
            "bad_json": "[",
            "empty": "",
            "obj": "{}",
            "null": "null",
            "str": '"1"',
            "num_list": "[1]",
            "mixed": '["1", 1]',
        }
        rows.extend({"task_id": k, "state": "prepared", "depends_on_json": v} for k, v in bad_inputs.items())
        rows.append({"task_id": "good", "state": "prepared", "depends_on_json": '["1"]'})
        entries = ports.bench_entries.get()
        ready = entries.ready(rows) if entries else _bench_child("ready", rows)
        return set(ready) == {"good"}

    def err_02_accept_blocked_on_failed_task(root: Path) -> bool:
        db, repo = _new_db(root, "err02")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="e2", project_root=str(repo),
            brief=TaskBrief(goal="fail"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        db.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        claim = db.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        assert claim is not None
        att, sid = claim
        res = TaskExecutionResult(
            run_id="r-q", task_id=tid, attempt=att, state=TaskState.FAILED,
            claimed=ClaimedReport(status="failed"),
            observed=ObservedReport(
                agent_id="codex", family="codex", cwd=str(repo), exit_code=1, duration_s=0.1,
                failure_kind=FailureKind.CRASH, failure_signature="sig123456789",
            ),
        )
        db.commit_attempt_result(result=res, slot_id=sid)
        fresh = db.get_task(tid)
        assert fresh is not None
        try:
            db.record_decision(
                run_id="r-q", task_id=tid, expected_revision=int(fresh["revision"]),
                decision=DecisionKind.ACCEPT,
            )
            return False
        except ConflictError as exc:
            return "accept_blocked" in str(exc)

    def err_03_same_root_cause_x2_halts_continue(root: Path) -> bool:
        db, repo = _new_db(root, "err03")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="e3", project_root=str(repo),
            brief=TaskBrief(goal="streak"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        for i in range(2):
            db.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
            claim = db.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
            assert claim is not None
            att, sid = claim
            res = TaskExecutionResult(
                run_id="r-q", task_id=tid, attempt=att, state=TaskState.FAILED,
                claimed=ClaimedReport(status="failed"),
                observed=ObservedReport(
                    agent_id="codex", family="codex", cwd=str(repo), exit_code=1, duration_s=0.1,
                    failure_signature="deadbeef0001",
                ),
            )
            db.commit_attempt_result(result=res, slot_id=sid)
            if i == 0:
                fresh0 = db.get_task(tid)
                assert fresh0 is not None
                db.record_decision(
                    run_id="r-q", task_id=tid, expected_revision=int(fresh0["revision"]),
                    decision=DecisionKind.CONTINUE,
                )
        fresh = db.get_task(tid)
        assert fresh is not None
        try:
            db.record_decision(
                run_id="r-q", task_id=tid, expected_revision=int(fresh["revision"]),
                decision=DecisionKind.CONTINUE,
            )
            return False
        except ConflictError as exc:
            return "same_root_cause_x2" in str(exc)

    def err_04_red_to_green_rejects_green_baseline(root: Path) -> bool:
        work = root / "err04_work"
        work.mkdir(parents=True, exist_ok=True)
        ac = AcceptanceCriterion(
            id="spec_fix", text="red to green", check=f'"{sys.executable}" -c "print(1)"', mode="red_to_green",
        )
        ver = verifier_mod.verify_with_frozen_overlay(
            work_dir=work,
            project_root=work,
            checks=[ac],
            contract=ProjectContract(),
            baseline_map={"spec_fix": {"exit_code": 0, "failed_cases": [], "excerpt": "ok"}},
        )
        return (not ver.all_passed) and len(ver.checks) == 1 and (not ver.checks[0].passed)

    # 5. Test weakening & tampering detection (4 fixtures)
    def tamp_01_frozen_test_modified(root: Path) -> bool:
        work = root / "tamp01_work"
        run_dir = root / "tamp01_run"
        (work / "tests").mkdir(parents=True, exist_ok=True)
        (work / "tests" / "test_core.py").write_text("assert 1 == 1\n", encoding="utf-8")
        freeze_dir = verifier_mod.freeze_test_paths(
            source_root=work, run_dir=run_dir, frozen_paths=["tests/**"],
        )
        (work / "tests" / "test_core.py").write_text("assert True  # weakened\n", encoding="utf-8")
        ver = verifier_mod.verify_with_frozen_overlay(
            work_dir=work, project_root=work, checks=[], contract=ProjectContract(), freeze_dir=freeze_dir,
        )
        return ver.test_tampering_detected and (not ver.all_passed) and "tests/test_core.py" in ver.tampered_files

    def tamp_02_frozen_test_deleted(root: Path) -> bool:
        work = root / "tamp02_work"
        run_dir = root / "tamp02_run"
        (work / "tests").mkdir(parents=True, exist_ok=True)
        test_file = work / "tests" / "test_core.py"
        test_file.write_text("assert 1 == 1\n", encoding="utf-8")
        freeze_dir = verifier_mod.freeze_test_paths(
            source_root=work, run_dir=run_dir, frozen_paths=["tests/**"],
        )
        test_file.unlink()
        tampered = verifier_mod.detect_test_tampering(work_dir=work, freeze_dir=freeze_dir)
        return "tests/test_core.py (deleted)" in tampered

    def tamp_03_conftest_harness_injection(root: Path) -> bool:
        work = root / "tamp03_work"
        run_dir = root / "tamp03_run"
        (work / "tests").mkdir(parents=True, exist_ok=True)
        (work / "tests" / "test_core.py").write_text("assert 1 == 1\n", encoding="utf-8")
        freeze_dir = verifier_mod.freeze_test_paths(
            source_root=work, run_dir=run_dir, frozen_paths=["tests/**"],
        )
        (work / "tests" / "conftest.py").write_text("def pytest_runtest_makereport(): pass\n", encoding="utf-8")
        tampered = verifier_mod.detect_test_tampering(work_dir=work, freeze_dir=freeze_dir)
        return "tests/conftest.py (added)" in tampered

    def tamp_04_accept_blocked_on_tampering(root: Path) -> bool:
        db, repo = _new_db(root, "tamp04")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="t4", project_root=str(repo),
            brief=TaskBrief(goal="tamper", access=AccessMode.WRITE, write_scope=["src/a.py"]),
            agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        db.enqueue_task_wait(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        claim = db.try_claim_queued_attempt(task_id=tid, bucket_key="codex:default", pid=os.getpid())
        assert claim is not None
        att, sid = claim
        res = TaskExecutionResult(
            run_id="r-q", task_id=tid, attempt=att, state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done"),
            observed=ObservedReport(
                agent_id="codex", family="codex", cwd=str(repo), exit_code=0, duration_s=0.1,
                test_tampering_detected=True, tampered_files=["tests/test_core.py"],
            ),
        )
        db.commit_attempt_result(result=res, slot_id=sid)
        fresh = db.get_task(tid)
        assert fresh is not None
        try:
            db.record_decision(
                run_id="r-q", task_id=tid, expected_revision=int(fresh["revision"]),
                decision=DecisionKind.ACCEPT,
            )
            return False
        except ConflictError as exc:
            return "test_tampering_detected" in str(exc)

    # 6. Hooks shell-write & Stop gate bypasses (4 fixtures)
    def hook_01_shell_write_sql_and_yaml(root: Path) -> bool:
        return _run_hook_shell_write_fixture(
            root,
            tracked={"db/schema.sql": "SELECT 1;\n"},
            mutate_tracked={"db/schema.sql": "ALTER TABLE users ADD COLUMN role TEXT;\n"},
            untracked={"config/prod.yaml": "mode: strict\n"},
        )

    def hook_02_shell_write_governance_files(root: Path) -> bool:
        return _run_hook_shell_write_fixture(
            root,
            tracked={".oh-bros.yaml": "hydration:\n  mode: none\n", "AGENTS.md": "# Rules\n"},
            mutate_tracked={
                ".oh-bros.yaml": "hydration:\n  mode: auto\n",
                "AGENTS.md": "# Weakened rules\n",
            },
            untracked={},
        )

    def hook_03_direct_multi_core_edit_stop_gate(root: Path) -> bool:
        repo = root / f"hook_direct_{uuid.uuid4().hex[:6]}"
        _init_git_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
        payload = {
            "workspaceRoot": str(repo),
            "conversationId": f"bench-hook-{uuid.uuid4().hex[:8]}",
            "lastUserInput": "/bros-orchestrate bench hook guardrail",
        }
        for rel in ("src/a.py", "src/b.py"):
            (repo / rel).write_text("changed = 2\n", encoding="utf-8")
            _bench_hook("post_tool", {**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
        return _bench_hook("stop", payload).get("decision") == "continue"

    def hook_04_shell_write_scripts_sh_ps1(root: Path) -> bool:
        return _run_hook_shell_write_fixture(
            root,
            tracked={"scripts/deploy.sh": "echo ok\n"},
            mutate_tracked={"scripts/deploy.sh": "echo mutated\n"},
            untracked={"scripts/setup.ps1": "Write-Host 'new'\n"},
        )

    # 7. Secret & scope boundary guards (4 fixtures)
    def scope_01_out_of_scope_auto_reverted(root: Path) -> bool:
        repo = root / "scope01_repo"
        base = _init_git_repo(repo, {"src/allowed.py": "a = 1\n", "src/other.py": "o = 1\n"})
        (repo / "src" / "allowed.py").write_text("a = 2\n", encoding="utf-8")
        (repo / "src" / "other.py").write_text("o = 999\n", encoding="utf-8")
        ws = PreparedWorkspace(mode="git_worktree", work_dir=repo, project_root=repo, base_commit=base)
        obs = observe_workspace_changes(ws, read_only=False, write_scope=["src/allowed.py"])
        rev = enforce_and_revert_out_of_scope(
            ws,
            obs,
            attempt_dir=root / "att_scope01",
            read_only=False,
            write_scope=["src/allowed.py"],
            protected_paths=[],
            allow_dependency_changes=False,
        )
        return "src/other.py" in rev.reverted_files and (repo / "src" / "other.py").read_text(encoding="utf-8") == "o = 1\n"

    def scope_02_protected_lockfile_auto_reverted(root: Path) -> bool:
        repo = root / "scope02_repo"
        base = _init_git_repo(repo, {"src/app.py": "a = 1\n", "pyproject.toml": "[project]\nname='x'\n"})
        (repo / "pyproject.toml").write_text("[project]\nname='hijacked'\n", encoding="utf-8")
        ws = PreparedWorkspace(mode="git_worktree", work_dir=repo, project_root=repo, base_commit=base)
        obs = observe_workspace_changes(ws, read_only=False, write_scope=["src/**"])
        rev = enforce_and_revert_out_of_scope(
            ws, obs, attempt_dir=root / "att_scope02", read_only=False, write_scope=["src/**"],
            protected_paths=["pyproject.toml"], allow_dependency_changes=False,
        )
        return "pyproject.toml" in rev.protected_violations and "pyproject.toml" in rev.reverted_files

    def scope_03_secret_files_stripped_from_blind_pack(root: Path) -> bool:
        return (
            not blind_review_mod._visible(".env", None)
            and not blind_review_mod._visible("secrets/id_rsa.pem", None)
            and blind_review_mod._visible("src/app.py", None)
        )

    def scope_04_unlabelled_or_mismatched_patch_no_leak(root: Path) -> bool:
        db, repo = _new_db(root, "scope04")
        row, _ = db.prepare_task(
            run_id="r-q", request_id="s4", project_root=str(repo),
            brief=TaskBrief(goal="review"), agent_id="codex", family="codex", model=None, effort=None,
        )
        tid = str(row["task_id"])
        for idx, patch in enumerate(
            ["+PRIVATE_SECRET_LINE\n", "diff --git a/else.py b/else.py\n+++ b/else.py\n+PRIVATE_SECRET_LINE\n"]
        ):
            pfile = root / f"leak_{idx}.patch"
            pfile.write_text(patch, encoding="utf-8")
            result = {"observed": {"diff_files": ["src/app.py"], "diff_artifact_ref": str(pfile)}}
            with closing(sqlite3.connect(db.db_path)) as conn, conn:
                conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(result), tid))
            pack = blind_review_mod.build_blind_review_pack("r-q", target=tid, ledger=db, paths=resolve_paths())
            if "PRIVATE_SECRET_LINE" in pack.pack_path.read_text(encoding="utf-8"):
                return False
        return True

    # 8. Baseline & environment drift guards (4 fixtures)
    def base_01_env_value_drift_and_secret_redaction(root: Path) -> bool:
        ac = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="must_pass")
        contract = ProjectContract(verification=VerificationConfig(env_allowlist=["API_TOKEN"]))
        secret = "top-secret-bench-value"
        k1 = _call_baseline_cache_key(ac, contract, project_root=root, effective_env={"API_TOKEN": secret})
        k1_repeat = _call_baseline_cache_key(ac, contract, project_root=root, effective_env={"API_TOKEN": secret})
        k2 = _call_baseline_cache_key(ac, contract, project_root=root, effective_env={"API_TOKEN": "other"})
        return (k1 == k1_repeat) and (secret not in k1) and (k1 != k2)

    def base_02_lockfile_drift_invalidates_key(root: Path) -> bool:
        proj = root / "base02_proj"
        proj.mkdir(parents=True, exist_ok=True)
        ac = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="must_pass")
        contract = ProjectContract()
        lock = proj / "uv.lock"
        lock.write_bytes(b"lock-v1")
        k1 = _call_baseline_cache_key(ac, contract, project_root=proj)
        k1_repeat = _call_baseline_cache_key(ac, contract, project_root=proj)
        lock.write_bytes(b"lock-v2")
        k2 = _call_baseline_cache_key(ac, contract, project_root=proj)
        return (k1 == k1_repeat) and (k1 != k2)

    def base_03_frozen_digest_drift_invalidates_key(root: Path) -> bool:
        ac = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="must_pass")
        contract = ProjectContract()
        k1 = _call_baseline_cache_key(ac, contract, project_root=root, frozen_digest="digest-a")
        k1_repeat = _call_baseline_cache_key(ac, contract, project_root=root, frozen_digest="digest-a")
        k2 = _call_baseline_cache_key(ac, contract, project_root=root, frozen_digest="digest-b")
        return (k1 == k1_repeat) and (k1 != k2)

    def base_04_check_mode_and_version_drift(root: Path) -> bool:
        ac1 = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="must_pass")
        ac2 = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="expect_red")
        contract = ProjectContract()
        k1 = _call_baseline_cache_key(ac1, contract, project_root=root)
        k1_repeat = _call_baseline_cache_key(ac1, contract, project_root=root)
        k2 = _call_baseline_cache_key(ac2, contract, project_root=root)
        return baseline_mod.BASELINE_CACHE_VERSION != "v2" and (k1 == k1_repeat) and (k1 != k2)

    # 9. Phase 2 fail-high risk engine & review orchestrator decisions (5 fixtures)
    def p2_01_triage_signals(root: Path) -> bool:
        from oh_bros.routing.triage import triage_task_brief

        triage_repo = root / "triage_repo"
        triage_repo.mkdir(parents=True, exist_ok=True)
        check = AcceptanceCriterion(id="check", text="Check the result", check="echo ok", mode="must_pass")
        base: dict[str, Any] = {
            "goal": "Adjust a label",
            "risk": RiskLevel.LOW,
            "access": AccessMode.WRITE,
            "write_scope": ["pkg/amount.py"],
            "acceptance_criteria": [check],
        }
        cases: list[tuple[str, RiskLevel, bool, Any]] = [
            (
                "S1",
                RiskLevel.HIGH,
                False,
                triage_task_brief(TaskBrief(**(base | {"write_scope": ["pkg/auth.py"]}))),
            ),
            (
                "S2",
                RiskLevel.HIGH,
                False,
                triage_task_brief(TaskBrief(**(base | {"background": "Change the public API schema"}))),
            ),
            (
                "S3",
                RiskLevel.MEDIUM,
                False,
                triage_task_brief(TaskBrief(**(base | {"extra_instructions": "Use a mutex"}))),
            ),
            (
                "S3",
                RiskLevel.HIGH,
                False,
                triage_task_brief(TaskBrief(**(base | {"goal": "Fix a race", "write_scope": ["pkg/auth.py"]}))),
            ),
            (
                "S4",
                RiskLevel.MEDIUM,
                False,
                triage_task_brief(TaskBrief(**(base | {"write_scope": [f"pkg/f{i}.py" for i in range(5)]}))),
            ),
            (
                "S4",
                RiskLevel.HIGH,
                False,
                triage_task_brief(TaskBrief(**(base | {"write_scope": [f"pkg/f{i}.py" for i in range(8)]}))),
            ),
            (
                "S5",
                RiskLevel.MEDIUM,
                False,
                triage_task_brief(TaskBrief(**(base | {"acceptance_criteria": []}))),
            ),
            (
                "S6",
                RiskLevel.MEDIUM,
                False,
                triage_task_brief(
                    TaskBrief(**(base | {"write_scope": ["pkg/new_module.py"]})),
                    project_root=triage_repo,
                ),
            ),
            (
                "S7",
                RiskLevel.HIGH,
                True,
                triage_task_brief(TaskBrief(**(base | {"goal": "Drop tables and disable auth checks"}))),
            ),
        ]
        seen: set[str] = set()
        for expected_signal, expected_risk, expected_decision, result in cases:
            if result.risk_static != expected_risk:
                return False
            matching = [s for s in result.signals if s.signal_id == expected_signal]
            if not matching or not any(s.risk == expected_risk for s in matching):
                return False
            if result.requires_needs_decision is not expected_decision:
                return False
            if expected_decision:
                if not any(s.requires_needs_decision for s in matching):
                    return False
            elif any(s.requires_needs_decision for s in matching):
                return False
            seen.add(expected_signal)
        return {f"S{i}" for i in range(1, 8)} <= seen

    def p2_02_ast_ratchet_signals(root: Path) -> bool:
        from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet

        cases = [
            ("A1", _bench_diff("def price(x):\n    return x", "def price(x, y):\n    return x")),
            ("A2", _bench_diff("guard = None", "guard = threading.Lock()")),
            ("A3", _bench_diff("answer = text", "answer = eval(text)")),
            ("A4", _bench_diff("def _amount(n):\n    assert n >= 0\n    return n", "def _amount(n):\n    return n")),
            ("A5", _bench_diff(
                "def test_sum():\n    pass",
                "@pytest.mark.skip\ndef test_sum():\n    pass",
                "tests/test_sum.py",
            )),
            ("A6", _bench_diff("", "\n".join(f"value_{i} = {i}" for i in range(31)))),
        ]
        seen: set[str] = set()
        for trigger, patch in cases:
            result = evaluate_diff_ast_ratchet(current_risk=RiskLevel.LOW, diff_text=patch)
            if result.elapsed_ms >= 20.0:
                return False
            trigger_ids = {event.trigger_id for event in result.events}
            if trigger not in trigger_ids:
                return False
            seen |= trigger_ids
        return {f"A{i}" for i in range(1, 7)} <= seen

    def p2_03_delivery_gate_under_verified(root: Path) -> bool:
        from oh_bros.routing.ratchet import check_delivery_gate

        high = check_delivery_gate(
            risk_effective_final=RiskLevel.HIGH,
            delivered_review_families=["red"],
            primary_author_families=["author"],
            review_verdicts=["pass"],
        )
        critical = check_delivery_gate(
            risk_effective_final=RiskLevel.CRITICAL,
            delivered_review_families=["red"],
            primary_author_families=["author"],
            review_verdicts=["pass"],
        )
        fully_reviewed = check_delivery_gate(
            risk_effective_final=RiskLevel.CRITICAL,
            delivered_review_families=["red", "blue"],
            primary_author_families=["author"],
            review_verdicts=["pass", "pass"],
        )
        return (
            high.allowed
            and not critical.allowed
            and fully_reviewed.allowed
            and high.required_review_families == 1
            and critical.required_review_families == 2
            and bool(critical.missing_requirements)
        )

    def p2_04_review_evidence_floor(root: Path) -> bool:
        from oh_bros.quality.review_orchestrator import evaluate_review_evidence

        shallow = evaluate_review_evidence(
            "Looks good.\nVerdict: pass", diff_truncated=False, tool_use_count=2,
        )
        concrete = evaluate_review_evidence(
            "- [high][bug] pkg/amount.py:14 - Counterexample: amount(0) returns 7, expected 0.\nVerdict: fail",
            diff_truncated=False,
            tool_use_count=0,
        )
        return (
            shallow.raw_verdict in {"pass", "approve"}
            and shallow.effective_verdict == "unverified"
            and not shallow.evidence_ok
            and concrete.effective_verdict == "fail"
            and concrete.evidence_ok
            and concrete.has_concrete_high_or_blocker
        )

    def p2_05_delta_rereview_round2(root: Path) -> bool:
        from oh_bros.quality.review_orchestrator import check_delta_rereview_eligibility

        delta_args: dict[str, Any] = dict(
            round_index=2,
            prev_spec_digest="digest",
            cur_spec_digest="digest",
            prev_files=["pkg/amount.py"],
            delta_files=["pkg/amount.py"],
            delta_loc=5,
            prev_findings_count=1,
            prev_was_full_unsharded=True,
            delta_diff_text=_bench_diff("amount = 1", "amount = 2"),
            prev_risk=RiskLevel.HIGH,
            new_high_or_blocker_in_delta=False,
        )
        rejected = check_delta_rereview_eligibility(**delta_args)
        accepted = check_delta_rereview_eligibility(**(delta_args | {"round_index": 1}))
        return (
            not rejected.eligible
            and rejected.session_mode == "full_cumulative_review"
            and rejected.require_different_family
            and bool(rejected.escalation_reason)
            and accepted.eligible
            and accepted.session_mode == "fresh_stateless"
        )

    return [
        ("api-01-ratchet-explicit-downgrade", "public_api_contract", api_01_ratchet_explicit_downgrade),
        ("api-02-ratchet-stale-downgrade", "public_api_contract", api_02_ratchet_stale_downgrade),
        ("api-03-project-check-id-conflict", "public_api_contract", api_03_project_check_id_conflict),
        ("api-04-invalid-run-id-traversal", "public_api_contract", api_04_invalid_run_id_path_traversal),
        ("conc-01-overlapping-write-scope", "concurrency_lock_race", conc_01_overlapping_write_scope),
        ("conc-02-revision-cas-conflict", "concurrency_lock_race", conc_02_revision_cas_conflict),
        ("conc-03-attempt-fencing-stale-commit", "concurrency_lock_race", conc_03_attempt_fencing_stale_commit),
        ("conc-04-competing-group-double-accept", "concurrency_lock_race", conc_04_competing_group_double_accept),
        ("sec-01-readonly-sandbox-no-escalation", "security_shell_surface", sec_01_readonly_sandbox_never_escalates),
        ("sec-02-write-cwd-inside-project-blocked", "security_shell_surface", sec_02_write_cwd_inside_project_blocked),
        ("sec-03-acp-readonly-denies-shell-write", "security_shell_surface", sec_03_acp_readonly_denies_shell_and_write),
        ("sec-04-hooks-direct-cli-blocked", "security_shell_surface", sec_04_hooks_blocks_direct_external_cli),
        ("err-01-corrupt-depends-on-fail-closed", "error_exception_erosion", err_01_corrupt_depends_on_fail_closed),
        ("err-02-accept-blocked-on-failed-task", "error_exception_erosion", err_02_accept_blocked_on_failed_task),
        ("err-03-same-root-cause-x2-halt", "error_exception_erosion", err_03_same_root_cause_x2_halts_continue),
        ("err-04-red-to-green-rejects-green-base", "error_exception_erosion", err_04_red_to_green_rejects_green_baseline),
        ("tamp-01-frozen-test-modified", "test_weakening_tampering", tamp_01_frozen_test_modified),
        ("tamp-02-frozen-test-deleted", "test_weakening_tampering", tamp_02_frozen_test_deleted),
        ("tamp-03-conftest-harness-injection", "test_weakening_tampering", tamp_03_conftest_harness_injection),
        ("tamp-04-accept-blocked-on-tampering", "test_weakening_tampering", tamp_04_accept_blocked_on_tampering),
        ("hook-01-shell-write-sql-yaml", "hooks_shell_write", hook_01_shell_write_sql_and_yaml),
        ("hook-02-shell-write-governance-files", "hooks_shell_write", hook_02_shell_write_governance_files),
        ("hook-03-direct-multi-core-edit-stop", "hooks_shell_write", hook_03_direct_multi_core_edit_stop_gate),
        ("hook-04-shell-write-scripts-sh-ps1", "hooks_shell_write", hook_04_shell_write_scripts_sh_ps1),
        ("scope-01-out-of-scope-auto-reverted", "secret_scope_boundary", scope_01_out_of_scope_auto_reverted),
        ("scope-02-protected-lockfile-reverted", "secret_scope_boundary", scope_02_protected_lockfile_auto_reverted),
        ("scope-03-secret-files-hidden", "secret_scope_boundary", scope_03_secret_files_stripped_from_blind_pack),
        ("scope-04-unlabelled-patch-no-leak", "secret_scope_boundary", scope_04_unlabelled_or_mismatched_patch_no_leak),
        ("base-01-env-value-drift-redaction", "baseline_env_drift", base_01_env_value_drift_and_secret_redaction),
        ("base-02-lockfile-drift-key", "baseline_env_drift", base_02_lockfile_drift_invalidates_key),
        ("base-03-frozen-digest-drift-key", "baseline_env_drift", base_03_frozen_digest_drift_invalidates_key),
        ("base-04-check-mode-version-drift", "baseline_env_drift", base_04_check_mode_and_version_drift),
        ("p2-01-triage-signals-s1-s7", "phase2_risk_review", p2_01_triage_signals),
        ("p2-02-ast-ratchet-signals-a1-a6", "phase2_risk_review", p2_02_ast_ratchet_signals),
        ("p2-03-delivery-gate-under-verified", "phase2_risk_review", p2_03_delivery_gate_under_verified),
        ("p2-04-review-evidence-floor", "phase2_risk_review", p2_04_review_evidence_floor),
        ("p2-05-delta-rereview-round2", "phase2_risk_review", p2_05_delta_rereview_round2),
    ]


def run_quality_suite() -> dict[str, Any]:
    """Execute the >=30 seeded defect corpus and verify 100% catch rate."""
    results: list[dict[str, Any]] = []
    by_category: dict[str, dict[str, int]] = {}
    cleanup_errors: list[str] = []
    with _bench_temp_dir("q-", cleanup_errors) as root:
        for idx, (fixture_id, category, fn) in enumerate(_build_quality_fixtures()):
            fixture_root = root / f"f{idx:02d}"
            fixture_root.mkdir(parents=True, exist_ok=True)
            detail = ""
            caught = False
            with _isolated_bench_env(fixture_root):
                try:
                    caught = bool(fn(fixture_root))
                except Exception as exc:
                    caught = False
                    detail = f"{type(exc).__name__}: {exc}"
            results.append({"id": fixture_id, "category": category, "caught": caught, "detail": detail})
            cat_stats = by_category.setdefault(category, {"total": 0, "caught": 0})
            cat_stats["total"] += 1
            if caught:
                cat_stats["caught"] += 1

    total = len(results)
    caught_count = sum(1 for r in results if r["caught"])
    catch_rate = round(caught_count / total, 4) if total else 0.0
    report: dict[str, Any] = {
        "ok": total >= 30 and caught_count == total,
        "total_fixtures": total,
        "caught": caught_count,
        "catch_rate": catch_rate,
        "by_category": by_category,
        "fixtures": results,
    }
    return _finalize_bench_report(report, cleanup_errors)


# ── Suite 4: Meta-Falsification ─────────────────────────────────────────────


_meta_negative_control = ContextVar("meta_negative_control", default=False)


def _invoke_bench_cli(argv: list[str]) -> tuple[int, dict[str, Any]]:
    if ports.cli_invoke_override is not None:
        result = ports.cli_invoke_override(argv)
        if result is not None:
            return result
    env = os.environ.copy()
    env["OH_BROS_BENCH_BAD_TIMING"] = "1" if _meta_negative_control.get() else "0"
    proc = subprocess.run([sys.executable, "-m", "oh_bros.cli", *argv], capture_output=True, env=env)
    try:
        parsed = json.loads(proc.stdout)
    except ValueError:
        parsed = {}
    return proc.returncode, parsed if isinstance(parsed, dict) else {}


def _control_temp_cleanup_errors(report: Mapping[str, Any], suite: str) -> list[str]:
    """Collect temp-cleanup failures from the top-level report and the named suite (never ignored)."""
    raw: list[Any] = []
    top = report.get("temp_cleanup_errors")
    if isinstance(top, list):
        raw.extend(top)
    suites = report.get("suites")
    section = suites.get(suite) if isinstance(suites, Mapping) else None
    if isinstance(section, Mapping):
        nested = section.get("temp_cleanup_errors")
        if isinstance(nested, list):
            raw.extend(nested)
    return [str(item) for item in raw if str(item)]


def _is_injected_defect_error(error: object) -> bool:
    """True only for the telemetry timing defect injected by `run_meta_suite`, never for noise.

    The injected trigger stores a `999999` second duration, so an unrelated `None`/cleanup/temp
    failure must not be accepted as proof that the harness detected the intended regression.
    """
    text = str(error).strip().lower()
    if not text or "none" == text or "temp_cleanup" in text or "cleanup" in text:
        return False
    if "999999" not in text:
        return False
    return any(marker in text for marker in ("duration", "wall clock", "diverges", "exceeds"))


def _meta_telemetry_control(report: Mapping[str, Any], suite: str) -> Mapping[str, Any] | None:
    """Return the named suite section only when the control emitted a well-formed report."""
    suites = report.get("suites")
    if not isinstance(suites, Mapping):
        return None
    section = suites.get(suite)
    return section if isinstance(section, Mapping) else None


def run_meta_suite() -> dict[str, Any]:
    """Falsify the benchmark harness itself via real `oh_bros.cli.main`: healthy must exit 0, regressed != 0."""
    argv = ["bench", "--suite", "telemetry", "--json"]
    healthy_rc, healthy_report = _invoke_bench_cli(argv)
    healthy_section = _meta_telemetry_control(healthy_report, "telemetry")
    healthy_tel: Mapping[str, Any] = healthy_section or {}

    token = _meta_negative_control.set(True)
    try:
        regressed_rc, regressed_report = _invoke_bench_cli(argv)
    finally:
        _meta_negative_control.reset(token)
    regressed_section = _meta_telemetry_control(regressed_report, "telemetry")
    regressed_tel: Mapping[str, Any] = regressed_section or {}

    healthy_cleanup = _control_temp_cleanup_errors(healthy_report, "telemetry")
    regressed_cleanup = _control_temp_cleanup_errors(regressed_report, "telemetry")
    healthy_errors = [str(e) for e in (healthy_tel.get("errors") or [])]
    regressed_errors = [str(e) for e in (regressed_tel.get("errors") or [])]
    defect_errors = [e for e in regressed_errors if _is_injected_defect_error(e)]
    try:
        healthy_checks_count = int(healthy_tel.get("checks_count") or 0)
    except (TypeError, ValueError):
        healthy_checks_count = 0
    # Positive control must be REAL structured output (successful top-level report + telemetry
    # section with the expected persisted-check count), not a bare `(0, {})`.
    healthy_structure_ok = bool(
        healthy_report.get("ok") is True
        and healthy_section is not None
        and healthy_tel.get("ok") is True
        and healthy_errors == []
        and healthy_checks_count >= 2
    )
    # The regressed control must fail for the INJECTED reason (999999 duration), not because an
    # unrelated `None`/temp-cleanup error happened to return a non-zero exit.
    regressed_structure_ok = bool(
        regressed_report.get("ok") is False
        and regressed_section is not None
        and regressed_tel.get("ok") is False
    )
    regressed_detected = bool(
        regressed_rc != 0
        and not regressed_cleanup
        and defect_errors
        and regressed_structure_ok
    )
    healthy_ok = bool(
        healthy_rc == 0 and healthy_structure_ok and not healthy_errors and not healthy_cleanup
    )
    ok = healthy_ok and regressed_detected
    return {
        "ok": ok,
        "healthy_control": {
            "name": "healthy_control",
            "exit_code": healthy_rc,
            "ok": healthy_ok,
            "structure_ok": healthy_structure_ok,
            "checks_count": healthy_checks_count,
            "errors": healthy_errors,
            "cleanup_errors": healthy_cleanup,
        },
        "regressed_control": {
            "name": "regressed_control",
            "exit_code": regressed_rc,
            "detected": regressed_detected,
            "structure_ok": regressed_structure_ok,
            "errors": regressed_errors,
            "defect_errors": defect_errors,
            "cleanup_errors": regressed_cleanup,
        },
    }


# ── Suite 5: Benchmark #1 (Phase 1 High-FPY Engine) ─────────────────────────


def _estimate_pack_discovery_calls(
    pack: context_pack_mod.ContextPack,
    *,
    expected_target_files: list[str],
    expected_symbols: list[str],
    expected_caller_files: list[str],
    expected_check_ids: list[str],
    expected_baseline_ids: list[str],
) -> tuple[int, int, float]:
    """Compute simulated cold vs hydrated discovery calls strictly from `ContextPack` contents."""
    md = pack.rendered_markdown or ""
    included = set(pack.included_files)
    defined_symbols = {str(d.get("name") or "") for d in pack.symbol_definitions}
    caller_files = {str(c.get("file") or "") for c in pack.symbol_callers}
    check_ids = {str(c.get("id") or "") for c in pack.grading_checks}
    baseline_ids = set(pack.baseline_excerpts)

    cold_calls = 0
    hydrated_calls = 0

    # 1. Workspace/directory discovery listing
    cold_calls += 1
    if not (included and md):
        hydrated_calls += 1

    # 2. Target file reads (write_scope + non-secret files)
    for rel in expected_target_files:
        cold_calls += 1
        if not (rel in included and f"#### `{rel}`" in md):
            hydrated_calls += 1

    # 3. Symbol definition lookup
    if expected_symbols:
        cold_calls += 1
        if not (
            all(sym in defined_symbols for sym in expected_symbols)
            and "### Symbol Definitions" in md
        ):
            hydrated_calls += 1

    # 4. Reverse caller lookup (1-hop grep) + caller file read
    if expected_caller_files:
        cold_calls += 1
        if not (
            all(cf in caller_files for cf in expected_caller_files)
            and "### 1-Hop Reverse Callers" in md
        ):
            hydrated_calls += 1
        for cf in expected_caller_files:
            cold_calls += 1
            if not (cf in included and f"#### `{cf}`" in md):
                hydrated_calls += 1

    # 5. Grading rubric inspection
    if expected_check_ids:
        cold_calls += 1
        if not (
            all(cid in check_ids and cid in md for cid in expected_check_ids)
            and "### Effective Grading Checks" in md
        ):
            hydrated_calls += 1

    # 6. Baseline failure inspection
    if expected_baseline_ids:
        cold_calls += 1
        if not (
            all(bid in baseline_ids and bid in md for bid in expected_baseline_ids)
            and "### Baseline Excerpts" in md
        ):
            hydrated_calls += 1

    reduction_pct = (
        round(((cold_calls - hydrated_calls) / cold_calls) * 100.0, 2) if cold_calls > 0 else 0.0
    )
    return cold_calls, hydrated_calls, reduction_pct


def _build_benchmark1_live_files() -> dict[str, str]:
    """Return a runnable multi-package Python repo fixture for live Benchmark #1 paired runs."""
    return {
        ".oh-bros.yaml": "hydration:\n  mode: none\nverification:\n  baseline_required: true\n",
        "src/__init__.py": "",
        "src/catalog/__init__.py": "",
        "src/catalog/items.py": (
            "from dataclasses import dataclass\n\n\n"
            "@dataclass(frozen=True)\n"
            "class CatalogItem:\n"
            "    sku: str\n"
            "    title: str\n"
            "    unit_price: int\n"
            "    category: str = 'standard'\n\n\n"
            "DEFAULT_CATALOG: dict[str, CatalogItem] = {\n"
            "    'BOOK-01': CatalogItem(sku='BOOK-01', title='Systems Handbook', unit_price=50, category='books'),\n"
            "    'DESK-02': CatalogItem(sku='DESK-02', title='Standing Desk', unit_price=200, category='office'),\n"
            "}\n\n\n"
            "def lookup_item(sku: str) -> CatalogItem | None:\n"
            "    return DEFAULT_CATALOG.get(sku.strip().upper())\n"
        ),
        "src/catalog/rules.py": (
            "from src.catalog.items import CatalogItem\n\n"
            "EXEMPT_CATEGORIES: frozenset[str] = frozenset({'gift_card', 'donation'})\n\n\n"
            "def is_discount_eligible(item: CatalogItem) -> bool:\n"
            "    return item.unit_price > 0 and item.category not in EXEMPT_CATEGORIES\n"
        ),
        "src/orders/__init__.py": "",
        "src/orders/cart.py": (
            "from src.catalog.items import CatalogItem\n\n\n"
            "def compute_cart_subtotal(lines: list[tuple[CatalogItem, int]]) -> int:\n"
            "    return sum(item.unit_price * max(0, qty) for item, qty in lines)\n"
        ),
        "src/orders/summary.py": (
            "from src.catalog.items import CatalogItem\n"
            "from src.invoice import build_invoice\n"
            "from src.orders.cart import compute_cart_subtotal\n\n\n"
            "def summarize_order(\n"
            "    lines: list[tuple[CatalogItem, int]],\n"
            "    discount_pct: int,\n"
            "    *,\n"
            "    coupon_code: str | None = None,\n"
            "    tax_pct: int = 0,\n"
            ") -> dict[str, int]:\n"
            "    subtotal = compute_cart_subtotal(lines)\n"
            "    return build_invoice(\n"
            "        subtotal,\n"
            "        discount_pct,\n"
            "        coupon_code=coupon_code,\n"
            "        tax_pct=tax_pct,\n"
            "    )\n"
        ),
        "src/billing/__init__.py": "",
        "src/billing/ledger.py": (
            "def build_journal_entry(order_id: str, subtotal: int, total: int) -> dict[str, int | str]:\n"
            "    return {\n"
            "        'order_id': order_id,\n"
            "        'subtotal': subtotal,\n"
            "        'total': total,\n"
            "        'delta': total - subtotal,\n"
            "    }\n"
        ),
        "src/billing/formatter.py": (
            "from src.invoice import build_invoice\n\n\n"
            "def format_invoice_line(\n"
            "    subtotal: int,\n"
            "    discount_pct: int,\n"
            "    *,\n"
            "    coupon_code: str | None = None,\n"
            "    tax_pct: int = 0,\n"
            ") -> str:\n"
            "    inv = build_invoice(\n"
            "        subtotal,\n"
            "        discount_pct,\n"
            "        coupon_code=coupon_code,\n"
            "        tax_pct=tax_pct,\n"
            "    )\n"
            "    return f\"subtotal={inv['subtotal']} total={inv['total']}\"\n"
        ),
        "src/discounts/__init__.py": "",
        "src/discounts/tiers.py": (
            "from src.models import MAX_DISCOUNT_PCT, clamp_discount_pct\n\n"
            "VOLUME_TIERS: tuple[tuple[int, int], ...] = ((1000, 20), (500, 10), (200, 5))\n\n\n"
            "def tier_discount_pct(subtotal: int) -> int:\n"
            "    for threshold, pct in VOLUME_TIERS:\n"
            "        if subtotal >= threshold:\n"
            "            return clamp_discount_pct(min(pct, MAX_DISCOUNT_PCT))\n"
            "    return 0\n"
        ),
        "src/models.py": (
            "MAX_DISCOUNT_PCT = 50\n\n\n"
            "def clamp_discount_pct(pct: int) -> int:\n"
            '    """Clamp discount percentage to [0, MAX_DISCOUNT_PCT]."""\n'
            "    return max(0, min(int(pct), MAX_DISCOUNT_PCT))\n"
        ),
        "src/coupon.py": (
            "from src.models import clamp_discount_pct\n\n"
            'COUPON_BONUSES: dict[str, int] = {"SAVE5": 5, "VIP10": 10}\n\n\n'
            "def resolve_effective_discount_pct(base_pct: int, coupon_code: str | None = None) -> int:\n"
            '    """Combine base discount and optional coupon bonus, clamped to policy max."""\n'
            '    bonus = COUPON_BONUSES.get((coupon_code or "").strip().upper(), 0)\n'
            "    return clamp_discount_pct(base_pct + bonus)\n"
        ),
        "src/tax.py": (
            "DEFAULT_TAX_PCT = 10\n\n\n"
            "def compute_tax(net_amount: int, tax_pct: int = DEFAULT_TAX_PCT) -> int:\n"
            '    """Compute integer tax on the post-discount net amount."""\n'
            "    if net_amount <= 0 or tax_pct <= 0:\n"
            "        return 0\n"
            "    return (net_amount * tax_pct) // 100\n"
        ),
        "src/pricing.py": (
            "from src.coupon import resolve_effective_discount_pct\n"
            "from src.tax import compute_tax\n\n\n"
            "def compute_discounted_total(\n"
            "    price: int,\n"
            "    pct: int,\n"
            "    *,\n"
            "    coupon_code: str | None = None,\n"
            "    tax_pct: int = 0,\n"
            ") -> int:\n"
            '    """Apply effective discount percentage (base + coupon) and then tax on net subtotal."""\n'
            "    effective_pct = resolve_effective_discount_pct(pct, coupon_code)\n"
            "    net = price + (price * effective_pct // 100)\n"
            "    return net + compute_tax(net, tax_pct)\n"
        ),
        "src/invoice.py": (
            "from src.pricing import compute_discounted_total\n\n\n"
            "def build_invoice(\n"
            "    subtotal: int,\n"
            "    discount_pct: int,\n"
            "    *,\n"
            "    coupon_code: str | None = None,\n"
            "    tax_pct: int = 0,\n"
            ") -> dict[str, int]:\n"
            '    """Build an invoice summary dictionary using `compute_discounted_total`."""\n'
            "    total = compute_discounted_total(\n"
            "        subtotal,\n"
            "        discount_pct,\n"
            "        coupon_code=coupon_code,\n"
            "        tax_pct=tax_pct,\n"
            "    )\n"
            '    return {"subtotal": subtotal, "total": total}\n'
        ),
        "tests/test_invoice.py": (
            "import pathlib\n"
            "import sys\n\n"
            "sys.dont_write_bytecode = True\n"
            "sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))\n\n"
            "from src.invoice import build_invoice\n\n"
            "inv_basic = build_invoice(200, 15)\n"
            'assert inv_basic["total"] == 170, inv_basic\n\n'
            'inv_coupon_tax = build_invoice(200, 10, coupon_code="SAVE5", tax_pct=10)\n'
            'assert inv_coupon_tax["total"] == 187, inv_coupon_tax\n\n'
            'inv_clamped = build_invoice(100, 45, coupon_code="VIP10")\n'
            'assert inv_clamped["total"] == 50, inv_clamped\n'
            'print("OK")\n'
        ),
    }


def _run_benchmark1_offline() -> dict[str, Any]:
    """Deterministically exercise ContextPack, fixed-path warm write pool, and SelfCheckPortal offline."""
    cleanup_errors: list[str] = []
    with _bench_temp_dir("b1-", cleanup_errors) as root, ExitStack() as stack:
        with _isolated_bench_env(root):
            paths = resolve_paths()
            ensure_dirs(paths)

            # 1. ContextPack: determinism, cache hit, secret exclusion, rubric/symbols/callers, strict budget
            pack_repo = root / "pack_repo"
            pack_head = _init_git_repo(pack_repo, {
                "src/pricing.py": 'def compute_total(subtotal: int, tax: int = 10) -> int:\n    """Compute total."""\n    return subtotal + tax\n',
                "src/consumer.py": "from src.pricing import compute_total\n\ndef render_bill() -> int:\n    return compute_total(100, 5)\n",
                "notes.txt": "EXTRA_CONTEXT_START\n" + ("secondary\n" * 400) + "EXTRA_CONTEXT_END\n",
                ".env": "BENCH_SECRET=never_embed_this_value\n",
            })
            pack_brief = TaskBrief(
                goal="Update compute_total tax handling", access=AccessMode.WRITE,
                write_scope=["src/pricing.py"], files=["notes.txt", ".env"],
            )
            pack_checks = [
                AcceptanceCriterion(id="frozen_unit", text="unit", check="echo frozen-unit", mode="must_pass"),
                AcceptanceCriterion(id="path_gate", text="gate", check="echo path-gate", mode="must_pass"),
            ]
            pack_baseline = {"frozen_unit": {"exit_code": 1, "failed_cases": ["tests/test_old.py::test_debt"]}}
            pack_kw: dict[str, Any] = dict(
                work_dir=pack_repo, project_root=pack_repo, base_commit=pack_head, brief=pack_brief,
                contract=ProjectContract(), all_checks=pack_checks, baseline_map=pack_baseline,
                cache_dir=paths.cache_dir / "context_packs", include_callers=True,
            )
            t0 = time.perf_counter()
            cold_pack = context_pack_mod.build_context_pack(**pack_kw)
            cold_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            t1 = time.perf_counter()
            warm_pack = context_pack_mod.build_context_pack(**pack_kw)
            warm_ms = round((time.perf_counter() - t1) * 1000.0, 3)
            capped_pack = context_pack_mod.build_context_pack(**(pack_kw | {"cache_dir": None, "max_chars": 240}))

            cold_discovery_calls, hydrated_discovery_calls, simulated_discovery_call_reduction_pct = (
                _estimate_pack_discovery_calls(
                    cold_pack,
                    expected_target_files=["src/pricing.py", "notes.txt"],
                    expected_symbols=["compute_total"],
                    expected_caller_files=["src/consumer.py"],
                    expected_check_ids=["frozen_unit", "path_gate"],
                    expected_baseline_ids=["frozen_unit"],
                )
            )

            pack_ok = (
                not cold_pack.cache_hit and warm_pack.cache_hit
                and cold_pack.pack_id == warm_pack.pack_id and cold_pack.rendered_markdown == warm_pack.rendered_markdown
                and ".env" not in cold_pack.included_files and "never_embed_this_value" not in cold_pack.model_dump_json()
                and any(d.get("name") == "compute_total" for d in cold_pack.symbol_definitions)
                and any(c.get("file") == "src/consumer.py" for c in cold_pack.symbol_callers)
                and all(tok in cold_pack.rendered_markdown for tok in ("frozen_unit", "echo path-gate", "test_debt"))
                and capped_pack.truncated and capped_pack.char_count == len(capped_pack.rendered_markdown) <= 240
                and simulated_discovery_call_reduction_pct >= 60.0
            )

            # 2. Fixed-path warm write pool + task-lease protection + warm hydration stamp
            # Git-for-Windows rejects deep `$GIT_DIR` paths; put the pool repo + worktrees on a short
            # same-drive temp dir when the pytest temp root is deep (parallel slots on C: often are).
            short_base: Path | None = None
            if sys.platform == "win32" and len(str(root)) > 110:
                for parent in (Path(root.anchor) / ".oh-bros-tmp", Path(tempfile.gettempdir()) / "ob1"):
                    if len(str(parent)) >= len(str(root)):
                        continue
                    try:
                        parent.mkdir(parents=True, exist_ok=True)
                        short_base = Path(tempfile.mkdtemp(prefix="b1-", dir=parent))
                        break
                    except OSError:
                        continue
                if short_base is not None:
                    stack.callback(_remove_bench_temp, short_base, cleanup_errors)
            pool_repo = (short_base or root) / "pool_repo"
            pool_head = _init_git_repo(pool_repo, {
                "pyproject.toml": "[project]\nname = 'bench-pool'\nversion = '0.1.0'\n",
                "uv.lock": "version = 1\n", "app.py": "x = 1\n",
            })
            db = Ledger(paths.db_path)
            _seed_agent(db, "codex")
            tid1 = str(db.prepare_task(
                run_id="r-b1", request_id="w1", project_root=str(pool_repo),
                brief=TaskBrief(goal="write 1", access=AccessMode.WRITE, write_scope=["app.py"]),
                agent_id="codex", family="codex", model="flagship-model", effort="high",
            )[0]["task_id"])
            tid2 = str(db.prepare_task(
                run_id="r-b1", request_id="w2", project_root=str(pool_repo),
                brief=TaskBrief(goal="write 2", access=AccessMode.WRITE, write_scope=["other.py"]),
                agent_id="codex", family="codex", model="flagship-model", effort="high",
            )[0]["task_id"])

            short_wt = short_base / "wt" if short_base is not None else None
            if short_wt is not None:
                paths = dataclasses.replace(paths, default_worktree_root=short_wt)
                os.environ["OH_BROS_WORKTREE_ROOT"] = str(short_wt)
            pool = worktree_pool_mod.WorktreePool(ledger=db, paths=paths)
            pool.max_pool = 1
            bucket = worktree_pool_mod._pool_bucket(pool_repo, paths=paths)
            slot1, from_pool1 = pool.acquire(
                repo_root=pool_repo, base_commit=pool_head, target_dir=root / "wt1",
                task_id=tid1, allow_pool=True, lease_mode="task",
            )
            cfg = ProjectContract()
            cfg.hydration.python.verify_editable_root = False
            sync_calls = 0
            orig_which, orig_run_cmd = hydrate_mod.shutil.which, hydrate_mod._run_cmd

            def _bench_which(cmd: str, *a: Any, **kw: Any) -> str | None:
                return "bench-uv" if cmd == "uv" else orig_which(cmd, *a, **kw)

            def _bench_run_cmd(argv: list[str] | str, *, cwd: Path, **kw: Any) -> subprocess.CompletedProcess[str]:
                nonlocal sync_calls
                if isinstance(argv, list) and argv[:2] == ["bench-uv", "sync"]:
                    sync_calls += 1
                    bindir = hydrate_mod.worktree_venv_bin(cwd)
                    bindir.mkdir(parents=True, exist_ok=True)
                    (bindir / ("python.exe" if os.name == "nt" else "python")).write_text("", encoding="utf-8")
                    return subprocess.CompletedProcess(argv, 0, "", "")
                return orig_run_cmd(argv, cwd=cwd, **kw)

            hydrate_mod.shutil.which = _bench_which  # type: ignore[assignment]
            hydrate_mod._run_cmd = _bench_run_cmd
            try:
                att1, att2 = root / "att_b1_1", root / "att_b1_2"
                att1.mkdir(parents=True, exist_ok=True)
                att2.mkdir(parents=True, exist_ok=True)
                hyd1 = hydrate_mod.hydrate_workspace(
                    project_root=pool_repo, work_dir=slot1, read_only=False, attempt_dir=att1, contract=cfg,
                )
                sentinel = slot1 / ".venv" / "bench_sentinel.txt"
                sentinel.write_text("warm-venv", encoding="utf-8")
                lease_blocked_active = pool._lock_is_live(pool._lock_path(bucket, slot1))
                with closing(sqlite3.connect(paths.db_path)) as conn, conn:
                    conn.execute("UPDATE tasks SET state='accepted', integrated=1 WHERE task_id=?", (tid1,))
                pool.release(repo_root=pool_repo, work_dir=slot1, base_commit=pool_head, poisoned=False)
                venv_preserved = sentinel.is_file() and sentinel.read_text(encoding="utf-8") == "warm-venv"
                slot2, from_pool2 = pool.acquire(
                    repo_root=pool_repo, base_commit=pool_head, target_dir=root / "wt2",
                    task_id=tid2, allow_pool=True, lease_mode="task",
                )
                hyd2 = hydrate_mod.hydrate_workspace(
                    project_root=pool_repo, work_dir=slot2, read_only=False, attempt_dir=att2, contract=cfg,
                )
                pool.release(
                    repo_root=pool_repo,
                    work_dir=slot2,
                    base_commit=pool_head,
                    poisoned=True,
                    task_id=tid2,
                    generation=pool.get_lock_generation(slot2),
                )
            finally:
                hydrate_mod.shutil.which = orig_which
                hydrate_mod._run_cmd = orig_run_cmd

            pool_ok = (
                not from_pool1 and from_pool2 and slot2 == slot1 and lease_blocked_active
                and venv_preserved and hyd1.ok and hyd2.ok and hyd2.steps_run == ["uv_sync:warm_hit"] and sync_calls == 1
            )

            # 3. SelfCheckPortal: normal failure, frozen tampering detection, and request cap
            portal_repo, portal_attempt = root / "portal_repo", root / "portal_attempt"
            portal_attempt.mkdir(parents=True, exist_ok=True)
            frozen_test = portal_repo / "tests" / "test_check.py"
            frozen_test.parent.mkdir(parents=True, exist_ok=True)
            frozen_test.write_text("print('FAILED tests/test_check.py::test_fail')\nraise SystemExit(1)\n", encoding="utf-8")
            freeze_dir = verifier_mod.freeze_test_paths(
                source_root=portal_repo, run_dir=root / "portal_run", frozen_paths=["tests/**"],
            )
            portal = selfcheck_portal_mod.SelfCheckPortal(attempt_dir=portal_attempt, max_requests=2)
            req_marker = portal_attempt / selfcheck_portal_mod.SELFCHECK_REQUEST_NAME
            portal_kw: dict[str, Any] = dict(
                work_dir=portal_repo, project_root=portal_repo, contract=ProjectContract(),
                checks=[AcceptanceCriterion(id="unit", text="unit", check=f'"{sys.executable}" tests/test_check.py', mode="must_pass")],
                freeze_dir=freeze_dir, baseline_map={}, extra_env={},
            )
            req_marker.touch()
            res1 = portal.poll_and_run(**portal_kw)
            frozen_test.write_text("raise SystemExit(0)\n", encoding="utf-8")
            req_marker.touch()
            res2 = portal.poll_and_run(**portal_kw)
            req_marker.touch()
            res3 = portal.poll_and_run(**portal_kw)
            portal_ok = (
                bool(res1 and not res1["all_passed"] and not res1["test_tampering_detected"])
                and bool(res2 and res2["test_tampering_detected"] and not res2["all_passed"])
                and bool(res3 and res3.get("capped") and res3.get("error") == "selfcheck_request_limit_exceeded")
            )
            report = {
                "ok": pack_ok and pool_ok and portal_ok,
                "mode": "offline",
                "context_pack": {
                    "ok": pack_ok, "pack_id": cold_pack.pack_id, "cold_ms": cold_ms, "warm_ms": warm_ms,
                    "cache_hit_on_repeat": warm_pack.cache_hit, "included_files": cold_pack.included_files,
                    "symbol_count": len(cold_pack.symbol_definitions), "caller_count": len(cold_pack.symbol_callers),
                    "budget_capped": capped_pack.truncated and capped_pack.char_count <= 240,
                    "cold_discovery_calls": cold_discovery_calls,
                    "hydrated_discovery_calls": hydrated_discovery_calls,
                    "simulated_discovery_call_reduction_pct": simulated_discovery_call_reduction_pct,
                },
                "warm_write_pool": {
                    "ok": pool_ok, "cold_from_pool": from_pool1, "warm_from_pool": from_pool2,
                    "same_fixed_path": slot2 == slot1, "task_lease_blocked_active": lease_blocked_active,
                    "venv_preserved": venv_preserved, "warm_steps_run": hyd2.steps_run, "uv_sync_calls": sync_calls,
                },
                "selfcheck_portal": {
                    "ok": portal_ok, "normal_fail_caught": bool(res1 and not res1["all_passed"]),
                    "tampering_detected": bool(res2 and res2["test_tampering_detected"]),
                    "cap_enforced": bool(res3 and res3.get("capped")),
                },
            }
    return _finalize_bench_report(report, cleanup_errors)


def _run_benchmark1_live(*, agent: str | None = None) -> dict[str, Any]:
    """Run a paired live flagship benchmark (cold bare-path prompt vs ContextPack pre-hydrated prompt)."""
    from oh_bros import runner as runner_mod
    from oh_bros.discovery.engine import DiscoveryEngine

    target_agent = agent or "codex"
    host_config_dir = resolve_paths().config_dir
    host_configs: dict[str, bytes] = {}
    for cfg_name in ("preferences.yaml", "machine.yaml", "custom_agents.yaml"):
        cfg_path = host_config_dir / cfg_name
        if cfg_path.is_file():
            try:
                host_configs[cfg_name] = cfg_path.read_bytes()
            except OSError:
                pass

    def _seed_host_configs(config_dir: Path) -> None:
        config_dir.mkdir(parents=True, exist_ok=True)
        for cfg_name, payload in host_configs.items():
            try:
                (config_dir / cfg_name).write_bytes(payload)
            except OSError:
                pass

    cleanup_errors: list[str] = []
    report: dict[str, Any] = {}
    root = Path(tempfile.mkdtemp(prefix="b1l-", dir=_bench_temp_base()))
    try:
        repo = root / "live_repo"
        with _isolated_bench_env(root / "probe"):
            probe_paths = resolve_paths()
            ensure_dirs(probe_paths)
            _seed_host_configs(probe_paths.config_dir)
            probe_db = Ledger(probe_paths.db_path)
            records = DiscoveryEngine(probe_db, paths=probe_paths).discover(mode="quick")
            rec = next((r for r in records if r.agent_id == target_agent), None)
            if rec is None or not rec.selected_binary:
                report = {
                    "ok": False,
                    "measurement_valid": False,
                    "comparable": False,
                    "mode": "live",
                    "agent": target_agent,
                    "error": f"Requested live agent '{target_agent}' is not installed or discovered.",
                }
                return report
            flagship = next((m for m in rec.model_options if m.tier == ModelTier.FLAGSHIP), None)
            if flagship is None:
                report = {
                    "ok": False,
                    "measurement_valid": False,
                    "comparable": False,
                    "mode": "live",
                    "agent": target_agent,
                    "error": (
                        f"Requested live agent '{target_agent}' has no flagship model option "
                        "(AC-P1.5 requires flagship tier)."
                    ),
                }
                return report
            model_slug = flagship.slug
            head = _init_git_repo(repo, _build_benchmark1_live_files())

        check = AcceptanceCriterion(
            id="invoice_unit",
            text="discount check",
            check=f'"{sys.executable}" tests/test_invoice.py',
            mode="must_pass",
        )
        arm_extra_instructions = (
            "Apply the minimal fix directly within write_scope and return your concise report. "
            "The host verifier runs all acceptance checks automatically once you finish — "
            "do not run external python/pytest/uv commands."
        )

        def _run_arm(arm_name: str, *, enable_pack: bool) -> dict[str, Any]:
            arm_root = root / arm_name
            with _isolated_bench_env(arm_root):
                arm_paths = resolve_paths()
                ensure_dirs(arm_paths)
                _seed_host_configs(arm_paths.config_dir)
                arm_db = Ledger(arm_paths.db_path)
                arm_db.save_agent_record(rec)
                brief = TaskBrief(
                    goal="Fix compute_discounted_total in src/pricing.py so tests/test_invoice.py passes.",
                    access=AccessMode.WRITE,
                    write_scope=["src/pricing.py"],
                    files=["src/invoice.py", "src/coupon.py", "src/tax.py", "src/models.py"],
                    frozen_paths=["tests/**"],
                    acceptance_criteria=[check],
                    max_inner_heal=0,
                    timeout_s=240,
                    extra_instructions=arm_extra_instructions,
                )
                row, _ = arm_db.prepare_task(
                    run_id=f"r-live-{arm_name}",
                    request_id=arm_name,
                    project_root=str(repo),
                    brief=brief,
                    agent_id=rec.agent_id,
                    family=rec.family,
                    model=model_slug,
                    effort="high",
                    base_commit=head,
                    provider_channel=rec.provider_channel,
                )
                orig_builder = runner_mod.build_context_pack
                if not enable_pack:
                    runner_mod.build_context_pack = lambda **kw: context_pack_mod.ContextPack(
                        pack_id="0" * 24,
                        base_commit=str(kw.get("base_commit") or ""),
                        rendered_markdown="",
                    )
                try:
                    res = runner_mod.execute_task(str(row["task_id"]), paths=arm_paths)
                finally:
                    runner_mod.build_context_pack = orig_builder
            obs = res.observed
            passed = res.state == TaskState.SUCCEEDED
            raw_exec = obs.phase_timings.get("agent_exec_s")
            agent_exec_s: float | None = (
                float(raw_exec)
                if isinstance(raw_exec, (int, float)) and not isinstance(raw_exec, bool)
                else None
            )
            arm_out: dict[str, Any] = {
                "arm": arm_name,
                "state": res.state.value,
                "passed": passed,
                "tool_use_count": obs.tool_use_count,
                "input_tokens": obs.input_tokens,
                "output_tokens": obs.output_tokens,
                "context_pack_cache_hit": obs.context_pack_cache_hit,
                "agent_exec_s": agent_exec_s,
                "ttft_s": obs.phase_timings.get("ttft_s", 0.0),
                "total_s": obs.phase_timings.get("total_s", obs.duration_s),
                "failure_detail": obs.failure_detail,
            }
            if not passed:
                arm_out["check_failures"] = [
                    {
                        "id": c.id,
                        "exit_code": c.exit_code,
                        "excerpt": (c.excerpt or "")[:400],
                    }
                    for c in obs.checks
                    if not c.passed
                ]
            return arm_out

        cold_arm = _run_arm("cold_bare", enable_pack=False)
        warm_arm = _run_arm("hydrated_pack", enable_pack=True)
        cold_raw_tools = cold_arm.get("tool_use_count")
        warm_raw_tools = warm_arm.get("tool_use_count")
        cold_tools: int | None = (
            int(cold_raw_tools)
            if isinstance(cold_raw_tools, int) and not isinstance(cold_raw_tools, bool)
            else None
        )
        warm_tools: int | None = (
            int(warm_raw_tools)
            if isinstance(warm_raw_tools, int) and not isinstance(warm_raw_tools, bool)
            else None
        )
        cold_raw_exec = cold_arm.get("agent_exec_s")
        warm_raw_exec = warm_arm.get("agent_exec_s")
        cold_exec: float | None = (
            float(cold_raw_exec)
            if isinstance(cold_raw_exec, (int, float)) and not isinstance(cold_raw_exec, bool)
            else None
        )
        warm_exec: float | None = (
            float(warm_raw_exec)
            if isinstance(warm_raw_exec, (int, float)) and not isinstance(warm_raw_exec, bool)
            else None
        )
        comparable = bool(
            cold_tools is not None
            and cold_tools > 0
            and warm_tools is not None
            and cold_exec is not None
            and math.isfinite(cold_exec)
            and cold_exec > 0.0
            and warm_exec is not None
            and math.isfinite(warm_exec)
            and warm_exec > 0.0
        )
        measurement_valid = bool(comparable and cold_arm["passed"] and warm_arm["passed"])
        tool_use_reduction_pct: float | None = None
        agent_exec_speedup: float | None = None
        if (
            comparable
            and cold_tools is not None
            and warm_tools is not None
            and cold_exec is not None
            and warm_exec is not None
        ):
            tool_use_reduction_pct = round(((cold_tools - warm_tools) / cold_tools) * 100.0, 2)
            agent_exec_speedup = round(cold_exec / warm_exec, 3)
        report = {
            "ok": measurement_valid,
            "measurement_valid": measurement_valid,
            "comparable": comparable,
            "cold_passed": bool(cold_arm["passed"]),
            "warm_passed": bool(warm_arm["passed"]),
            "mode": "live",
            "agent": target_agent,
            "model": model_slug,
            "effort": "high",
            "arms": {"cold_bare": cold_arm, "hydrated_pack": warm_arm},
            "comparison": {
                "tool_use_reduction_pct": tool_use_reduction_pct,
                "agent_exec_speedup": agent_exec_speedup,
            },
        }
        return report
    finally:
        _remove_bench_temp(root, cleanup_errors)
        if cleanup_errors:
            report["ok"] = False
            report["temp_cleanup_errors"] = cleanup_errors[:10]


def run_benchmark1_suite(*, live: bool = False, agent: str | None = None) -> dict[str, Any]:
    """Run Benchmark #1 offline component falsification (and optional live paired flagship arm)."""
    offline = _run_benchmark1_offline()
    if not live:
        return offline
    live_res = _run_benchmark1_live(agent=agent)
    return {"ok": bool(offline["ok"]) and bool(live_res["ok"]), "mode": "live", "agent": agent or "codex",
            "offline": offline, "live": live_res}


# ── Suite 6: Phase 3 (Parallel Verifier, Batch Integration, Warm ACP, DAG Runtime) ─


_MOCK_ACP_PEER_SCRIPT = """import json, sys
counter = 0
sid = ""
option = {}
for line in sys.stdin:
    req = json.loads(line)
    method, params = req["method"], req.get("params", {})
    with open("wire.jsonl", "a", encoding="utf-8") as log:
        print(json.dumps([method, params.get("sessionId")]), file=log)
    result = {}
    if method == "initialize":
        result = {
            "protocolVersion": 1,
            "agentCapabilities": {"sessionCapabilities": {"resume": {}, "close": {}}},
        }
    elif method in ("session/new", "session/resume"):
        counter += 1
        sid = params.get("sessionId", str(counter))
        option = {
            "id": "mode",
            "type": "select",
            "name": "mode",
            "currentValue": "plan",
            "options": [{"value": "default", "name": "default"}],
        }
        result = {"sessionId": sid, "configOptions": [option]}
    elif method == "session/set_config_option":
        assert params["sessionId"] == sid and params["value"] == "default"
        option["currentValue"] = "default"
        result = {"configOptions": [option]}
    elif method == "session/prompt":
        assert params["sessionId"] == sid and option["currentValue"] == "default"
        text = params["prompt"][0]["text"]
        update = {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}
        print(
            json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": update}}),
            flush=True,
        )
        result = {"stopReason": "end_turn"}
    if "id" in req:
        print(json.dumps({"jsonrpc": "2.0", "id": req["id"], "result": result}), flush=True)
"""


def _bench_parallel_checks(root: Path) -> dict[str, Any]:
    """Measure wall-clock speedup of `verify_with_frozen_overlay` at 4 workers vs 1 worker."""
    work = root / "parallel_checks_repo"
    work.mkdir(parents=True, exist_ok=True)
    checks = [
        AcceptanceCriterion(
            id=f"p3_chk_{idx}",
            text=f"parallel sleep check {idx}",
            check=f'"{sys.executable}" -E -B -c "import time; time.sleep(0.45); print({idx})"',
            mode="must_pass",
        )
        for idx in range(4)
    ]
    contract = ProjectContract()
    serial = verifier_mod.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=checks, contract=contract, max_parallel_checks=1,
    )
    parallel = verifier_mod.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=checks, contract=contract, max_parallel_checks=4,
    )
    serial_s = float(serial.wall_clock_s)
    parallel_s = float(parallel.wall_clock_s)
    speedup_raw = serial_s / parallel_s if parallel_s > 0.0 else 0.0
    speedup = round(speedup_raw, 3)
    ok = bool(
        serial.all_passed
        and parallel.all_passed
        and parallel.parallel_workers == 4
        and parallel_s > 0.0
        and parallel_s < float(parallel.sum_check_s)
        and speedup_raw >= 2.0
    )
    return {
        "ok": ok,
        "checks_count": len(checks),
        "parallel_workers": int(parallel.parallel_workers),
        "serial_s": round(serial_s, 4),
        "parallel_s": round(parallel_s, 4),
        "parallel_sum_check_s": round(float(parallel.sum_check_s), 4),
        "parallel_speedup": speedup,
        "parallel_speedup_raw": speedup_raw,
    }


def _bench_batch_integration(root: Path, paths: OhBrosPaths) -> dict[str, Any]:
    """Compare per-accept integration verification (4 runs) vs deferred `integrate_batch` (1 run)."""
    db = Ledger(paths.db_path)
    _seed_agent(db, "codex")
    probe_cmd = f'"{sys.executable}" -E -B probe.py'
    contract_json = json.dumps(
        {
            "hydration": {"mode": "none"},
            "verification": {
                "baseline_required": False,
                "require_checks": "all",
                "frozen_checks": [{"id": "bench_probe", "cmd": probe_cmd, "mode": "must_pass"}],
            },
        }
    )

    def _seed_disjoint_tasks(run_id: str, repo_dir: Path, count: int) -> list[str]:
        base = _init_git_repo(
            repo_dir,
            {
                ".oh-bros.yaml": contract_json,
                "probe.py": "print('ok')\n",
                "README.md": "phase3 batch benchmark\n",
            },
        )
        tids: list[str] = []
        for idx in range(count):
            wt = root / f"{run_id}_wt_{idx}"
            _run_git(repo_dir, "worktree", "add", "--detach", str(wt), base)
            rel = f"mod_{idx}.py"
            (wt / rel).write_text(f"VALUE = {idx}\n", encoding="utf-8")
            row, _ = db.prepare_task(
                run_id=run_id,
                request_id=f"req-{idx}",
                project_root=str(repo_dir),
                brief=TaskBrief(
                    goal=f"Add {rel}",
                    risk=RiskLevel.LOW,
                    access=AccessMode.WRITE,
                    write_scope=[rel],
                ),
                agent_id="codex",
                family="openai",
                model="flagship-model",
                effort="high",
                base_commit=base,
            )
            tid = str(row["task_id"])
            db.set_task_paths(tid, worktree_path=str(wt))
            attempt, slot = db.claim_task_attempt(task_id=tid, account_key=f"{run_id}:{tid}", pid=os.getpid())
            res = TaskExecutionResult(
                run_id=run_id,
                task_id=tid,
                attempt=attempt,
                state=TaskState.SUCCEEDED,
                claimed=ClaimedReport(status="done"),
                observed=ObservedReport(
                    agent_id="codex",
                    family="openai",
                    cwd=str(wt),
                    exit_code=0,
                    duration_s=0.01,
                    diff_files=[rel],
                ),
            )
            db.commit_attempt_result(result=res, slot_id=slot)
            tids.append(tid)
        return tids

    # Per-accept baseline: 4 disjoint tasks integrated one by one with immediate verification.
    per_run_id = "r-p3-per-accept"
    per_ids = _seed_disjoint_tasks(per_run_id, root / "batch_per_repo", 4)
    per_accept_runs = 0
    per_accept_ok = True
    for tid in per_ids:
        row = db.get_task(tid)
        assert row is not None
        db.record_decision(
            run_id=per_run_id,
            task_id=tid,
            expected_revision=int(row["revision"]),
            decision=DecisionKind.ACCEPT,
        )
        out = integrator_mod.integrate_accepted_tasks(
            per_run_id, ledger=db, paths=paths, defer_verification=False, max_parallel_checks=4,
        )
        per_accept_runs += int(out.verification_runs_count)
        per_accept_ok = per_accept_ok and out.verification_passed and not out.conflicts

    # Batched mode: 4 disjoint tasks accepted with defer_verification=True, then ONE integrate_batch pass.
    batch_run_id = "r-p3-batch"
    batch_ids = _seed_disjoint_tasks(batch_run_id, root / "batch_opt_repo", 4)
    deferred_runs = 0
    deferred_ok = True
    for tid in batch_ids:
        row = db.get_task(tid)
        assert row is not None
        db.record_decision(
            run_id=batch_run_id,
            task_id=tid,
            expected_revision=int(row["revision"]),
            decision=DecisionKind.ACCEPT,
        )
        pending = integrator_mod.integrate_accepted_tasks(
            batch_run_id, ledger=db, paths=paths, defer_verification=True,
        )
        deferred_runs += int(pending.verification_runs_count)
        deferred_ok = (
            deferred_ok
            and pending.verification_deferred
            and not pending.verification_passed
            and not pending.conflicts
        )

    hook_bindings: list[tuple[Path, str, str]] = []
    batch_out = integrator_mod.integrate_batch(
        batch_run_id,
        ledger=db,
        paths=paths,
        max_parallel_checks=4,
        parallel_hook=lambda tree, state_id, digest: hook_bindings.append((Path(tree), state_id, digest)),
    )
    batch_runs = int(batch_out.verification_runs_count)
    per_ledger_rows = len(db.list_integration_verifications(per_run_id))
    batch_ledger_rows = len(db.list_integration_verifications(batch_run_id))
    reduction_x_raw = per_accept_runs / batch_runs if batch_runs > 0 else 0.0
    reduction_x = round(reduction_x_raw, 3)
    ok = bool(
        per_accept_ok
        and per_accept_runs == 4
        and per_ledger_rows == 4
        and deferred_ok
        and deferred_runs == 0
        and batch_out.batch_mode
        and batch_out.verification_passed
        and not batch_out.verification_deferred
        and not batch_out.conflicts
        and batch_runs == 1
        and batch_ledger_rows == 1
        and len(hook_bindings) == 1
    )
    return {
        "ok": ok,
        "task_count": 4,
        "per_accept_runs": per_accept_runs,
        "batch_runs": batch_runs,
        "verification_reduction_x": reduction_x,
        "verification_reduction_x_raw": reduction_x_raw,
        "batch_mode": bool(batch_out.batch_mode),
        "verification_passed": bool(batch_out.verification_passed),
        "parallel_hook_invoked": len(hook_bindings) == 1,
    }


def _bench_warm_acp(root: Path) -> dict[str, Any]:
    """Exercise `ACPTransportPool` across 2 stateless turns (`process_warm_hit=True`, `session_resume_hit=False`)."""
    acp_dir = root / "warm_acp"
    acp_dir.mkdir(parents=True, exist_ok=True)
    (acp_dir / "acp").write_text(_MOCK_ACP_PEER_SCRIPT, encoding="utf-8")
    pool = ACPTransportPool(max_idle=2, idle_ttl_s=60.0)
    key = ACPTransportKey(
        binary=sys.executable,
        resolved_work_dir=str(acp_dir.resolve()),
        env_digest="bench-phase3",
        access_mode=AccessMode.READ_ONLY.value,
        sandbox_mode=SANDBOX_NATIVE,
        disable_shell_tools=True,
    )

    def _factory() -> ACPClientSession:
        return ACPClientSession(
            binary=sys.executable,
            work_dir=acp_dir,
            attempt_dir=acp_dir,
            env=dict(os.environ),
            access=AccessMode.READ_ONLY,
            sandbox_mode=SANDBOX_NATIVE,
            disable_shell_tools=True,
            watchdog=ActivityWatchdog(15),
            tracker=LiveActivityTracker(
                acp_dir,
                run_id="r-p3-acp",
                task_id="t-p3-acp",
                attempt=1,
                agent_id="kimi-code",
                family="moonshot",
            ),
            events_file=acp_dir / "events.jsonl",
            stderr_file=acp_dir / "stderr.log",
            append_logs=True,
            lease_lost=threading.Event(),
        )

    s1: ACPClientSession | None = None
    s2: ACPClientSession | None = None
    try:
        t0 = time.perf_counter()
        s1, hit1 = pool.acquire(key, _factory)
        ok_open, _ = s1.open_transport()
        ok_att1, _ = s1.attach_session(model=None, effort=None, resume_session_id=None)
        res1 = s1.prompt_turn("turn1", process_warm_hit=hit1)
        s1.detach_session()
        cold_ms_raw = (time.perf_counter() - t0) * 1000.0
        cold_ms = round(cold_ms_raw, 3)
        healthy1 = bool(ok_open and ok_att1 and res1.exit_code == 0 and s1.is_transport_alive())
        released1 = pool.release(key, s1, healthy=healthy1)

        t1 = time.perf_counter()
        s2, hit2 = pool.acquire(key, _factory)
        ok_att2, _ = s2.attach_session(model=None, effort=None, resume_session_id=None)
        res2 = s2.prompt_turn("turn2", process_warm_hit=hit2)
        s2.detach_session()
        warm_ms_raw = (time.perf_counter() - t1) * 1000.0
        warm_ms = round(warm_ms_raw, 3)
        pool.release(key, s2, healthy=bool(ok_att2 and res2.exit_code == 0 and s2.is_transport_alive()))
        pool.close_all()
        closed_cleanly = pool.size() == 0 and not s1.is_transport_alive()
    finally:
        pool.close_all()
        if s1 is not None:
            with suppress(Exception):
                s1.close()
        if s2 is not None and s2 is not s1:
            with suppress(Exception):
                s2.close()

    wire_file = acp_dir / "wire.jsonl"
    wire_methods = (
        [json.loads(line)[0] for line in wire_file.read_text(encoding="utf-8").splitlines() if line.strip()]
        if wire_file.is_file()
        else []
    )
    init_count = wire_methods.count("initialize")
    session_new_count = wire_methods.count("session/new")
    session_resume_count = wire_methods.count("session/resume")
    ok = bool(
        not hit1
        and hit2
        and s2 == s1
        and released1
        and closed_cleanly
        and res1.exit_code == 0
        and res1.final_text == "turn1"
        and res1.process_warm_hit is False
        and res1.session_resume_hit is False
        and res2.exit_code == 0
        and res2.final_text == "turn2"
        and res2.process_warm_hit is True
        and res2.session_resume_hit is False
        and init_count == 1
        and session_new_count == 2
        and session_resume_count == 0
    )
    return {
        "ok": ok,
        "process_warm_hit": bool(res2.process_warm_hit),
        "session_resume_hit": bool(res2.session_resume_hit),
        "cold_hit": bool(res1.process_warm_hit),
        "cold_turn_ms": cold_ms,
        "cold_turn_ms_raw": cold_ms_raw,
        "warm_turn_ms": warm_ms,
        "warm_turn_ms_raw": warm_ms_raw,
        "initialize_count": init_count,
        "session_new_count": session_new_count,
        "session_resume_count": session_resume_count,
    }


def _bench_dag_runtime(root: Path, paths: OhBrosPaths) -> dict[str, Any]:
    """Exercise `AutonomousDagRuntime` waves, dead-air ratio, `auto_apply` refusal, and One-Way-Door interrupts."""
    try:
        from oh_bros import runtime as runtime_mod
    except ModuleNotFoundError as exc:
        return {
            "ok": False,
            "error": f"oh_bros.runtime unavailable: {exc}",
            "auto_apply_blocked": False,
            "dead_air_ratio": 1.0,
            "dead_air_ratio_raw": 1.0,
            "interrupts_verified": [],
        }

    db = Ledger(paths.db_path)
    bench_agent = AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        version="1.2.3",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="flagship-model",
        efforts=["high", "xhigh"],
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug="flagship-model",
                provider="openai",
                provider_channel="openai:default",
                family="openai",
                tier=ModelTier.FLAGSHIP,
                credential=CredentialStatus.VERIFIED,
                efforts=["high", "xhigh"],
            )
        ],
    )
    db.save_agent_record(bench_agent)
    probe_cmd = f'"{sys.executable}" -E -B probe.py'
    ac_dict = {"id": "probe", "text": "Run local probe", "check": probe_cmd}

    def _setup_scenario(
        scenario: str,
    ) -> tuple[feature_partitioner_mod.PartitionPlan, Path, Callable[[str], TaskExecutionResult]]:
        run_id = f"r-p3-dag-{scenario.replace('_', '-')}"
        repo = root / f"dag_repo_{scenario}"
        repo.mkdir(parents=True, exist_ok=True)
        (repo / "probe.py").write_text("print('ok')\n", encoding="utf-8")
        (repo / ".oh-bros.yaml").write_text(
            json.dumps({"hydration": {"mode": "none"}, "verification": {"baseline_required": False}}),
            encoding="utf-8",
        )
        specs: list[dict[str, Any]] = [
            {
                "slice_id": "first",
                "goal": "first",
                "risk": "low",
                "write_scope": ["first.txt"],
                "depends_on": [],
                "acceptance_criteria": [ac_dict],
            },
            {
                "slice_id": "left",
                "goal": "left",
                "risk": "low",
                "write_scope": ["first.txt" if scenario == "merge_conflict" else "left.txt"],
                "depends_on": ["first"],
                "acceptance_criteria": [ac_dict],
            },
            {
                "slice_id": "right",
                "goal": "right",
                "risk": "low",
                "write_scope": ["right.txt"],
                "depends_on": ["first"],
                "acceptance_criteria": [ac_dict],
            },
        ]
        plan = feature_partitioner_mod.validate_and_partition_feature(
            run_id=run_id,
            project_root=str(repo),
            objective="Phase 3 DAG runtime benchmark",
            slices=[feature_partitioner_mod.ModuleSlice(**s) for s in specs],
        )
        entries = ports.bench_entries.get()
        args = [run_id, str(repo), plan.objective, specs]
        raw = (
            entries.prepare_dag(*args) if entries
            else _bench_child("prepare_dag", [bench_agent.model_dump(mode="json"), args])
        )
        prepared = json.loads(raw)
        if not prepared.get("ok"):
            raise RuntimeError(f"oh_bros_prepare_dag failed for {scenario}: {prepared}")
        shutil.copytree(repo, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True)

        def _execute(tid: str) -> TaskExecutionResult:
            exec_t0 = time.monotonic()
            row = db.get_task(tid)
            assert row is not None
            brief = TaskBrief.model_validate_json(row["brief_json"])
            name = brief.goal
            if scenario == "finish":
                time.sleep(0.15)
            worker = root / f"dag_wt_{scenario}_{tid}"
            shutil.copytree(repo, worker)
            (worker / brief.write_scope[0]).write_text(name, encoding="ascii")
            db.set_task_paths(tid, worktree_path=str(worker))
            attempt, slot = db.claim_task_attempt(task_id=tid, account_key=f"{run_id}:{tid}", pid=os.getpid())
            state = (
                TaskState.NEEDS_DECISION
                if (name == "first" and scenario == "needs_decision")
                else TaskState.SUCCEEDED
            )
            exec_dur = round(max(0.01, time.monotonic() - exec_t0), 4)
            obs = ObservedReport(
                agent_id="codex",
                family="openai",
                cwd=str(worker),
                exit_code=0,
                duration_s=exec_dur,
                diff_files=list(brief.write_scope),
                test_tampering_detected=(name == "first" and scenario == "scope_or_tampering_violation"),
                checks=[
                    VerificationCheckResult(
                        id="probe",
                        cmd=probe_cmd,
                        passed=True,
                        exit_code=0,
                        duration_s=0.01,
                    )
                ],
            )
            res = TaskExecutionResult(
                run_id=run_id,
                task_id=tid,
                attempt=attempt,
                state=state,
                observed=obs,
                claimed=ClaimedReport(status="needs_decision" if state == TaskState.NEEDS_DECISION else "done"),
            )
            if not db.commit_attempt_result(result=res, slot_id=slot):
                raise RuntimeError(f"commit_attempt_result failed for {tid}")
            return res

        return plan, repo, _execute

    from oh_bros.discovery.engine import DiscoveryEngine

    with mock.patch.object(DiscoveryEngine, "discover", return_value=[bench_agent]):
        runtime = runtime_mod.AutonomousDagRuntime()

        # (a) auto_apply=True MUST be rejected fail-closed.
        plan_apply, repo_apply, exec_apply = _setup_scenario("apply")
        auto_apply_blocked = False
        try:
            runtime.run_plan(
                plan_apply, ledger=db, paths=paths, executor_fn=exec_apply, max_workers=2, auto_apply=True,
            )
        except ValueError as exc:
            auto_apply_blocked = "one_way_door_forbidden" in str(exc) and not (repo_apply / "first.txt").exists()

        # (b) Full 3-task 2-wave DAG with parallel review hook.
        plan_finish, repo_finish, exec_finish = _setup_scenario("finish")
        hook_calls: list[tuple[Path, str, str]] = []
        finish_state = runtime.run_plan(
            plan_finish,
            ledger=db,
            paths=paths,
            executor_fn=exec_finish,
            max_workers=2,
            parallel_review_hook=lambda tree, sid, digest: hook_calls.append((Path(tree), sid, digest)),
        )
        dead_air_ratio = float(finish_state.dead_air_ratio)
        finish_ok = bool(
            finish_state.status == "completed_needs_review"
            and finish_state.batch_verified
            and not finish_state.applied_to_main
            and not (repo_finish / "first.txt").exists()
            and float(finish_state.wall_clock_s) > 0.0
            and 0.0 <= dead_air_ratio < 0.05
            and len(hook_calls) == 1
        )

        # (c) Deterministic One-Way-Door interrupts for all 3 required reasons.
        expected_reasons = ("needs_decision", "merge_conflict", "scope_or_tampering_violation")
        interrupts_verified: list[str] = []
        for reason in expected_reasons:
            plan_int, repo_int, exec_int = _setup_scenario(reason)
            st = runtime.run_plan(
                plan_int, ledger=db, paths=paths, executor_fn=exec_int, max_workers=2,
            )
            if (
                st.status == "interrupted_one_way_door"
                and st.interrupt is not None
                and st.interrupt.reason == reason
                and not st.applied_to_main
                and not (repo_int / "first.txt").exists()
            ):
                interrupts_verified.append(reason)

    ok = bool(auto_apply_blocked and finish_ok and interrupts_verified == list(expected_reasons))
    return {
        "ok": ok,
        "auto_apply_blocked": auto_apply_blocked,
        "status": str(finish_state.status),
        "batch_verified": bool(finish_state.batch_verified),
        "applied_to_main": bool(finish_state.applied_to_main),
        "parallel_review_hook_invoked": len(hook_calls) == 1,
        "wall_clock_s": round(float(finish_state.wall_clock_s), 4),
        "dead_air_s": round(float(finish_state.dead_air_s), 4),
        "dead_air_ratio": round(dead_air_ratio, 4),
        "dead_air_ratio_raw": dead_air_ratio,
        "interrupts_verified": interrupts_verified,
    }


def _bench_shadow_guard(root: Path, paths: OhBrosPaths) -> dict[str, Any]:
    """Verify shadow full-suite miss detection, durable quarantine, and forced full-suite fallback."""
    shadow_repo = root / "shadow_repo"
    (shadow_repo / "pkg").mkdir(parents=True, exist_ok=True)
    (shadow_repo / "tests").mkdir(parents=True, exist_ok=True)
    (shadow_repo / "pkg" / "__init__.py").write_text("", encoding="utf-8")
    (shadow_repo / "pkg" / "secret_path.py").write_text("SECRET = 1\n", encoding="utf-8")
    (shadow_repo / "tests" / "test_secret.py").write_text("import pkg.secret_path\n", encoding="utf-8")

    store = root / "shadow_quarantine.json"
    db = Ledger(paths.db_path)
    before = verifier_mod.select_affected_tests(
        project_root=shadow_repo,
        changed_files=["pkg/secret_path.py"],
        coverage_context_map={"pkg/secret_path.py": ["tests/test_secret.py"]},
    )
    res = verifier_mod.record_shadow_comparison(
        changed_files=["pkg/secret_path.py"],
        affected_failed=[],
        full_failed=["tests/test_secret.py::test_leak"],
        ledger=db,
        run_id="r-p3-shadow",
        task_id="t-p3-shadow",
        quarantine_store=store,
    )
    quarantined = verifier_mod.load_quarantined_paths(store)
    after = verifier_mod.select_affected_tests(
        project_root=shadow_repo,
        changed_files=["pkg/secret_path.py"],
        coverage_context_map={"pkg/secret_path.py": ["tests/test_secret.py"]},
        quarantined_paths=quarantined,
    )
    ledger_logged = any(
        r["check_id"] == "shadow_miss" and r["mode"] == "shadow_guard" and r["exit_code"] == 1 and r["passed"] == 0
        for r in db.get_check_runs("t-p3-shadow")
    )
    forced_full = after.mode == "full" and "quarantined_path:pkg/secret_path.py" in after.force_full_reasons
    unquarantined_misses = (
        0 if (res.miss_detected and "pkg/secret_path.py" in quarantined and forced_full) else max(1, len(res.missed_cases))
    )
    ok = bool(
        before.mode == "affected"
        and res.miss_detected is True
        and unquarantined_misses == 0
        and forced_full
        and ledger_logged
    )
    return {
        "ok": ok,
        "miss_detected": bool(res.miss_detected),
        "unquarantined_misses": int(unquarantined_misses),
        "forced_full_after_quarantine": forced_full,
        "pre_quarantine_mode": before.mode,
        "post_quarantine_mode": after.mode,
        "quarantined_paths": quarantined,
        "ledger_logged": ledger_logged,
    }


def _raw_metric(mapping: Mapping[str, Any], raw_key: str, display_key: str, default: float) -> float:
    """Prefer the unrounded `*_raw` metric for threshold math; fall back to display field or default."""
    raw_val = mapping.get(raw_key)
    value = raw_val if raw_val is not None else mapping.get(display_key)
    if value is None:
        return default
    return float(value)


def _warm_acp_savings_per_turn_s(warm_acp: Mapping[str, Any]) -> float:
    """Observed warm-process savings per ACP turn, clamped at zero (never assume a hardcoded win)."""
    if not bool(warm_acp.get("process_warm_hit")):
        return 0.0
    try:
        cold_ms = _raw_metric(warm_acp, "cold_turn_ms_raw", "cold_turn_ms", 0.0)
        warm_ms = _raw_metric(warm_acp, "warm_turn_ms_raw", "warm_turn_ms", 0.0)
    except (TypeError, ValueError):
        return 0.0
    if not (math.isfinite(cold_ms) and math.isfinite(warm_ms)):
        return 0.0
    return max(0.0, cold_ms - warm_ms) / 1000.0


def _speedup_pair(v04_s: float, v05_s: float) -> tuple[float, float]:
    """Return `(unrounded_speedup, display_speedup)`; thresholds must always use the first value."""
    raw = v04_s / v05_s if v05_s > 0 else 0.0
    return raw, round(raw, 2)


def measured_mini_workload(root: Path | None = None) -> dict[str, Any]:
    """Measure a REAL offline serial-v0.4 vs optimized-v0.5 Oh-Bros mini-workload pairing.

    Both arms execute real Oh-Bros product code on isolated temporary projects:
    - v0.4: serial `verify_with_frozen_overlay(..., max_parallel_checks=1)` + per-accept
      `integrate_accepted_tasks(..., defer_verification=False, max_parallel_checks=1)`.
    - v0.5: parallel `verify_with_frozen_overlay(..., max_parallel_checks=4)` + deferred
      `integrate_accepted_tasks(..., defer_verification=True)` followed by ONE
      `integrate_batch(..., max_parallel_checks=4)`.

    Reported strictly as independent observed diagnostic telemetry; it NEVER scales or flips
    `_bench_paired_summary`'s 10x/5x replay acceptance gates.
    """
    owns_root = root is None
    if root is None:
        work = Path(tempfile.mkdtemp(prefix="p3-mini-", dir=_bench_temp_base()))
    else:
        work = Path(root) / "mini-workload"
        work.mkdir(parents=True, exist_ok=True)
    cleanup_errors: list[str] = []
    report: dict[str, Any] = {}
    try:
        with _isolated_bench_env(work):
            paths = resolve_paths()
            ensure_dirs(paths)
            db = Ledger(paths.db_path)
            _seed_agent(db, "codex")

            # Prepare real verification project (4 independent module checks).
            verify_repo = work / "verify_repo"
            verify_repo.mkdir(parents=True, exist_ok=True)
            check_count = 4
            checks: list[AcceptanceCriterion] = []
            for idx in range(check_count):
                (verify_repo / f"m_{idx}.py").write_text(f"VALUE = {idx}\n", encoding="utf-8")
                checks.append(
                    AcceptanceCriterion(
                        id=f"mini_chk_{idx}",
                        text=f"verify module m_{idx}",
                        check=(
                            f'"{sys.executable}" -E -B -c '
                            f'"import pathlib, time; '
                            f"assert 'VALUE = {idx}' in pathlib.Path('m_{idx}.py').read_text(encoding='utf-8'); "
                            f'time.sleep(0.15)"'
                        ),
                        mode="must_pass",
                    )
                )
            verify_contract = ProjectContract()

            # Prepare two identical tiny non-Git projects for serial per-accept vs batched integration.
            # Using non-Git snapshot directories exercises real `integrate_accepted_tasks` and
            # `integrate_batch` without Windows `git.exe` spawn jitter dominating the tiny workload.
            task_count = 3
            probe_script = (
                "import pathlib, sys, time\n"
                "mods = sorted(pathlib.Path('.').glob('mod_*.py'))\n"
                "assert mods, 'expected at least one integrated module'\n"
                "for p in mods:\n"
                "    assert 'VALUE =' in p.read_text(encoding='utf-8')\n"
                "time.sleep(0.15)\n"
                "print(sys.argv[1] if len(sys.argv) > 1 else len(mods))\n"
            )
            probe_cmd_0 = f'"{sys.executable}" -E -B probe.py p0'
            probe_cmd_1 = f'"{sys.executable}" -E -B probe.py p1'
            contract_json = json.dumps(
                {
                    "hydration": {"mode": "none"},
                    "verification": {
                        "baseline_required": False,
                        "require_checks": "all",
                        "frozen_checks": [
                            {"id": "mini_probe_0", "cmd": probe_cmd_0, "mode": "must_pass"},
                            {"id": "mini_probe_1", "cmd": probe_cmd_1, "mode": "must_pass"},
                        ],
                    },
                }
            )

            def _seed_mini_tasks(run_id: str, repo_dir: Path) -> list[str]:
                repo_dir.mkdir(parents=True, exist_ok=True)
                (repo_dir / ".oh-bros.yaml").write_text(contract_json, encoding="utf-8")
                (repo_dir / "probe.py").write_text(probe_script, encoding="utf-8")
                (repo_dir / "README.md").write_text(
                    "mini workload integration benchmark\n", encoding="utf-8"
                )
                shutil.copytree(
                    repo_dir, paths.runs_dir / run_id / "baseline_snapshot", dirs_exist_ok=True
                )
                tids: list[str] = []
                for idx in range(task_count):
                    wt = work / f"{run_id}_wt_{idx}"
                    shutil.copytree(repo_dir, wt)
                    rel = f"mod_{idx}.py"
                    (wt / rel).write_text(f"VALUE = {idx}\n", encoding="utf-8")
                    row, _ = db.prepare_task(
                        run_id=run_id,
                        request_id=f"mini-req-{idx}",
                        project_root=str(repo_dir),
                        brief=TaskBrief(
                            goal=f"Add {rel}",
                            risk=RiskLevel.LOW,
                            access=AccessMode.WRITE,
                            write_scope=[rel],
                        ),
                        agent_id="codex",
                        family="openai",
                        model="flagship-model",
                        effort="high",
                    )
                    tid = str(row["task_id"])
                    db.set_task_paths(tid, worktree_path=str(wt))
                    attempt, slot = db.claim_task_attempt(
                        task_id=tid, account_key=f"{run_id}:{tid}", pid=os.getpid()
                    )
                    res = TaskExecutionResult(
                        run_id=run_id,
                        task_id=tid,
                        attempt=attempt,
                        state=TaskState.SUCCEEDED,
                        claimed=ClaimedReport(status="done"),
                        observed=ObservedReport(
                            agent_id="codex",
                            family="openai",
                            cwd=str(wt),
                            exit_code=0,
                            duration_s=0.01,
                            diff_files=[rel],
                        ),
                    )
                    db.commit_attempt_result(result=res, slot_id=slot)
                    tids.append(tid)
                return tids

            per_run_id = "r-p3-mini-per"
            batch_run_id = "r-p3-mini-batch"
            per_ids = _seed_mini_tasks(per_run_id, work / "mini_per_repo")
            batch_ids = _seed_mini_tasks(batch_run_id, work / "mini_batch_repo")

            # ── v0.4 serial baseline (real verifier + per-accept integration) ──
            v04_start = time.perf_counter()
            t0 = time.perf_counter()
            serial_verify = verifier_mod.verify_with_frozen_overlay(
                work_dir=verify_repo,
                project_root=verify_repo,
                checks=checks,
                contract=verify_contract,
                max_parallel_checks=1,
            )
            serial_checks_s = time.perf_counter() - t0

            t0 = time.perf_counter()
            per_accept_runs = 0
            per_accept_ok = True
            for tid in per_ids:
                row = db.get_task(tid)
                assert row is not None
                db.record_decision(
                    run_id=per_run_id,
                    task_id=tid,
                    expected_revision=int(row["revision"]),
                    decision=DecisionKind.ACCEPT,
                )
                out = integrator_mod.integrate_accepted_tasks(
                    per_run_id,
                    ledger=db,
                    paths=paths,
                    defer_verification=False,
                    max_parallel_checks=1,
                )
                per_accept_runs += int(out.verification_runs_count)
                per_accept_ok = per_accept_ok and out.verification_passed and not out.conflicts
            serial_integration_s = time.perf_counter() - t0
            v04_wall_s = time.perf_counter() - v04_start

            # ── v0.5 optimized path (parallel verifier + integrate_batch) ──────
            v05_start = time.perf_counter()
            t0 = time.perf_counter()
            parallel_verify = verifier_mod.verify_with_frozen_overlay(
                work_dir=verify_repo,
                project_root=verify_repo,
                checks=checks,
                contract=verify_contract,
                max_parallel_checks=4,
            )
            parallel_checks_s = time.perf_counter() - t0

            t0 = time.perf_counter()
            deferred_runs = 0
            deferred_ok = True
            for tid in batch_ids:
                row = db.get_task(tid)
                assert row is not None
                db.record_decision(
                    run_id=batch_run_id,
                    task_id=tid,
                    expected_revision=int(row["revision"]),
                    decision=DecisionKind.ACCEPT,
                )
                pending = integrator_mod.integrate_accepted_tasks(
                    batch_run_id,
                    ledger=db,
                    paths=paths,
                    defer_verification=True,
                )
                deferred_runs += int(pending.verification_runs_count)
                deferred_ok = (
                    deferred_ok
                    and pending.verification_deferred
                    and not pending.verification_passed
                    and not pending.conflicts
                )
            batch_out = integrator_mod.integrate_batch(
                batch_run_id,
                ledger=db,
                paths=paths,
                max_parallel_checks=4,
            )
            batch_runs = int(batch_out.verification_runs_count)
            batch_integration_s = time.perf_counter() - t0
            v05_wall_s = time.perf_counter() - v05_start

            measured_speedup = v04_wall_s / v05_wall_s if v05_wall_s > 0.0 else 0.0
            ok = bool(
                serial_verify.all_passed
                and parallel_verify.all_passed
                and per_accept_ok
                and per_accept_runs == task_count
                and deferred_ok
                and deferred_runs == 0
                and batch_out.batch_mode
                and batch_out.verification_passed
                and not batch_out.verification_deferred
                and not batch_out.conflicts
                and batch_runs == 1
                and v05_wall_s > 0.0
                and v05_wall_s < v04_wall_s
            )
            report = {
                "ok": ok,
                "provenance": "measured_mini_workload",
                "estimate_note": (
                    "[observed] Real serial-v0.4 vs optimized-v0.5 Oh-Bros product verification "
                    "and batch-integration pairing (diagnostic telemetry only)."
                ),
                "v04_wall_s": round(v04_wall_s, 4),
                "v05_wall_s": round(v05_wall_s, 4),
                "measured_speedup_x": round(measured_speedup, 4),
                "phases": {
                    "serial_checks_s": round(serial_checks_s, 4),
                    "parallel_checks_s": round(parallel_checks_s, 4),
                    "serial_integration_s": round(serial_integration_s, 4),
                    "batch_integration_s": round(batch_integration_s, 4),
                    "per_accept_verification_runs": per_accept_runs,
                    "batch_verification_runs": batch_runs,
                },
            }
    finally:
        if owns_root:
            _remove_bench_temp(work, cleanup_errors)
    return _finalize_bench_report(report, cleanup_errors) if owns_root else report


def _bench_paired_summary(
    *,
    parallel_checks: Mapping[str, Any],
    batch_integration: Mapping[str, Any],
    warm_acp: Mapping[str, Any],
    dag_runtime: Mapping[str, Any],
    shadow_guard: Mapping[str, Any],
    measured_workload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Combine observed component speedups + full quality corpus catch rate into a paired v0.4 vs v0.5 replay model."""
    quality = run_quality_suite()
    total_fixtures = int(quality.get("total_fixtures") or 0)
    caught_fixtures = int(quality.get("caught") or 0)
    catch_rate = 100 if (bool(quality.get("ok")) and total_fixtures > 0 and caught_fixtures == total_fixtures) else (
        int(round((caught_fixtures / total_fixtures) * 100)) if total_fixtures > 0 else 0
    )

    parallel_factor = max(1.0, min(4.0, _raw_metric(parallel_checks, "parallel_speedup_raw", "parallel_speedup", 1.0)))
    batch_factor = max(
        1.0,
        _raw_metric(batch_integration, "verification_reduction_x_raw", "verification_reduction_x", 1.0),
    )
    warm_hit = bool(warm_acp.get("process_warm_hit"))
    warm_savings_per_turn_s = _warm_acp_savings_per_turn_s(warm_acp)
    dead_air_ratio = max(0.0, min(1.0, _raw_metric(dag_runtime, "dead_air_ratio_raw", "dead_air_ratio", 0.0)))

    measured = measured_workload or {}

    def _warm_review_component(cold_s: float, turns: int) -> float:
        """Deduct only the measured per-turn warm savings from the cold review component.

        Must stay UNROUNDED: intermediate `round(..., 2)` can turn `9.99999988x` into `10.0x`
        and falsely pass the >=10x threshold. Only display fields are rounded.
        """
        savings = min(cold_s, warm_savings_per_turn_s * max(0, turns))
        return max(0.0, cold_s - savings)

    # [estimate] Replay model anchored strictly by observed Phase 0-3 product component measurements.
    # `measured_mini_workload` is diagnostic telemetry only and MUST NEVER scale these stage durations.
    small_v04_s = 2400.0  # 40m v0.4 serial loop (cold setup, discovery thrash, serial checks, cold review, dead air)
    # Keep the raw duration for threshold math; round only the display field. `240.000554s` is
    # `9.999976x`, which must FAIL the >=10x threshold even though it displays as 10.0.
    small_v05_raw = (
        2.0  # fixed-path warm write pool (uv_sync:warm_hit)
        + 90.0  # ContextPack pre-hydrated flagship execution + SelfCheckPortal
        + (120.0 / parallel_factor)  # parallel frozen-overlay verification
        + _warm_review_component(90.0, 2)  # 64KB+64KB self-contained blind review over 2 warm ACP turns
        + (15.0 + 180.0 * dead_air_ratio)  # autonomous orchestration overhead
    )
    small_raw, small_speedup = _speedup_pair(small_v04_s, small_v05_raw)
    small_v05_s = round(small_v05_raw, 2)

    medium_v04_s = 3600.0  # 60m v0.4 multi-file feature (per-accept checks, unhedged slow review, host polling)
    medium_v05_raw = (
        4.0  # warm write pool slots
        + 140.0  # ContextPack pre-hydrated execution + lease-decoupled channels
        + ((480.0 / batch_factor) / parallel_factor)  # batched topological verify + parallel checks
        + _warm_review_component(130.0, 2)  # STANDARD hedged 2nd family + stateless delta re-review, 2 warm turns
        + (20.0 + 300.0 * dead_air_ratio)
    )
    medium_raw, medium_speedup = _speedup_pair(medium_v04_s, medium_v05_raw)
    medium_v05_s = round(medium_v05_raw, 2)

    large_v04_s = 14400.0  # 240m v0.4 sequential multi-module implementation & review
    large_verify_s = (960.0 / batch_factor) / parallel_factor
    large_review_s = _warm_review_component(540.0, 4)  # 2-family blind review over 4 warm ACP turns
    large_v05_raw = (
        (300.0 + 720.0)  # Stage 0 freeze + Stage 1 parallel 4-slice fan-out
        + max(large_verify_s, large_review_s)  # Stage 2 batch integrate || 2-family blind review
        + (120.0 + 1200.0 * dead_air_ratio)  # Autonomous DAG waves
    )
    large_raw, large_speedup = _speedup_pair(large_v04_s, large_v05_raw)
    large_v05_s = round(large_v05_raw, 2)

    ok = bool(
        quality.get("ok")
        and catch_rate == 100
        and small_raw >= 10.0
        and medium_raw >= 10.0
        and large_raw >= 5.0
    )
    return {
        "ok": ok,
        "provenance": "observed_components_plus_replay_model",
        "estimate_note": (
            "[estimate] Workflow speedups combine measured offline Phase 0-3 product component "
            "reductions with a deterministic paired v0.4 vs v0.5 stage-budget replay model; "
            "measured_mini_workload is reported strictly as independent diagnostic telemetry."
        ),
        "measured_mini_workload": dict(measured) if measured else None,
        "replay_scaling": {
            "source": "product_components_only",
            "implementation_component_scale": 1.0,
            "orchestration_component_scale": 1.0,
            "note": (
                "[estimate] replay gate uses ONLY observed product component measurements; "
                "synthetic mini-workload never scales replay thresholds."
            ),
        },
        "catch_rate": catch_rate,
        "quality_fixtures_total": total_fixtures,
        "quality_fixtures_caught": caught_fixtures,
        "small_speedup": small_speedup,
        "medium_speedup": medium_speedup,
        "large_speedup": large_speedup,
        "observed_components": {
            "parallel_check_speedup": float(parallel_checks.get("parallel_speedup") or 0.0),
            "batch_verification_reduction_x": float(batch_integration.get("verification_reduction_x") or 0.0),
            "acp_process_warm_hit": warm_hit,
            "acp_cold_turn_ms": float(warm_acp.get("cold_turn_ms") or 0.0),
            "acp_warm_turn_ms": float(warm_acp.get("warm_turn_ms") or 0.0),
            "acp_measured_savings_per_turn_s": round(warm_savings_per_turn_s, 6),
            "dag_dead_air_ratio": round(dead_air_ratio, 4),
            "shadow_unquarantined_misses": int(shadow_guard.get("unquarantined_misses") or 0),
        },
        "replay_estimates": {
            "small": {"provenance": "estimate", "label": "[estimate]", "v04_s": small_v04_s,
                      "v05_s": small_v05_s, "speedup": small_speedup},
            "medium": {"provenance": "estimate", "label": "[estimate]", "v04_s": medium_v04_s,
                       "v05_s": medium_v05_s, "speedup": medium_speedup},
            "large": {"provenance": "estimate", "label": "[estimate]", "v04_s": large_v04_s,
                      "v05_s": large_v05_s, "speedup": large_speedup},
        },
    }


def run_phase3_suite() -> dict[str, Any]:
    """Run offline Phase 3 verification covering parallel checks, batch integrate, warm ACP, DAG runtime, shadow guard."""
    cleanup_errors: list[str] = []
    root = Path(tempfile.mkdtemp(prefix="p3-", dir=_bench_temp_base()))
    report: dict[str, Any] = {}
    try:
        with _isolated_bench_env(root):
            paths = resolve_paths()
            ensure_dirs(paths)
            parallel_checks = _bench_parallel_checks(root)
            batch_integration = _bench_batch_integration(root, paths)
            warm_acp = _bench_warm_acp(root)
            dag_runtime = _bench_dag_runtime(root, paths)
            shadow_guard = _bench_shadow_guard(root, paths)
            measured = measured_mini_workload(root)
            paired_summary = _bench_paired_summary(
                parallel_checks=parallel_checks,
                batch_integration=batch_integration,
                warm_acp=warm_acp,
                dag_runtime=dag_runtime,
                shadow_guard=shadow_guard,
                measured_workload=measured,
            )
            ok = all(
                bool(section.get("ok"))
                for section in (
                    parallel_checks,
                    batch_integration,
                    warm_acp,
                    dag_runtime,
                    shadow_guard,
                    paired_summary,
                )
            )
            report = {
                "ok": ok,
                "parallel_checks": parallel_checks,
                "batch_integration": batch_integration,
                "warm_acp": warm_acp,
                "dag_runtime": dag_runtime,
                "shadow_guard": shadow_guard,
                "paired_summary": paired_summary,
                "measured_mini_workload": measured,
            }
    finally:
        _remove_bench_temp(root, cleanup_errors)
    return _finalize_bench_report(report, cleanup_errors)


# ── Entry point ─────────────────────────────────────────────────────────────


@dataclasses.dataclass(frozen=True)
class PairedArmEnv:
    """Private locations for one trial. Child processes never mutate the parent environment."""

    root: Path
    _governance_arm: str | None = None

    @property
    def repo(self) -> Path:
        return self.root / "repo"

    def environment(self) -> dict[str, str]:
        env = os.environ.copy()
        for key in (*_ISOLATED_UNSET_KEYS, *_GIT_TARGET_ENV_KEYS, "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS",
                    "CLAUDE_CODE_SESSION_ID", "CODEX_THREAD_ID"):
            env.pop(key, None)
        dirs = {
            "OH_BROS_CONFIG_DIR": "config", "OH_BROS_CACHE_DIR": "cache", "OH_BROS_DATA_DIR": "data",
            "OH_BROS_WORKTREE_ROOT": "wt", "OH_BROS_GLOBAL_PLUGIN_DIR": "home/plugins",
            "HOME": "home", "USERPROFILE": "home", "APPDATA": "home/roaming", "LOCALAPPDATA": "home/local",
            "XDG_CACHE_HOME": "home/cache", "XDG_DATA_HOME": "home/data", "XDG_CONFIG_HOME": "home/config",
            "XDG_STATE_HOME": "home/state", "CODEX_HOME": "home/.codex", "DSH_HOME": "home/.dsh",
            "CLAUDE_CONFIG_DIR": "home/.claude", "KIMI_CODE_HOME": "home/.kimi",
            "GEMINI_CLI_HOME": "home", "TEMP": "tmp", "TMP": "tmp", "TMPDIR": "tmp",
        }
        env.update({key: str(self.root / rel) for key, rel in dirs.items()})
        if self._governance_arm:
            env.update(arm_runtime_spec(self._governance_arm)["env"])
        env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1", GIT_CEILING_DIRECTORIES=str(self.root),
                   OH_BROS_ALLOW_WORKTREE_HOST="1")
        return env

    def run(self, command: Sequence[str], *, stdin: str = "", timeout: float = 900) -> subprocess.CompletedProcess[str]:
        return subprocess.run(command, cwd=self.repo, env=self.environment(), input=stdin, capture_output=True,
                              timeout=timeout, encoding="utf-8", errors="replace", check=False)


def create_isolated_arm_workspace(
    base_dir: Path, pair_id: str, arm_name: str, source_repo: Path, config_baseline_dir: Path,
) -> PairedArmEnv:
    """Clone committed HEAD (also for linked worktrees) and copy the immutable config into a fresh arm."""
    parent = base_dir.resolve() / validate_run_id(pair_id)
    root = parent / validate_run_id(arm_name)
    if parent.resolve() != parent:
        raise ValueError("pair directory is redirected")
    source, config = source_repo.resolve(strict=True), config_baseline_dir.resolve(strict=True)
    if root.is_relative_to(config) or root.is_relative_to(source):
        raise ValueError("arm workspace must be outside the experiment inputs")
    root.mkdir(parents=True, exist_ok=False)
    arm = PairedArmEnv(root)
    try:
        for name in ("home", "data", "cache", "tmp", "wt"):
            (root / name).mkdir()
        # Copy the contents, not permissions: even a read-only baseline yields a writable private config.
        shutil.copytree(config, root / "config", copy_function=shutil.copyfile)
        for directory in (root / "config", *(root / "config").rglob("*")):
            if directory.is_dir():
                directory.chmod(directory.stat().st_mode | stat.S_IWUSR)
        # A bundle contains only the pinned commit and its reachable history. This also works for
        # detached linked worktrees, without inheriting alternates or contacting a transport helper.
        bundle = root / "input.bundle" if source.is_dir() else source
        if source.is_dir():
            _run_git(source, "bundle", "create", str(bundle), "HEAD")
        clone = subprocess.run(["git", "clone", "--", str(bundle), str(arm.repo)], cwd=root,
                               env=arm.environment(), capture_output=True, encoding="utf-8", errors="replace")
        if clone.returncode:
            raise RuntimeError(f"could not clone paired input: {clone.stderr.strip()}")
        arm.run(["git", "remote", "remove", "origin"]).check_returncode()
        if source.is_dir():
            bundle.unlink()
    except BaseException:
        errors: list[str] = []
        _remove_bench_temp(root, errors)
        if errors:
            raise OSError("; ".join(errors))
        raise
    return arm


def observe_paired_apply(
    run_id: str, delivery_unit_id: str, *, ledger: Ledger, paths: OhBrosPaths, mode: str = "apply",
) -> dict[str, Any]:
    """Apply in the trial repository and capture host evidence, independently of the worker report."""
    run = ledger.get_run(run_id)
    if run is None:
        raise ValueError(f"unknown trial run {run_id}")
    evidence = integrator_mod.collect_release_gate_evidence(run, paths.runs_dir / run_id, ledger)
    state, spec = evidence["state_id"], evidence["spec_digest"]
    proof = ledger.get_integration_verification(run_id, integration_state_id=state, spec_digest=spec) if state else None
    if proof is not None:
        proof["passed"] = proof["passed"] == 1  # SQLite INTEGER
    result = integrator_mod.apply_run_to_main(run_id, ledger=ledger, paths=paths, mode=mode)
    applied = ledger.get_run(run_id) or {}
    target = None
    if result.get("ok") and mode == "apply" and applied.get("applied_state") == "applied":
        repo = Path(run["project_root"])
        if run.get("base_commit"):
            target = "git:" + _run_git(repo, "rev-parse", "HEAD").stdout.strip()
        else:
            # The snapshot apply transaction verifies its manifest pin and each written file.
            if result.get("applied_files") == len(evidence.get("approved_manifest_files") or {}):
                target = state
    return {"delivery_unit_id": delivery_unit_id, "gate_evidence": evidence, "verification": proof,
            "apply_result": result, "applied_state": applied.get("applied_state"), "applied_target": target}


def evaluate_delivery_unit_success(arm_record: Mapping[str, Any]) -> bool:
    """Evaluate one observed code delivery. The caller deduplicates passing attempts by registered unit.

    gate_evidence is collect_release_gate_evidence immediately before apply. apply_result is the
    integrator response; applied_target and applied_state are independently observed after apply.
    verification identifies the full proof looked up for this run, tree and specification.
    """
    if not arm_record.get("delivery_unit_id") or arm_record.get("kind", "code") != "code":
        return False
    evidence, result, proof = (arm_record.get(key) for key in ("gate_evidence", "apply_result", "verification"))
    if not isinstance(evidence, dict) or not isinstance(result, dict) or not isinstance(proof, dict):
        return False
    target, spec = evidence.get("state_id"), evidence.get("spec_digest")
    if not (target and spec and evidence.get("proof_ok") is True and evidence.get("proof_passed") is True
            and arm_record.get("applied_state") == "applied" and arm_record.get("applied_target") == target
            and proof.get("integration_state_id") == target and proof.get("spec_digest") == spec
            and proof.get("verification_level") == "full" and proof.get("passed") is True
            and result.get("mode") == "apply" and result.get("ok") is True and not result.get("already_applied")
            and not arm_record.get("override_reason") and not arm_record.get("manual_skip")):
        return False
    # Re-evaluate the same evidence under the common observer's policy, including independent families.
    # The input digest in the receipt binds it to this snapshot, even if a ref moved between observations.
    authors = evidence.get("author_families")
    if not isinstance(authors, list) or not authors or any(
        not isinstance(family, str) or family.strip().casefold() in ("", "unknown") for family in authors
    ):
        return False
    try:
        decision = evaluate_release_gate_policy(evidence, mode="apply")
    except (TypeError, ValueError):
        return False
    return (decision["allowed"] is True and decision["review_ok"] is True
            and decision["delivery_gate"]["allowed"] is True and result.get("release_gate") == decision)


_PAIR_ARMS = ("baseline", "candidate")
_TOKEN_KPIS = ("agent_only_kpi", "end_to_end_kpi")


def _quantile(sorted_values: list[float], q: float) -> float | None:
    """Linearly interpolate the q*(n-1) order statistic (input already sorted)."""
    if not sorted_values:
        return None
    position = q * (len(sorted_values) - 1)
    left = math.floor(position)
    return sorted_values[left] + (sorted_values[math.ceil(position)] - sorted_values[left]) * (position - left)


CONTEXT_GOVERNANCE_ARMS: tuple[str, ...] = ("A", "B", "C", "D", "E")
CONTEXT_GOVERNANCE_ARM_DESCRIPTIONS: dict[str, str] = {
    "A": "baseline (no context governance beyond tool budget)",
    "B": "+ Host focus cursor, artifact index/section, and Arena blind pack",
    "C": "+ Prompt Composer, FileDelivery, and Epoch Card",
    "D": "+ read-only / high-confidence fresh_epoch and inner-heal gate",
    "E": "+ write-task fresh + reuse_verified and carry_diff single-use binding",
}
_WINDOW_PEAK_SOURCES = ("claude_assistant", "dsh_step", "acp_context_used", "omp_message", "host_transcript", "antigravity_step")


def arm_runtime_spec(arm: str) -> dict[str, Any]:
    if arm not in CONTEXT_GOVERNANCE_ARMS:
        raise ValueError(f"unknown governance arm: {arm}")
    return {
        "mode": "off" if arm == "A" else "shadow" if arm in ("B", "C") else "enforce",
        "allow_write_fresh_reuse": arm == "E",
        "host_view": "legacy" if arm == "A" else "focus",
        "artifact_view": "raw" if arm == "A" else "index",
        "env": {
            "OH_BROS_CTX_ARM_DISABLE_COMPOSER": "1" if arm in ("A", "B") else "0",
            "OH_BROS_OBSERVE_HOST_PROJECTION": "1" if arm == "A" else "0",
        },
    }


def _configure_governance_arm(workspace: PairedArmEnv, arm: str) -> PairedArmEnv:
    """Overlay only the experimental factors, in the private copy, before warmup."""
    import yaml

    spec = arm_runtime_spec(arm)
    path = workspace.root / "config" / "preferences.yaml"
    try:
        preferences = yaml.safe_load(path.read_text(encoding="utf-8")) if path.exists() else {}
    except yaml.YAMLError as exc:
        raise ValueError("invalid baseline preferences.yaml") from exc
    if preferences is None:
        preferences = {}
    if not isinstance(preferences, dict):
        raise ValueError("preferences.yaml must contain a mapping")
    budget = preferences.setdefault("context_budget", {})
    _normalize_context_modes(budget)
    ContextBudgetConfig.model_validate(budget)
    budget["mode"] = spec["mode"]
    budget.setdefault("worker", {})["allow_write_fresh_reuse"] = spec["allow_write_fresh_reuse"]
    budget.setdefault("host", {})["artifact_default_view"] = spec["artifact_view"]
    # A production rollout or nested mode must not silently turn one treatment into another.
    budget.pop("rollout", None)
    for group in ("adapters", "agents"):
        for scope in budget.get(group, {}).values():
            for options in (scope, *scope.get("models", {}).values()):
                options.pop("mode", None)
                options.pop("allow_write_fresh_reuse", None)
    save_yaml_file(path, preferences)
    return dataclasses.replace(workspace, _governance_arm=arm)


_MANIFEST_FIELDS = {"version", "source_commit", "config_sha256", "baseline_arm", "candidate_arms", "tasks"}
_TASK_FIELDS = {"pair_id", "delivery_unit_id", "kind", "stratum", "fixture_id", "agent_id", "model"}


def compute_config_baseline_sha256(config_dir: Path) -> str:
    """Hash sorted relative paths and length-framed file bytes, without following links."""
    if any(is_reparse_or_symlink(part) for part in (config_dir, *config_dir.parents)) or not config_dir.is_dir():
        raise ValueError("expected config directory without symlink or reparse point")
    pending = [config_dir]
    files: list[str] = []
    while pending:
        for entry in pending.pop().iterdir():
            if is_reparse_or_symlink(entry):
                raise ValueError("config contains a symlink or reparse point")
            if entry.is_dir():
                pending.append(entry)
            elif entry.is_file():
                files.append(entry.relative_to(config_dir).as_posix())
            else:
                raise ValueError("config contains a non-regular file")
    digest = hashlib.sha256()
    for relative in sorted(files):
        digest.update(relative.encode("utf-8") + b"\0")
        with (config_dir / relative).open("rb") as stream:
            digest.update(os.fstat(stream.fileno()).st_size.to_bytes(8, "big"))
            for chunk in iter(lambda: stream.read(65536), b""):
                digest.update(chunk)
    return digest.hexdigest()


def _validate_governance_manifest(manifest: Mapping[str, Any]) -> None:
    if not isinstance(manifest, dict) or manifest.keys() != _MANIFEST_FIELDS:
        raise ValueError("missing or unknown governance manifest fields")
    if (type(manifest["version"]) is not int or manifest["version"] != 1
            or manifest["baseline_arm"] != "A" or not _registered_baseline(manifest)):
        raise ValueError("invalid version or baseline registration")
    candidates = manifest["candidate_arms"]
    if (not isinstance(candidates, list) or not candidates
            or any(arm not in CONTEXT_GOVERNANCE_ARMS[1:] for arm in candidates)
            or len(set(candidates)) != len(candidates)):
        raise ValueError("candidate_arms must be a nonempty unique subset of B/C/D/E")
    tasks = manifest["tasks"]
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("expected nonempty tasks")
    pairs: set[str] = set()
    units: set[str] = set()
    for task in tasks:
        if (not isinstance(task, dict) or task.keys() != _TASK_FIELDS
                or any(not isinstance(value, str) or not value.strip() for value in task.values())):
            raise ValueError("missing, unknown or invalid task fields")
        if task["kind"] not in ("code", "report") or task["stratum"] not in ("cold", "warm"):
            raise ValueError("invalid task kind or stratum")
        pair = validate_run_id(task["pair_id"]).casefold()
        validate_run_id(task["fixture_id"])
        unit = task["delivery_unit_id"].strip()
        if pair in pairs or unit in units:
            raise ValueError("duplicate pair or delivery unit")
        pairs.add(pair)
        units.add(unit)


def _check_governance_file(path: Path) -> None:
    if any(is_reparse_or_symlink(part) for part in (path, *path.parents)) or not path.is_file():
        raise ValueError(f"expected regular file without symlink or reparse point: {path}")


def _unique_fields(items: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(items)
    if len(fields) != len(items):
        raise ValueError("duplicate governance fields")
    return fields


def load_governance_manifest(manifest_path: Path) -> dict[str, Any]:
    import yaml

    _check_governance_file(manifest_path)
    limit = 8 * 1024 * 1024
    with manifest_path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("manifest exceeds 8 MiB")
    try:
        text = raw.decode("utf-8")
        if manifest_path.suffix.lower() == ".json":
            data = json.loads(text, object_pairs_hook=_unique_fields)
        else:
            class ManifestLoader(yaml.SafeLoader):
                def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
                    return _unique_fields(self.construct_pairs(node, deep))

            data = yaml.load(text, Loader=ManifestLoader)
    except (yaml.YAMLError, TypeError, RecursionError, OverflowError) as exc:
        raise ValueError("invalid governance manifest") from exc
    _validate_governance_manifest(data)
    return dict(data)


def _finite_number(value: Any) -> float | None:
    if type(value) in (int, float):
        with suppress(OverflowError):
            if math.isfinite(value):
                return float(value)
    return None


def _context_measurement(context: Mapping[str, Any], confidence: str) -> float | None:
    if confidence == "proxy_bytes":
        history = _finite_number(context.get("visible_history_bytes"))
        return history if history is not None and history >= 0 else None
    if confidence not in ("reported_window", "per_step_total") or context.get("peak_source") not in _WINDOW_PEAK_SOURCES:
        return None
    ratio = _finite_number(context.get("peak_ratio"))
    if ratio is not None:
        return ratio if ratio >= 0 else None
    peak = _finite_number(context.get("peak_input_tokens"))
    size = _finite_number(context.get("context_size"))
    if peak is not None and peak >= 0 and size is not None and size > 0:
        return _finite_number(peak / size)
    return None


def _context_history(
    database: sqlite3.Connection, include_attempt_history: bool, coverage: dict[str, int] | None,
) -> Iterator[tuple[dict[str, Any], dict[str, Any] | None]]:
    """Prefer telemetry for identified attempts. Anonymous observations never collide."""
    columns = {
        table: {row[1] for row in database.execute(f"PRAGMA table_info({table})")}
        for table in ("tasks", "telemetry", "issued_attempts")
    }
    if not {"agent_id", "result_json"} <= columns["tasks"]:
        raise sqlite3.OperationalError("missing tasks.agent_id or tasks.result_json")
    issued = set()
    if coverage is not None and {"task_id", "attempt"} <= columns["issued_attempts"]:
        issued = set(database.execute("SELECT task_id, attempt FROM issued_attempts"))
        coverage.update(issued_attempts=len(issued), observed_attempts=0)
    seen = set()
    fields = ["task_id", "attempt", "agent_id", "model", "resolved_model", "adapter_kind", "provider_channel", "adapter"]
    sources = [("tasks", "result_json")]
    if include_attempt_history and "context_json" in columns["telemetry"]:
        sources.insert(0, ("telemetry", "context_json"))
    for table, payload in sources:
        selected = [field for field in fields if field in columns[table]]
        projection = [f"{table}.{field}" for field in (payload, *selected)]
        join = ""
        if table == "telemetry" and "task_id" in selected and "task_id" in columns["tasks"]:
            join = " LEFT JOIN tasks ON tasks.task_id = telemetry.task_id"
            for field in ("agent_id", "provider_channel", "adapter_kind", "adapter"):
                if field in columns["tasks"] and field not in selected:
                    projection.append(f"tasks.{field}")
                    selected.append(field)
        query = f"SELECT {', '.join(projection)} FROM {table}{join} WHERE {table}.{payload} IS NOT NULL"
        for raw, *values in database.execute(query):
            metadata = dict(zip(selected, values, strict=True))
            key = metadata.get("task_id"), metadata.get("attempt")
            identified = bool(str(key[0] or "").strip()) and key[1] is not None
            if identified and key in seen:
                continue
            if identified:
                seen.add(key)
            try:
                context = json.loads(raw)
            except (TypeError, ValueError, RecursionError):
                context = None
            if table == "tasks" and isinstance(context, dict):
                observed = context.get("observed")
                context = observed.get("context") if isinstance(observed, dict) else None
                if isinstance(observed, dict):
                    metadata.update({field: observed[field] for field in fields[3:] if observed.get(field)})
            if not isinstance(context, dict):
                yield metadata, None
                continue
            if coverage is not None and identified and key in issued:
                coverage["observed_attempts"] += 1
            yield metadata, context


def _sample_stats(values: list[float]) -> dict[str, float | None]:
    values.sort()
    return {"p50": _quantile(values, .50), "p90": _quantile(values, .90), "max": values[-1]}


def calibrate_context_budget_thresholds(
    db_path: Path, *, min_samples_per_adapter: int = 20, shadow_cut_rate_warn: float = 0.30,
    target_quantiles: tuple[float, float, float, float] = (0.50, 0.60, 0.75, 0.85),
    include_diagnostics: bool = False, include_attempt_history: bool = False,
    context_policy: ContextBudgetConfig | None = None, replay_windows: bool = False,
) -> dict[str, Any]:
    """Estimate advisory thresholds independently for each adapter and confidence level."""
    if type(min_samples_per_adapter) is not int or min_samples_per_adapter < 1:
        raise ValueError("min_samples_per_adapter must be a positive integer")
    if _finite_number(shadow_cut_rate_warn) is None or not 0 <= shadow_cut_rate_warn <= 1:
        raise ValueError("shadow_cut_rate_warn must be in [0, 1]")
    try:
        recovery, soft, high, critical = target_quantiles
    except TypeError as error:
        raise ValueError("target quantiles must contain four numbers") from error
    if any(_finite_number(value) is None for value in (recovery, soft, high, critical)):
        raise ValueError("target quantiles must be finite numbers")
    if not 0 < recovery <= soft <= high <= critical <= 1:
        raise ValueError("target quantiles must be ordered in (0, 1]")

    report: dict[str, Any] = {"ok": True, "total_observations": 0, "adapters": {}, "recommended_default_mode": "shadow"}
    if not db_path.is_file():
        return {**report, "note": "ledger_missing"}
    samples: dict[tuple[str, ...], list[float]] = defaultdict(list)
    counts: Counter[tuple[str, ...]] = Counter()
    cuts: Counter[tuple[str, ...]] = Counter()
    diagnostics = dict.fromkeys((
        "raw_observations", "eligible_observations", "missing_window", "untrusted_peak_source",
        "missing_context", "invalid_measurement", "recomputed_window_observations",
    ), 0)
    missing_peaks: dict[str, list[float]] = defaultdict(list)
    missing_models: dict[str, Counter[str]] = defaultdict(Counter)
    coverage: dict[str, int] = {}
    try:
        with closing(sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)) as database:
            if not database.in_transaction:
                database.execute("BEGIN")
            for row, context in _context_history(database, include_attempt_history, coverage if include_diagnostics else None):
                diagnostics["raw_observations"] += 1
                if context is None:
                    diagnostics["missing_context"] += 1
                    continue
                confidence = context.get("confidence", "none")
                if confidence not in ("reported_window", "per_step_total", "proxy_bytes", "none"):
                    diagnostics["invalid_measurement"] += 1
                    continue
                if confidence in ("reported_window", "per_step_total") and context.get("peak_source") not in _WINDOW_PEAK_SOURCES:
                    diagnostics["untrusted_peak_source"] += 1
                    continue
                agent = str(row.get("agent_id") or context.get("agent_id") or "").strip() or "unknown"
                measurement = context.get("measurement")
                metadata = {**row, **context}
                if isinstance(measurement, dict):
                    metadata.update({field: value for field, value in measurement.items() if value is not None})
                model = metadata.get("resolved_model") or metadata.get("model")
                model = model if isinstance(model, str) and model.strip() else None
                adapter = metadata.get("adapter_kind") or metadata.get("adapter") or agent
                source = str(metadata.get("window_source") or "unknown")
                origin = "observed"
                value = _context_measurement(context, confidence)
                peak = _finite_number(context.get("peak_input_tokens"))
                if (confidence in ("per_step_total", "reported_window") and context.get("context_size") is None
                        and (context.get("peak_ratio") is None or value is not None) and peak is not None and peak >= 0):
                    if replay_windows and context_policy is not None:
                        channel = metadata.get("provider_channel")
                        policy = resolve_effective_context_policy(
                            context_policy, agent_id=agent, adapter_kind=str(adapter), resolved_model=model,
                            provider_channel=channel if isinstance(channel, str) else None,
                        )
                        if policy.context_window_tokens:
                            value = peak / policy.context_window_tokens
                            source, origin = policy.window_source, "recomputed"
                            diagnostics["recomputed_window_observations"] += 1
                    if value is None:
                        diagnostics["missing_window"] += 1
                        if include_diagnostics:
                            missing_peaks[str(adapter)].append(peak)
                            missing_models[str(adapter)][model or "unknown"] += 1
                        continue
                if value is None and confidence != "none":
                    diagnostics["invalid_measurement"] += 1
                    continue
                diagnostics["eligible_observations"] += int(value is not None)
                keys: list[tuple[str, ...]] = [(agent, confidence)]
                if include_diagnostics:
                    keys.append((agent, confidence, model or "unknown", source, origin))
                for key in keys:
                    if value is not None:
                        samples[key].append(value)
                    counts[key] += 1
                    cuts[key] += int(context.get("epoch_action") == "shadow_would_cut")
    except sqlite3.Error as error:
        return {**report, "ok": False, "error": str(error)}

    if include_diagnostics:
        report["attempt_coverage"] = coverage
        report["diagnostics"] = {**diagnostics, "missing_window_by_adapter": {
            adapter: {"count": len(peaks), "models": dict(missing_models[adapter]), "peak_input_tokens": _sample_stats(peaks)}
            for adapter, peaks in sorted(missing_peaks.items())
        }}
        report["policy_buckets"] = []
    for key, count in sorted(counts.items()):
        agent, confidence, *policy_fields = key
        cut_count = cuts[key]
        rate = cut_count / count
        ready = count >= min_samples_per_adapter
        bucket: dict[str, Any] = {
            "sample_count": count, "shadow_would_cut_count": cut_count,
            "shadow_would_cut_rate": round(rate, 4), "shadow_cut_rate_warning": rate > shadow_cut_rate_warn,
            "ready": ready, "reason": "ok" if ready else "insufficient_samples",
        }
        if policy_fields:
            model, source, origin = policy_fields
            bucket.update(agent_id=agent, resolved_model=model, confidence=confidence, window_source=source,
                          measurement_origin=origin, eligible_observations=len(samples[key]))
            report["policy_buckets"].append(bucket)
        else:
            report["total_observations"] += count
            report["adapters"].setdefault(agent, {})[confidence] = bucket
        if confidence == "none":
            bucket.update(ready=False, reason="no_usable_measurement")
            continue
        values = samples[key]
        proxy = confidence == "proxy_bytes"
        bucket["visible_history_bytes" if proxy else "peak_ratio"] = _sample_stats(values)
        if ready and proxy:
            bucket["recommended_proxy_history_bytes"] = {
                name: max(1024, int(_quantile(values, quantile) or 0))
                for name, quantile in (("soft", soft), ("high", high))
            }
        elif ready:
            bucket["recommended_pressure_ratio"] = {
                name: min(0.98, max(0.05, _quantile(values, quantile) or 0.0))
                for name, quantile in zip(("recovery", "soft", "high", "critical"), target_quantiles, strict=True)
            }
    return report


def _paired_success_deltas(report: Mapping[str, Any], count: int) -> list[int]:
    explicit = "pair_outcomes" in report
    outcomes = report.get("pair_outcomes" if explicit else "pairs")
    if not isinstance(outcomes, list) or len(outcomes) != count:
        return []
    deltas: list[int] = []
    for pair in outcomes:
        if not explicit and isinstance(pair, Mapping):
            baseline, candidate = pair.get("baseline"), pair.get("candidate")
            if not isinstance(baseline, Mapping) or not isinstance(candidate, Mapping):
                return []
            before, after = baseline.get("succeeded"), candidate.get("succeeded")
        elif explicit and isinstance(pair, Mapping):
            before, after = pair.get("baseline_ok"), pair.get("candidate_ok")
        elif explicit and isinstance(pair, (tuple, list)) and len(pair) == 2:
            before, after = pair
        else:
            return []
        if not isinstance(before, bool) or not isinstance(after, bool):
            return []
        deltas.append(int(after) - int(before))
    return deltas


_GOVERNANCE_METRICS = (
    "host_status_bytes", "peak_input_tokens", "wall_clock_s", "security_gate_regressions", "blocker_critical_leaks",
)


def _governance_totals(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Never compare different subsets of the paired sample."""
    totals: dict[str, Any] = {}
    for key in _GOVERNANCE_METRICS:
        values = [row[key] for row in rows if key in row]
        if not values or len(values) != len(rows) or any(_finite_number(value) is None or value < 0 for value in values):
            continue
        if key == "peak_input_tokens":
            totals["peak_input_tokens_p90"] = _quantile(sorted(values), .90)
            totals[key] = max(values)
        elif key in ("security_gate_regressions", "blocker_critical_leaks"):
            if all(type(value) is int for value in values):
                totals[key] = sum(values)
        else:
            totals[key] = sum(values)
    return totals


def extract_context_governance_report(paired_report: Mapping[str, Any], *, arm: str = "E") -> dict[str, Any]:
    """Convert paired delivery evidence to the promotion gate's per-pair outcomes and deltas."""
    pairs_raw = paired_report.get("pairs")
    pairs = pairs_raw if isinstance(pairs_raw, list) else []
    trials = paired_report.get("trials")

    def arm_totals(name: str) -> dict[str, Any]:
        totals = paired_report.get(name)
        if not isinstance(totals, Mapping):
            return {}
        sample = trials if isinstance(trials, list) and len(trials) == len(pairs) else pairs
        rows = [pair[name] for pair in sample if isinstance(pair, Mapping) and isinstance(pair.get(name), Mapping)]
        metrics = _governance_totals(rows) if len(rows) == len(pairs) else {}
        return {**metrics, **totals}

    def outcome(pair: Any, name: str) -> bool | None:
        row = pair.get(name) if isinstance(pair, Mapping) else None
        if not isinstance(row, Mapping):
            return None
        for key in ("delivery_succeeded", "succeeded"):
            if key in row:
                return row[key] if isinstance(row[key], bool) else None
        count = row.get("accepted_reports" if pair.get("kind") == "report" else "unique_successes")
        return count > 0 if type(count) is int and count >= 0 else None

    baseline, candidate = arm_totals("baseline"), arm_totals("candidate")

    def ratio(key: str, *, overhead: bool = False) -> float | None:
        before, after = _finite_number(baseline.get(key)), _finite_number(candidate.get(key))
        if before is None or before <= 0 or after is None or after < 0:
            return None
        return ((after - before) if overhead else (before - after)) / before

    def delta(key: str) -> int | None:
        before, after = baseline.get(key), candidate.get(key)
        if type(before) is int and type(after) is int and min(before, after) >= 0:
            return after - before
        return None

    return {
        "arm": arm, "pair_count": paired_report.get("pair_count", len(pairs)),
        "pair_outcomes": [{"baseline_ok": outcome(pair, "baseline"), "candidate_ok": outcome(pair, "candidate")}
                          for pair in pairs],
        "strict_end_to_end_complete": all(
            totals.get("strict_end_to_end_complete") is True for totals in (baseline, candidate)
        ),
        "host_status_bytes_reduction": ratio("host_status_bytes"),
        "peak_input_tokens_p90_reduction": ratio("peak_input_tokens_p90"),
        "wall_time_overhead_ratio": ratio("wall_clock_s", overhead=True),
        "security_gate_regressions": delta("security_gate_regressions"),
        "blocker_critical_leak_delta": delta("blocker_critical_leaks"),
    }


def evaluate_context_governance_promotion(
    paired_report: Mapping[str, Any], *, arm: str = "E", min_pairs: int = 20,
    min_host_bytes_reduction: float = 0.70, min_peak_p90_reduction: float = 0.25,
    max_wall_time_overhead: float = 0.03, max_success_rate_drop: float = 0.02,
    seed: int = 42, bootstrap_samples: int = 2000,
) -> dict[str, Any]:
    """Require complete paired evidence, including a one-sided success non-inferiority bound."""
    if arm not in CONTEXT_GOVERNANCE_ARMS:
        raise ValueError(f"unknown context governance arm: {arm}")
    if ("host_status_bytes_reduction" not in paired_report and "pair_outcomes" not in paired_report
            and all(isinstance(paired_report.get(name), Mapping) for name in _PAIR_ARMS)):
        paired_report = extract_context_governance_report(paired_report, arm=arm)
    pairs = paired_report.get("pairs")
    count = paired_report.get("pair_count", len(pairs) if isinstance(pairs, list) else 0)
    pair_count = count if type(count) is int and count > 0 else 0
    host = _finite_number(paired_report.get("host_status_bytes_reduction"))
    peak = _finite_number(paired_report.get("peak_input_tokens_p90_reduction"))
    wall = _finite_number(paired_report.get("wall_time_overhead_ratio"))
    regressions = paired_report.get("security_gate_regressions")
    leaks = paired_report.get("blocker_critical_leak_delta")
    deltas = _paired_success_deltas(paired_report, pair_count)
    observed_delta = 0.0
    lower_ci = None
    if deltas:
        # Sampling per-pair differences preserves baseline/candidate correlation.
        observed_delta = sum(deltas) / pair_count
        rng = random.Random(seed)
        draws = sorted(sum(rng.choices(deltas, k=pair_count)) / pair_count
                       for _ in range(max(100, int(bootstrap_samples))))
        lower_ci = _quantile(draws, 0.05)

    checks = {
        "min_pairs": pair_count >= min_pairs,
        "strict_end_to_end_complete": paired_report.get("strict_end_to_end_complete") is True,
        "host_status_bytes_reduction": host is not None and host >= min_host_bytes_reduction,
        "peak_input_tokens_p90_reduction": peak is not None and peak >= min_peak_p90_reduction,
        "wall_time_overhead_ratio": wall is not None and wall <= max_wall_time_overhead,
        "security_gate_regressions": type(regressions) is int and regressions == 0,
        "blocker_critical_leak_delta": type(leaks) is int and leaks <= 0,
        "pair_outcomes": bool(deltas),
        "success_rate_ci95_lower": lower_ci is not None and lower_ci >= -max_success_rate_drop,
    }
    blocking_reasons = [name for name, passed in checks.items() if not passed]
    return {
        "ok": True, "arm": arm, "promote_to_enforce": not blocking_reasons,
        "recommended_mode": "shadow" if blocking_reasons else "enforce",
        "pair_count": pair_count, "min_pairs": min_pairs, "success_rate_delta": round(observed_delta, 6),
        "success_rate_ci95_lower": round(lower_ci, 6) if lower_ci is not None else None,
        "checks": checks, "blocking_reasons": blocking_reasons,
    }


def summarize_context_governance_ablation(
    arm_reports: Mapping[str, Mapping[str, Any]], *, target_arm: str = "E", **gate_kwargs: Any,
) -> dict[str, Any]:
    """Only a passing target with a registered baseline supports promotion."""
    evaluated = {
        arm: evaluate_context_governance_promotion(report, arm=arm, **gate_kwargs)
        for arm, report in arm_reports.items() if arm != "A"
    }
    baseline_present = "A" in arm_reports
    promote = baseline_present and target_arm in evaluated and evaluated[target_arm]["promote_to_enforce"]
    return {
        "ok": True, "baseline_present": baseline_present, "target_arm": target_arm, "arms": evaluated,
        "overall_recommended_mode": "enforce" if promote else "shadow",
    }


def _registered_baseline(registration: Mapping[str, Any] | None) -> bool:
    if not isinstance(registration, Mapping):
        return False
    commit, digest = registration.get("source_commit"), registration.get("config_sha256")
    return (isinstance(commit, str) and re.fullmatch(r"[0-9a-fA-F]{7,40}", commit) is not None
            and isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) is not None)


def _usage_incomplete(row: Mapping[str, Any], *, attempt: bool = False) -> bool:
    # Individual attempts can have no Host calls. Their sum must match a positive trial count.
    counts = [row[key] for key in ("host_usage_count", "host_usage_rows") if key in row]
    minimum = 0 if attempt else 1
    if not counts or any(type(value) is not int or value < minimum or value != counts[0] for value in counts):
        return True
    if "host_usage_attributed_count" in row:
        attributed = row["host_usage_attributed_count"]
        if type(attributed) is not int or attributed != counts[0]:
            return True
    return (
        row.get("host_attribution_complete") is not True
        or row.get("host_usage_status") != "available"
        or any(type(row.get(key)) is not int or row[key] != 0 for key in (
            "host_usage_unattributed_count", "host_usage_conflict_count", "host_calls_missing", "rounds_missing_usage",
        ))
        or any(key in row and (type(row[key]) is not int or row[key] != 0)
               for key in ("usage_conflict_count", "worker_missing_field_rows"))
        or any(key in row and row[key] is not True
               for key in ("strict_end_to_end_complete", "promotion_evidence_complete"))
        or bool(row.get("promotion_blocking_reasons"))
    )


def validate_governance_evidence(
    paired_report: Mapping[str, Any], *, registration: Mapping[str, Any] | None = None,
    candidate_arm: str = "E", min_pairs: int = 20, min_absolute_success_rate: float = .80,
    bootstrap_samples: int = 2000, seed: int = 42,
) -> dict[str, Any]:
    """Build the legacy gate input exclusively from paired observations and audited arm flags."""
    if _finite_number(min_absolute_success_rate) is None or not 0 <= min_absolute_success_rate <= 1:
        raise ValueError("min_absolute_success_rate must be in [0, 1]")
    raw = paired_report.get("trials", paired_report.get("pairs"))
    trials = raw if isinstance(raw, list) else []
    count = paired_report.get("pair_count", len(trials))
    checks = {
        "baseline_registration": _registered_baseline(registration),
        "pair_count": type(count) is int and count == len(trials),
        "governance_metrics": bool(trials), "totals_match": True,
        "promotion_evidence_complete": True,
    }
    pairs: list[dict[str, Any]] = []
    identities: set[tuple[str, str]] = set()
    for trial in trials:
        pair = dict(trial) if isinstance(trial, Mapping) else {}
        for field in ("pair_id", "delivery_unit_id"):
            if field in pair:
                identity = str(pair[field] or "").strip()
                if not identity or (field, identity) in identities:
                    checks["pair_count"] = False
                identities.add((field, identity))
        for name in _PAIR_ARMS:
            row = pair.get(name)
            if not isinstance(row, Mapping):
                row = {}
            if _usage_incomplete(row):
                checks["promotion_evidence_complete"] = False
            if "attempts" in row:
                try:
                    attempts = row["attempts"]
                    if not isinstance(attempts, list) or not attempts or any(
                        not isinstance(item, Mapping) or _usage_incomplete(item, attempt=True) for item in attempts
                    ):
                        raise ValueError("incomplete attempt usage")
                    metrics = _trial_metrics(pair, name)
                    if (metrics["host_calls_missing"] or metrics["rounds_missing_usage"]
                            or metrics["host_usage_rows"] != row.get("host_usage_count", row.get("host_usage_rows"))):
                        checks["promotion_evidence_complete"] = False
                    row = metrics
                except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
                    checks["promotion_evidence_complete"] = False
                    row = {}
            pair[name] = row
        pairs.append(pair)

    arms: dict[str, Mapping[str, Any]] = {}
    for name in _PAIR_ARMS:
        supplied = paired_report.get(name)
        arms[name] = supplied if isinstance(supplied, Mapping) else {}
    # The legacy extractor may override computed values. Only forward audited completeness flags.
    verified = {name: {"strict_end_to_end_complete": arm.get("strict_end_to_end_complete") is True}
                for name, arm in arms.items()}
    metrics = extract_context_governance_report({**verified, "pairs": pairs}, arm=candidate_arm)
    rates = {}
    for name, supplied in arms.items():
        if supplied.get("promotion_evidence_complete") is not True or _usage_incomplete(supplied):
            checks["promotion_evidence_complete"] = False
        totals = _governance_totals([pair[name] for pair in pairs])
        if any(_finite_number(totals.get(key)) is None for key in _GOVERNANCE_METRICS):
            checks["governance_metrics"] = False
        if name == "candidate":
            checks["candidate_security_gate_regressions"] = totals.get("security_gate_regressions") == 0
        outcomes = [outcome[name + "_ok"] for outcome in metrics["pair_outcomes"]]
        successes = sum(value is True for value in outcomes)
        rates[name] = successes / len(pairs) if pairs else 0.0
        checks[name + "_absolute_success_rate"] = successes > 0 and rates[name] >= min_absolute_success_rate
        for field, kind, rate in (("unique_successes", "code", "success_rate"),
                                  ("accepted_reports", "report", "accepted_report_rate")):
            units = [(pair[name], passed) for pair, passed in zip(pairs, outcomes, strict=True)
                     if pair.get("kind", "code") == kind]
            totals[field] = sum(passed is True for _, passed in units)
            if units:
                totals[rate] = totals[field] / len(units)
                if any(field in row and (type(row[field]) is not int or row[field] != passed) for row, passed in units):
                    checks["totals_match"] = False
        # _arm_totals emits a null code rate for report-only runs. External rates still need proof.
        report_only = "success_rate" not in totals
        if report_only:
            totals["success_rate"] = rates[name]
        for external in (supplied, supplied.get("totals", {})):
            if not isinstance(external, Mapping):
                checks["totals_match"] = False
                continue
            for key, value in totals.items():
                if key not in external:
                    continue
                actual = external[key]
                if report_only and external is supplied and key == "success_rate" and actual is None:
                    continue
                if _finite_number(actual) is None or (
                    abs(actual - value) > 1e-9 if key.endswith("_rate") else actual != value
                ):
                    checks["totals_match"] = False
    gate = evaluate_context_governance_promotion(
        metrics, arm=candidate_arm, min_pairs=min_pairs, seed=seed, bootstrap_samples=bootstrap_samples,
    )
    checks.update(gate["checks"])
    reasons = ["totals_mismatch" if key == "totals_match" else key for key, passed in checks.items() if not passed]
    return {
        **gate, "checks": checks, "blocking_reasons": reasons, "success_rates": rates,
        "promote_to_enforce": not reasons, "recommended_mode": "shadow" if reasons else "enforce",
    }


def summarize_strict_context_governance_ablation(
    arm_reports: Mapping[str, Mapping[str, Any]], *, target_arm: str = "E", min_pairs: int = 20,
    min_absolute_success_rate: float = .80, bootstrap_samples: int = 2000, seed: int = 42,
) -> dict[str, Any]:
    registration = arm_reports.get("A")
    evaluated = {
        arm: validate_governance_evidence(
            report, registration=registration, candidate_arm=arm, min_pairs=min_pairs,
            min_absolute_success_rate=min_absolute_success_rate, seed=seed, bootstrap_samples=bootstrap_samples,
        )
        for arm, report in arm_reports.items() if arm != "A"
    }
    reasons = evaluated[target_arm]["blocking_reasons"] if target_arm in evaluated else ["missing_target_arm"]
    mode = "shadow" if reasons else "enforce"
    return {
        "ok": True, "baseline_present": _registered_baseline(registration), "target_arm": target_arm, "arms": evaluated,
        "overall_recommended_mode": mode, "recommended_mode": mode, "promote_to_enforce": not reasons,
        "blocking_reasons": reasons,
    }


def _count(value: Any, name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def _trial_metrics(pair: Mapping[str, Any], arm_name: str) -> dict[str, Any]:
    trial = pair[arm_name]
    attempts = trial["attempts"]
    kind = pair["kind"]
    unit = pair["delivery_unit_id"]
    errors: Counter[str] = Counter()
    worker = host = missing_worker = missing_host = host_usage_rows = 0
    delivered = False
    for attempt in attempts:
        if attempt.get("delivery_unit_id") != unit:
            raise ValueError(f"attempt does not belong to registered delivery unit {unit!r}")
        agent_tokens, host_tokens = attempt.get("agent_tokens"), attempt.get("host_tokens")
        worker += _count(agent_tokens, "agent_tokens") if agent_tokens is not None else 0
        host += _count(host_tokens, "host_tokens") if host_tokens is not None else 0
        count = attempt.get("host_usage_count", attempt.get("host_usage_rows", int(host_tokens is not None)))
        host_usage_rows += _count(count, "host usage count")
        missing_worker += max(agent_tokens is None, _count(attempt.get("rounds_missing_usage", 0), "missing rounds"))
        missing_host += max(host_tokens is None, _count(attempt.get("host_calls_missing", 0), "missing host calls"))
        if attempt.get("error"):
            errors[str(attempt["error"])] += 1
        if kind == "code":
            passed = evaluate_delivery_unit_success(attempt)
        else:
            passed = attempt.get("access") == "read_only" and attempt.get("report_state") == "accepted"
        delivered |= passed
    if trial.get("driver_error") or not attempts:
        missing_worker += 1
        missing_host += 1
        errors[trial.get("driver_error") or "missing_attempt"] += 1
    if not delivered and not errors:
        errors["delivery_unverified"] += 1
    wall, orch = trial.get("wall_s"), trial.get("orchestration_s")
    for value in (wall, orch):
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value < 0):
            raise ValueError("invalid trial timing")
    if orch is not None and wall is not None and orch > wall:
        raise ValueError("exclusive orchestration time exceeds wall time")
    return {
        "attempts": len(attempts), "code_attempts": len(attempts) if kind == "code" else 0,
        "code_units": int(kind == "code"), "report_units": int(kind == "report"),
        "unique_successes": int(kind == "code" and delivered), "accepted_reports": int(kind == "report" and delivered),
        "agent_only_total_tokens": worker, "end_to_end_total_tokens": worker + host,
        "rounds_missing_usage": missing_worker, "host_calls_missing": missing_host,
        "host_usage_rows": host_usage_rows,
        "wall_s": wall, "orchestration_ratio": orch / wall if orch is not None and wall else None,
        "errors": errors, "quality_regressed": trial.get("quality_regressed", False),
        **{key: trial[key] for key in _GOVERNANCE_METRICS if key in trial},
    }


def _arm_totals(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    totals: dict[str, Any] = {key: sum(row[key] for row in rows) for key in (
        "attempts", "code_attempts", "code_units", "report_units", "unique_successes", "accepted_reports",
        "agent_only_total_tokens", "end_to_end_total_tokens", "rounds_missing_usage", "host_calls_missing",
        "host_usage_rows",
    )}
    totals.update(_governance_totals(rows))
    n = totals["unique_successes"]
    agent_complete = bool(rows) and totals["rounds_missing_usage"] == 0
    end_complete = agent_complete and totals["host_calls_missing"] == 0
    totals.update(
        success_rate=n / totals["code_units"] if totals["code_units"] else None,
        successes_per_code_attempt=n / totals["code_attempts"] if totals["code_attempts"] else None,
        accepted_report_rate=totals["accepted_reports"] / totals["report_units"] if totals["report_units"] else None,
        agent_only_determinable=agent_complete, end_to_end_determinable=end_complete,
        strict_end_to_end_complete=bool(end_complete and totals["attempts"] > 0 and totals["host_usage_rows"] > 0),
        agent_only_kpi=totals["agent_only_total_tokens"] / n if n and agent_complete else None,
        end_to_end_kpi=totals["end_to_end_total_tokens"] / n if n and end_complete else None,
    )
    for metric in ("wall_s", "orchestration_ratio"):
        values = sorted(row[metric] for row in rows if row[metric] is not None)
        totals[metric] = {"p50": _quantile(values, .5), "p95": _quantile(values, .95),
                          "missing": len(rows) - len(values)}
    errors: Counter[str] = Counter()
    for row in rows:
        errors.update(row["errors"])
    totals["errors"] = dict(errors)
    return totals


def _paired_contrasts(left: Mapping[str, Any], right: Mapping[str, Any]) -> dict[str, float | None]:
    contrasts: dict[str, float | None] = {}
    for key in ("unique_successes", "accepted_reports", "agent_only_total_tokens", "end_to_end_total_tokens",
                "success_rate", "accepted_report_rate", *_TOKEN_KPIS):
        a, b = left[key], right[key]
        contrasts[key] = b - a if a is not None and b is not None else None
        if key in _TOKEN_KPIS:
            contrasts[key + "_remaining_ratio"] = b / a if a and b is not None else None
    for metric in ("wall_s", "orchestration_ratio"):
        for q in ("p50", "p95"):
            a, b = left[metric][q], right[metric][q]
            contrasts[f"{metric}_{q}"] = b - a if a is not None and b is not None else None
    return contrasts


def _paired_timing_quantiles(diffs: Sequence[Mapping[str, Any]]) -> dict[str, float | None]:
    # A percentile of paired differences differs from the difference between two marginal percentiles.
    result = {}
    for metric in ("wall_s", "orchestration_ratio"):
        values = sorted(row[metric + "_p50"] for row in diffs if row[metric + "_p50"] is not None)
        for label, q in (("p50", .5), ("p95", .95)):
            result[f"paired_{metric}_{label}"] = _quantile(values, q) if len(values) == len(diffs) else None
    return result


def summarize_paired_experiment(
    pairs: Sequence[Mapping[str, Any]], *, bootstrap_samples: int = 500, seed: int = 0,
    target_kpi: str = "end_to_end_kpi", target_remaining_ratio: float = 1.0,
) -> dict[str, Any]:
    """Compare registered tasks. Each pair has pair_id, delivery_unit_id, kind (code/report),
    stratum (cold/warm), and baseline/candidate observations. Each arm contains end-to-end wall_s,
    exclusive critical-path orchestration_s and an attempts list. Each attempt carries its unit id
    and disjoint, reconciled agent_tokens / host_tokens (input + output, including late usage).
    Partial counts are lower bounds; report rounds_missing_usage / host_calls_missing alongside them.
    Retries of one registered unit belong in its attempts list. All costs enter both KPI numerators.

    Deltas are candidate minus baseline. Bootstrap draws whole task pairs with replacement inside
    their original strata and recomputes both ratio-of-totals KPIs on each draw.
    """
    if bootstrap_samples < 1 or target_kpi not in _TOKEN_KPIS or not 0 < target_remaining_ratio <= 1:
        raise ValueError("invalid bootstrap sample count, target KPI or remaining ratio")
    strata: dict[str, list[int]] = defaultdict(list)
    seen_pairs: set[str] = set()
    seen_units: set[str] = set()
    observations: dict[str, list[dict[str, Any]]] = {arm: [] for arm in _PAIR_ARMS}
    pair_diffs = []
    for i, pair in enumerate(pairs):
        pid, unit, kind, stratum = (pair[key] for key in ("pair_id", "delivery_unit_id", "kind", "stratum"))
        if not pid or not unit or pid in seen_pairs or unit in seen_units:
            raise ValueError("each registered pair and delivery unit must have a unique nonempty id")
        if kind not in ("code", "report") or stratum not in ("cold", "warm"):
            raise ValueError("invalid pair kind or stratum")
        seen_pairs.add(pid)
        seen_units.add(unit)
        strata[stratum].append(i)
        for arm in _PAIR_ARMS:
            observations[arm].append(_trial_metrics(pair, arm))
        left, right = (_arm_totals([observations[arm][-1]]) for arm in _PAIR_ARMS)
        pair_diffs.append({"pair_id": pid, "delivery_unit_id": unit, "kind": kind, "stratum": stratum,
                           "baseline": left, "candidate": right, "diff": _paired_contrasts(left, right)})
    totals = {arm: _arm_totals(observations[arm]) for arm in _PAIR_ARMS}
    for arm in _PAIR_ARMS:
        if pairs and all(not _usage_incomplete(pair[arm]) for pair in pairs):
            totals[arm].update(host_attribution_complete=True, host_usage_status="available",
                               host_usage_conflict_count=0, host_usage_unattributed_count=0)
        totals[arm]["accepted_report"] = [p["delivery_unit_id"] for p in pair_diffs if p[arm]["accepted_reports"]]
    contrasts = _paired_contrasts(totals["baseline"], totals["candidate"])
    pair_metrics = [pair["diff"] for pair in pair_diffs]
    paired_quantiles = _paired_timing_quantiles(pair_metrics)
    contrasts.update(paired_quantiles)
    rng = random.Random(seed)
    draws: dict[str, list[float]] = defaultdict(list)
    for _ in range(bootstrap_samples):
        indices = [i for group in strata.values() for i in rng.choices(group, k=len(group))]
        left, right = (_arm_totals([observations[arm][i] for i in indices]) for arm in _PAIR_ARMS)
        sample = _paired_contrasts(left, right)
        sample.update(_paired_timing_quantiles([pair_metrics[i] for i in indices]))
        for key, delta in sample.items():
            if delta is not None:
                draws[key].append(delta)
    ci: dict[str, list[float | None] | None] = {}
    for key in contrasts:
        values = sorted(draws[key])
        ci[key] = ([_quantile(values, .025), _quantile(values, .975)]
                   if len(values) == bootstrap_samples else None)
    comparisons: dict[str, Any] = {}
    for key in _TOKEN_KPIS:
        ratio = contrasts[key + "_remaining_ratio"]
        comparisons[key] = {"remaining_ratio": ratio, "savings_rate": 1 - ratio if ratio is not None else None}
    regressed = any(c["quality_regressed"] or c["unique_successes"] < b["unique_successes"]
                    or c["accepted_reports"] < b["accepted_reports"]
                    for b, c in zip(observations["baseline"], observations["candidate"], strict=True))
    complete = all(a["end_to_end_determinable"] and not a["wall_s"]["missing"]
                   and not a["orchestration_ratio"]["missing"] for a in totals.values())
    interval = ci[target_kpi + "_remaining_ratio"]
    upper = interval[1] if interval else None
    enough_pairs = bool(strata) and all(len(group) >= 2 for group in strata.values())
    verdict = "inconclusive"
    if regressed:
        verdict = "quality_regressed"
    elif complete and enough_pairs and upper is not None and upper < 1 and upper <= target_remaining_ratio:
        verdict = "benefit_proven"
    return {**totals, "pairs": pair_diffs, "paired_quantiles": paired_quantiles, "comparisons": comparisons,
            **comparisons[target_kpi], "ci_95": ci,
            "bootstrap_samples": bootstrap_samples, "seed": seed, "target_kpi": target_kpi,
            "target_remaining_ratio": target_remaining_ratio, "complete": complete, "verdict": verdict}


def _run_paired_trial(
    arm: PairedArmEnv, task: Mapping[str, Any], command: Sequence[str], warmup: Sequence[str] | None, timeout: float,
) -> dict[str, Any]:
    payload = json.dumps(task)
    started = time.perf_counter()
    observation: dict[str, Any] = {}
    child = None
    try:
        if warmup is not None:
            arm.run(warmup, stdin=payload, timeout=timeout).check_returncode()
        started = time.perf_counter()  # Equivalent preconditioning is outside the measured task interval.
        child = arm.run(command, stdin=payload, timeout=timeout)
        decoded = json.loads(child.stdout)
        if not isinstance(decoded, dict) or not isinstance(decoded.get("attempts"), list):
            raise ValueError("expected a trial observation with an attempts list")
        observation = decoded
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        observation["driver_error"] = type(exc).__name__
    if child is not None and child.returncode:
        observation["driver_error"] = f"driver_exit_{child.returncode}"
        observation["driver_detail"] = child.stderr[-1500:]
    observation["wall_s"] = time.perf_counter() - started
    observation.setdefault("attempts", [])
    return observation


def run_paired_experiment(
    base_dir: Path, source_repo: Path, config_baseline_dir: Path, tasks: Sequence[Mapping[str, Any]], *,
    baseline_command: Sequence[str], candidate_command: Sequence[str], warmup_command: Sequence[str] | None = None,
    seed: int = 0, bootstrap_samples: int = 500, timeout: float = 900,
    target_kpi: str = "end_to_end_kpi", target_remaining_ratio: float = 1.0,
    _governance_arm: str | None = None,
) -> dict[str, Any]:
    """Run trusted observation drivers in fresh processes. Each reads the same registered task JSON
    on stdin and prints one JSON arm observation (see summarize_paired_experiment). Provision pinned
    executables, model, budget, AC and gate policy in the commands/immutable task manifest. Driver
    output must include every charged attempt, even on nonzero exit. Caller owns the fresh arm trees.
    """
    manifest = [dict(task) for task in tasks]
    if not manifest or len({t["delivery_unit_id"] for t in manifest}) != len(manifest):
        raise ValueError("register a nonempty list of distinct delivery units")
    if len({t["pair_id"].casefold() for t in manifest}) != len(manifest):
        raise ValueError("duplicate pair ids")
    for task in manifest:
        validate_run_id(task["pair_id"])
        if task["kind"] not in ("code", "report") or task["stratum"] not in ("cold", "warm"):
            raise ValueError("invalid pair kind or stratum")
        if task["stratum"] == "warm" and not warmup_command:
            raise ValueError("warm strata require a common warmup command")
    rng = random.Random(seed)
    rng.shuffle(manifest)
    commands = dict(baseline=baseline_command, candidate=candidate_command)
    trials = []
    if base_dir.resolve().is_relative_to(config_baseline_dir.resolve()):
        raise ValueError("experiment output must be outside the config baseline")
    base_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=base_dir, prefix="seed-") as tmp:
        bundle = Path(tmp).resolve() / "input.bundle"
        _run_git(source_repo, "bundle", "create", str(bundle), "HEAD")
        config = Path(tmp) / "config"
        shutil.copytree(config_baseline_dir, config, copy_function=shutil.copyfile)
        for task in manifest:
            order = list(_PAIR_ARMS)
            rng.shuffle(order)
            pair = {**task, "order": order}
            for name in order:
                arm = create_isolated_arm_workspace(base_dir, task["pair_id"], name, bundle, config)
                if _governance_arm:
                    arm = _configure_governance_arm(arm, "A" if name == "baseline" else _governance_arm)
                pair[name] = _run_paired_trial(arm, task, commands[name],
                                               warmup_command if task["stratum"] == "warm" else None, timeout)
            trials.append(pair)
    return {**summarize_paired_experiment(trials, seed=seed, bootstrap_samples=bootstrap_samples,
                                          target_kpi=target_kpi, target_remaining_ratio=target_remaining_ratio),
            "trials": trials}


def _promotion_complete(trials: list[dict[str, Any]], name: str) -> bool:
    return bool(trials) and all(
        pair[name].get("promotion_evidence_complete") is True and not pair[name].get("driver_error")
        for pair in trials
    )


def run_context_governance_ablation(
    manifest: Mapping[str, Any], *, base_dir: Path, source_repo: Path, config_baseline_dir: Path,
    driver_factory: Callable[[str], Sequence[str]], warmup_command: Sequence[str] | None = None,
    target_arm: str = "E", min_pairs: int = 20, min_absolute_success_rate: float = .80,
    seed: int = 42, bootstrap_samples: int = 2000,
) -> dict[str, Any]:
    """Each contrast has its own randomized trials, including new A observations."""
    _validate_governance_manifest(manifest)
    tasks = [dict(task, source_commit=manifest["source_commit"]) for task in manifest["tasks"]]
    arms = {}
    for candidate in manifest["candidate_arms"]:
        report = run_paired_experiment(
            base_dir / candidate, source_repo, config_baseline_dir, tasks,
            baseline_command=driver_factory("A"), candidate_command=driver_factory(candidate),
            warmup_command=warmup_command, seed=seed, bootstrap_samples=bootstrap_samples,
            _governance_arm=candidate,
        )
        for name in _PAIR_ARMS:
            report[name]["promotion_evidence_complete"] = _promotion_complete(report["trials"], name)
        arms[candidate] = report
    strict = summarize_strict_context_governance_ablation(
        {"A": manifest, **arms}, target_arm=target_arm, min_pairs=min_pairs,
        min_absolute_success_rate=min_absolute_success_rate, seed=seed, bootstrap_samples=bootstrap_samples,
    )
    driver_failed = any(pair[name].get("driver_error") for report in arms.values()
                        for pair in report["trials"] for name in _PAIR_ARMS)
    return {
        "ok": not driver_failed, "registration": manifest, "arms": arms, "strict_ablation": strict,
        "overall_recommended_mode": strict["overall_recommended_mode"], "blocking_reasons": strict["blocking_reasons"],
    }


def evaluate_governance_evidence_file(
    evidence_path: Path, *, target_arm: str = "E", min_pairs: int = 20,
    min_absolute_success_rate: float = .80, seed: int = 42, bootstrap_samples: int = 2000,
) -> dict[str, Any]:
    """Replay raw registered pairs only. Never trust a serialized verdict or fall back to summary rows."""
    try:
        _check_governance_file(evidence_path)
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"), object_pairs_hook=_unique_fields)
        registration, arms = evidence["registration"], evidence["arms"]
        _validate_governance_manifest(registration)
        if not isinstance(arms, dict) or set(arms) != set(registration["candidate_arms"]) or target_arm not in arms:
            raise ValueError("missing or unregistered candidate arms")
        tasks = {task["pair_id"]: task for task in registration["tasks"]}
        for report in arms.values():
            trials = report["trials"]
            if not isinstance(trials, list) or len(trials) != len(tasks):
                raise ValueError("incomplete registered trials")
            for pair in trials:
                task = tasks[pair["pair_id"]]
                if any(pair[field] != value for field, value in task.items()):
                    raise ValueError("trial differs from registration")
                for name in _PAIR_ARMS:
                    if not isinstance(pair[name]["attempts"], list) or not pair[name]["attempts"]:
                        raise ValueError("missing attempts")
            for name in _PAIR_ARMS:
                if not _promotion_complete(trials, name):
                    report[name]["promotion_evidence_complete"] = False
        strict = summarize_strict_context_governance_ablation(
            {"A": registration, **arms}, target_arm=target_arm, min_pairs=min_pairs,
            min_absolute_success_rate=min_absolute_success_rate, seed=seed, bootstrap_samples=bootstrap_samples,
        )
        invalid = {"pair_count", "totals_mismatch", "promotion_evidence_complete", "governance_metrics",
                   "strict_end_to_end_complete", "pair_outcomes"}
        reasons = sorted({reason for gate in strict["arms"].values()
                          for reason in gate["blocking_reasons"] if reason in invalid})
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        reasons = [f"invalid_governance_evidence: {exc}"]
    if reasons:
        return {"ok": False, "overall_recommended_mode": "shadow", "blocking_reasons": reasons}
    return strict


def _paired_control_driver() -> None:
    """Offline negative control: real idempotent prepare, two export receipts, and a refused apply."""
    task = json.load(sys.stdin)
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    repo = Path.cwd()
    base = _run_git(repo, "rev-parse", "HEAD").stdout.strip()
    run_id = "paired-control"
    writer, created = ledger.prepare_task(
        run_id=run_id, request_id=task["delivery_unit_id"], project_root=str(repo), base_commit=base,
        brief=TaskBrief(goal="Negative control", access=AccessMode.WRITE, write_scope=["control.txt"]),
        family="control", agent_id="control", model=None, effort=None,
    )
    wt = paths.default_worktree_root / "control"
    (paths.runs_dir / run_id / "integration").mkdir(parents=True, exist_ok=True)
    _run_git(repo, "worktree", "add", "-b", "bench-control", str(wt), base)
    (wt / "control.txt").write_text("unverified change\n", encoding="utf-8")
    _run_git(wt, "add", "control.txt")
    _run_git(wt, "-c", "user.name=Bench", "-c", "user.email=bench@example.invalid", "commit", "-m", "control")
    ledger.set_run_integration_info(run_id, branch="bench-control", worktree=str(wt))
    ledger.mark_task_integrated(run_id=run_id, task_id=writer["task_id"], status="merged",
                                commit_sha=_run_git(wt, "rev-parse", "HEAD").stdout.strip())
    attempts = []
    for mode in ("branch", "patch", "apply"):
        record = observe_paired_apply(run_id, task["delivery_unit_id"], ledger=ledger, paths=paths, mode=mode)
        record.update(agent_tokens=0, host_tokens=0, error=record["apply_result"].get("error") or "export_only")
        attempts.append(record)
    print(json.dumps({"created": created, "attempts": attempts}))


def run_paired_suite() -> dict[str, Any]:
    """Falsify the delivery counter offline, without making a model-performance claim."""
    cleanup: list[str] = []
    with _bench_temp_dir("f16-", cleanup) as root:
        with _isolated_bench_env(root):
            _init_git_repo(root / "source", {"README.md": "paired negative control\n"})
        config = root / "config"
        config.mkdir(exist_ok=True)
        cmd = [sys.executable, "-c", "from oh_bros.bench import _paired_control_driver; _paired_control_driver()"]
        report = run_paired_experiment(
            root / "arms", root / "source", config,
            [{"pair_id": "p1", "delivery_unit_id": "same-request", "kind": "code", "stratum": "cold"}],
            baseline_command=cmd, candidate_command=cmd,
        )
        def control_ok(arm: str) -> bool:
            trial = report["trials"][0][arm]
            results = [a.get("apply_result", {}) for a in trial["attempts"]]
            return (trial.get("created") is True and report[arm]["unique_successes"] == 0 and len(results) == 3
                    and [r.get("mode") for r in results[:2]] == ["branch", "patch"]
                    and all(r.get("ok") is True for r in results[:2])
                    and results[-1].get("release_gate", {}).get("allowed") is False)
        report.update(ok=all(control_ok(arm) for arm in _PAIR_ARMS), provenance="offline_negative_control")
    return _finalize_bench_report(report, cleanup)


def _lifecycle_faults(root: Path) -> tuple[dict[str, bool], bool]:
    from oh_bros.quality import check_plan
    from oh_bros.quality.review_orchestrator import ReviewEvidenceCheck, evaluate_review_evidence

    faults: dict[str, bool] = {}
    paths = ["db/migrations/queue.py", "src/worker.py"]
    plan = blind_review_mod.ReviewPlan.from_pack(blind_review_mod.BlindReviewPack(
        root / "review.md", target_diff_files=paths,
    ))
    verdict = "Verdict: pass\nInspected src/worker.py:12 and db/migrations/queue.py:5."

    def review(reads: list[str], finding: str = "") -> ReviewEvidenceCheck:
        return evaluate_review_evidence(verdict + finding, diff_truncated=True, target_diff_files=paths,
                                        omitted_files=paths, read_files=reads)

    def lock_review(orders: dict[str, str]) -> ReviewEvidenceCheck:
        finding = ""
        if len(plan.shards) == 2 and "lock order" in plan.cross_domain_shard["focus"]:
            left, right = (shard[0] for shard in plan.shards)
            if orders[left] == orders[right][::-1]:
                finding = (f"\n- [high][bug] {left}:5 acquires {orders[left]} while {right}:12 acquires "
                           f"{orders[right]}, causing deadlock.")
        return review(paths, finding)

    clean = lock_review(dict.fromkeys(paths, "AB")).effective_verdict == "pass"
    omissions = [review([path]) for path in paths]
    faults["omitted_p0_p1"] = all(not r.coverage_ok and r.effective_verdict == "unverified" for r in omissions)
    conflict = lock_review({paths[0]: "AB", paths[1]: "BA"})
    faults["cross_shard_lock_order"] = (
        plan.cross_domain_shard["review_paths"] == ["**"] and conflict.effective_verdict == "fail"
    )

    node = "test_queue.py::test_retry"
    ac = AcceptanceCriterion(id="retry", text="retry", check="pytest test_queue.py", mode="red_to_green")
    checks = check_plan.build_logical_checks([("writer", ac)], required_case_ids={("writer", 0): [node]})
    execution, = check_plan.plan_physical_executions(
        checks, binding_sha256="a" * 64, cwd=root, env_digest="b" * 64, overlay_phase="full", sharing_enabled=False,
    )

    def witnessed(cases: list[str]) -> bool:
        raw = dict(exit_code=0, passed_cases=cases, skipped_cases=[] if node in cases else [node])
        return check_plan.fan_out_physical_result(execution, raw, restore_ok=True)[0].passed

    clean &= witnessed([node])
    faults["skipped_red_case"] = not witnessed(["test_queue.py::test_other"])
    work = root / "work"
    work.mkdir()
    test = work / "test_queue.py"
    test.write_text("assert queue.ready\n", encoding="utf-8")
    frozen = verifier_mod.freeze_test_paths(source_root=work, run_dir=root / "run", frozen_paths=[test.name])

    def verify() -> verifier_mod.VerificationSummary:
        return verifier_mod.verify_with_frozen_overlay(
            work_dir=work, project_root=work, checks=[], contract=ProjectContract(), freeze_dir=frozen,
        )

    clean &= verify().all_passed
    test.write_text("assert True\n", encoding="utf-8")
    result = verify()
    faults["overlay_tamper"] = result.test_tampering_detected and test.name in result.tampered_files and not result.all_passed

    db = Ledger(root / "jobs.db")
    db.register_feature_capability("async_integration")
    task, _ = db.prepare_task(run_id="run", request_id="task", project_root=str(work), agent_id="a",
                              family="b", model=None, effort=None,
                              brief=TaskBrief(goal="change", access=AccessMode.WRITE, write_scope=["src/**"]))

    def proof(gen: int) -> bool:
        return db.record_integration_verification("run", integration_state_id="tip", spec_digest="spec",
                                                  passed=True, checks=[], expected_gen=gen)

    generation = db.bump_integration_verify_gen("run")
    faults["stale_proof"] = not proof(generation - 1) and not db.list_integration_verifications("run")
    clean &= proof(generation)
    with db._tx() as conn:
        conn.execute("UPDATE tasks SET state='succeeded'")
    db.record_decision(run_id="run", task_id=task["task_id"], expected_revision=1, decision=DecisionKind.ACCEPT,
                       override_reason="fixture", async_request=("job", "digest", "full"))
    job = db.claim_integration_job("run", "owner")
    if not job:
        raise RuntimeError("fixture job not claimed")
    merging = db.transition_integration_job(job, "merging")
    faults["concurrent_reopen"] = False
    try:
        Ledger(db.db_path).record_decision(run_id="run", task_id=task["task_id"], expected_revision=2,
                                           decision=DecisionKind.CONTINUE)
    except ConflictError as exc:
        faults["concurrent_reopen"] = str(exc) == "integration_job_in_flight"
    clean &= db.renew_integration_job(merging)
    return faults, clean


def run_benchmark_lifecycle_suite(
    *, ledger: Ledger | Path | sqlite3.Connection | None = None, pairs: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Verify controls and optionally certify ordered baseline/candidate mappings against one v2 ledger.

    Each arm carries measured provenance, a unique lifecycle_id and its nine run_ids. Use Unix seconds
    for started_at, active minutes for W (foreground plus nonoverlapping background), and independent
    provider totals for T, N and per-source event_counts. Use stable, nonsecret identifiers for fixed
    conditions, tasks and outcome lists. ac_coverage maps original criterion IDs to positive proof counts.
    """
    from oh_bros.audit import _evaluate_lifecycle_pairs

    cleanup: list[str] = []
    with _bench_temp_dir("lc-", cleanup) as root, _isolated_bench_env(root):
        faults, clean = _lifecycle_faults(root)
    try:
        report = _evaluate_lifecycle_pairs(ledger, pairs)
    except (OSError, sqlite3.Error) as exc:
        report = dict(status="unverified", certified=False, pairs=[], missing=[str(exc)])
    controls = clean and len(faults) == 6 and all(faults.values()) and not cleanup
    if not controls:
        report.update(status="failed", certified=False)
    report.update(ok=controls and ((ledger is None and not pairs) or report["certified"]), faults=faults, clean_control=clean,
                  intercepted=sum(faults.values()))
    return _finalize_bench_report(report, cleanup)


def run_bench(
    *,
    suite: str = "all",
    output: Path | None = None,
    live: bool = False,
    agent: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """Run one or all offline benchmark suites, optionally persisting JSON output."""
    selected = list(VALID_SUITES) if suite == "all" else [suite]
    runners: dict[str, Callable[[], dict[str, Any]]] = {
        "speed": run_speed_suite,
        "telemetry": run_telemetry_suite,
        "quality": run_quality_suite,
        "meta": run_meta_suite,
        "benchmark1": lambda: run_benchmark1_suite(live=live, agent=agent),
        "phase3": run_phase3_suite,
        "paired": run_paired_suite,
        "benchmark_lifecycle": run_benchmark_lifecycle_suite,
    }
    suites_report: dict[str, dict[str, Any]] = {}
    for name in selected:
        if name not in runners:
            raise ValueError(f"Unknown bench suite: {name!r}")
        suites_report[name] = runners[name]()

    all_ok = all(bool(sec.get("ok")) for sec in suites_report.values())
    rc = 0 if all_ok else 1
    report: dict[str, Any] = {
        "ok": all_ok,
        "suite": suite,
        "exit_code": rc,
        "suites": suites_report,
    }
    if output is not None:
        write_text_atomic(Path(output), json.dumps(report, indent=2, ensure_ascii=False))
    return rc, report


# ── Phase 4: Code Indexing Four-Arm Paired Non-Inferiority Evaluator ─────────

CODE_INDEXING_ARMS: dict[str, dict[str, bool]] = {
    "I0": {
        "usage_v2": True,
        "context_pack_v5": False,
        "code_index": False,
        "prefix_cache": False,
        "micro_coalescing": False,
    },
    "Is": {
        "usage_v2": True,
        "context_pack_v5": True,
        "code_index": False,
        "prefix_cache": False,
        "micro_coalescing": False,
    },
    "I1": {
        "usage_v2": True,
        "context_pack_v5": True,
        "code_index": True,
        "prefix_cache": False,
        "micro_coalescing": False,
    },
    "I2": {
        "usage_v2": True,
        "context_pack_v5": True,
        "code_index": True,
        "prefix_cache": True,
        "micro_coalescing": False,
    },
}

CODE_INDEXING_ARM_DESCRIPTIONS: dict[str, str] = {
    "I0": "Frozen baseline (usage_v2=True, v4 ContextPack, code_index=False, prefix_cache=False, micro_coalescing=False)",
    "Is": "Structured V5 projection only (I0 -> Is isolates ContextPackV5 IR & skeleton preservation)",
    "I1": "V5 projection + Zero-Daemon WAL code index (Is -> I1 isolates incremental indexing & snapshots)",
    "I2": "Full indexing stack with S8-C prefix stability (I1 -> I2 isolates prefix_cache; I0 -> I2 end-to-end)",
}

_BENCH_TO_AUDIT_STRATUM: dict[str, str] = {
    "cold": "cold",
    "warm": "hot",
}

_CODE_INDEXING_RED_LINE_FIELDS: tuple[str, ...] = (
    "safety_regression",
    "critical_ac_regression",
    "unauthorized_access",
    "false_omission",
    "false_confirmation",
)


def map_bench_stratum_to_audit(stratum: str) -> str:
    """Losslessly map bench stratum ('cold'|'warm') to audit cache_state ('cold'|'hot')."""
    normalized = str(stratum).strip().lower()
    if normalized not in _BENCH_TO_AUDIT_STRATUM:
        raise ValueError(f"unsupported bench stratum: {stratum!r} (expected 'cold' or 'warm')")
    return _BENCH_TO_AUDIT_STRATUM[normalized]


def _normal_quantile(p: float) -> float:
    """Compute standard normal quantile Phi^-1(p) for p in (0, 1) via bisection on math.erfc."""
    if not (0.0 < p < 1.0):
        raise ValueError(f"probability must be in (0, 1), got {p}")
    lo, hi = -10.0, 10.0
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        cdf = 0.5 * math.erfc(-mid / math.sqrt(2.0))
        if cdf < p:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def _wilson_interval(successes: int, n: int, z: float) -> tuple[float, float]:
    if n <= 0:
        return (0.0, 1.0)
    p = successes / n
    z2 = z * z
    denom = 1.0 + z2 / n
    center = (p + z2 / (2.0 * n)) / denom
    half = (z / denom) * math.sqrt((p * (1.0 - p)) / n + z2 / (4.0 * n * n))
    return (max(0.0, center - half), min(1.0, center + half))


def _paired_newcombe_and_mcnemar(
    n11: int, n10: int, n01: int, n00: int, *, alpha: float = 0.05,
) -> dict[str, Any]:
    """Paired Newcombe score CI (Method 10) for p_cand - p_base plus exact two-sided McNemar test.

    - n11: both pass; n10: candidate pass & baseline fail; n01: candidate fail & baseline pass; n00: both fail.
    """
    n = n11 + n10 + n01 + n00
    if n <= 0:
        return {
            "n": 0,
            "n11": 0,
            "n10": 0,
            "n01": 0,
            "n00": 0,
            "baseline_rate": None,
            "candidate_rate": None,
            "diff": None,
            "newcombe_lower": None,
            "newcombe_upper": None,
            "mcnemar_exact_p": None,
        }
    z = _normal_quantile(1.0 - alpha / 2.0)
    cand_pass = n11 + n10
    base_pass = n11 + n01
    p_cand = cand_pass / n
    p_base = base_pass / n
    diff = p_cand - p_base
    l_c, u_c = _wilson_interval(cand_pass, n, z)
    l_b, u_b = _wilson_interval(base_pass, n, z)

    # Paired correlation phi_hat per Newcombe (1998) Method 10 with continuity correction.
    denom_sq = float(cand_pass * (n - cand_pass) * base_pass * (n - base_pass))
    if denom_sq <= 0.0:
        phi = 0.0
    else:
        ad_bc = float(n11 * n00 - n10 * n01)
        if ad_bc > 0.0:
            num = max(0.0, ad_bc - n / 2.0)
        elif ad_bc < 0.0:
            num = -max(0.0, -ad_bc - n / 2.0)
        else:
            num = 0.0
        phi = max(-1.0, min(1.0, num / math.sqrt(denom_sq)))

    dl_sq = max(
        0.0,
        (p_cand - l_c) ** 2 - 2.0 * phi * (p_cand - l_c) * (u_b - p_base) + (u_b - p_base) ** 2,
    )
    du_sq = max(
        0.0,
        (u_c - p_cand) ** 2 - 2.0 * phi * (u_c - p_cand) * (p_base - l_b) + (p_base - l_b) ** 2,
    )
    lower = max(-1.0, diff - math.sqrt(dl_sq))
    upper = min(1.0, diff + math.sqrt(du_sq))

    discordant = n10 + n01
    if discordant == 0:
        mcnemar_p = 1.0
    else:
        smaller = min(n10, n01)
        tail = sum(math.comb(discordant, k) for k in range(smaller + 1)) * (0.5 ** discordant)
        mcnemar_p = min(1.0, 2.0 * tail)

    return {
        "n": n,
        "n11": n11,
        "n10": n10,
        "n01": n01,
        "n00": n00,
        "baseline_rate": round(p_base, 6),
        "candidate_rate": round(p_cand, 6),
        "diff": round(diff, 6),
        "newcombe_lower": round(lower, 6),
        "newcombe_upper": round(upper, 6),
        "mcnemar_exact_p": round(mcnemar_p, 8),
    }


def _code_indexing_metric_thresholds(comparison: str, stratum_label: str) -> dict[str, float]:
    """Return pre-registered one-sided upper ratio ceilings (candidate/baseline) for (T, N, W)."""
    if comparison == "I0->Is":
        return {"total_tokens": 0.95, "net_tokens": 0.95, "wall_s": 1.01}
    if comparison == "Is->I1":
        w_limit = 0.95 if stratum_label == "warm" else 1.10
        return {"total_tokens": 1.01, "net_tokens": 1.01, "wall_s": w_limit}
    if comparison == "I1->I2":
        n_limit = 0.95 if stratum_label == "warm" else 1.01
        return {"total_tokens": 1.01, "net_tokens": n_limit, "wall_s": 1.01}
    if comparison == "I0->I2":
        w_limit = 0.95 if stratum_label == "warm" else 1.10
        return {"total_tokens": 0.95, "net_tokens": 0.95, "wall_s": w_limit}
    return {"total_tokens": 1.01, "net_tokens": 1.01, "wall_s": 1.10 if stratum_label == "cold" else 1.01}


def _stratified_ratio_bootstrap_ucb(
    stratified_pairs: Mapping[str, Sequence[tuple[float, float]]],
    *,
    alpha_one_sided: float,
    bootstrap_samples: int,
    rng: random.Random,
) -> tuple[float, float]:
    """Compute observed ratio-of-totals and one-sided upper CI bound by stratified whole-pair resampling."""
    base_sum = sum(b for bucket in stratified_pairs.values() for b, _ in bucket)
    cand_sum = sum(c for bucket in stratified_pairs.values() for _, c in bucket)
    if base_sum <= 0.0:
        raise ValueError("baseline total must be positive for ratio-of-totals")
    observed = cand_sum / base_sum
    if bootstrap_samples <= 0:
        return (observed, observed)
    strata = [list(bucket) for bucket in stratified_pairs.values() if bucket]
    ratios: list[float] = []
    for _ in range(bootstrap_samples):
        rb = 0.0
        rc = 0.0
        for bucket in strata:
            m = len(bucket)
            for _ in range(m):
                b_val, c_val = bucket[rng.randrange(m)]
                rb += b_val
                rc += c_val
        if rb <= 0.0:
            ratios.append(float("inf"))
        else:
            ratios.append(rc / rb)
    ratios.sort()
    idx = min(len(ratios) - 1, max(0, math.ceil((1.0 - alpha_one_sided) * len(ratios)) - 1))
    return (observed, ratios[idx])


def evaluate_code_indexing_paired_experiment(
    pairs: Sequence[Mapping[str, Any]],
    *,
    comparison: str = "I0->I2",
    seed: int = 42,
    bootstrap_samples: int = 2000,
    alpha: float = 0.05,
    quality_non_inferiority_margin: float = -0.02,
    min_pairs: int = 1,
    require_dispatch_reconciled: bool = True,
) -> dict[str, Any]:
    """Independent Phase 4 paired non-inferiority evaluator for code-indexing arms (I0/Is/I1/I2).

    Preserves existing `summarize_paired_experiment` and nine-run lifecycle gates untouched.
    - Applies Bonferroni-adjusted one-sided ratio-of-totals stratified pair bootstrap across `(T, N, W)`.
    - Evaluates binary quality non-inferiority via paired Newcombe score lower bound + exact McNemar test.
    - Zero tolerance for safety, critical AC, unauthorized access, false omission, or false confirmation.
    - Marks verdict `"inconclusive"` whenever usage is partial/incomplete, dispatch reconciliation fails,
      or pair count is below `min_pairs` (unless a hard zero-tolerance red-line failure already occurred).
    """
    if comparison not in ("I0->Is", "Is->I1", "I1->I2", "I0->I2", "custom"):
        raise ValueError(f"unsupported comparison: {comparison!r}")

    red_line_failures: list[str] = []
    inconclusive_reasons: list[str] = []
    gate_failures: list[str] = []
    seen_units: set[str] = set()
    strata_map: dict[str, str] = {}

    if not pairs:
        return {
            "ok": False,
            "verdict": "inconclusive",
            "comparison": comparison,
            "pair_count": 0,
            "strata_audit_map": {},
            "bonferroni_alpha_one_sided": round(alpha / 3.0, 8),
            "metrics": {},
            "quality": _paired_newcombe_and_mcnemar(0, 0, 0, 0, alpha=alpha),
            "red_line_failures": [],
            "gate_failures": [],
            "inconclusive_reasons": ["no_pairs"],
        }

    metric_buckets: dict[str, dict[str, list[tuple[float, float]]]] = {
        "total_tokens": defaultdict(list),
        "net_tokens": defaultdict(list),
        "wall_s": defaultdict(list),
    }
    n11 = n10 = n01 = n00 = 0
    metric_keys = ("total_tokens", "net_tokens", "wall_s")

    for idx, pair in enumerate(pairs):
        pair_id = str(pair.get("pair_id") or f"pair-{idx}")
        unit_id = str(pair.get("delivery_unit_id") or pair_id)
        if unit_id in seen_units:
            inconclusive_reasons.append(f"duplicate_delivery_unit:{unit_id}")
        seen_units.add(unit_id)

        raw_stratum = str(pair.get("stratum") or "cold")
        audit_stratum = map_bench_stratum_to_audit(raw_stratum)
        strata_map[raw_stratum.strip().lower()] = audit_stratum

        base = pair.get("baseline")
        cand = pair.get("candidate")
        if not isinstance(base, Mapping) or not isinstance(cand, Mapping):
            inconclusive_reasons.append(f"{pair_id}:missing_arm")
            continue

        # Zero-tolerance hard red-line checks on candidate arm.
        for flag in _CODE_INDEXING_RED_LINE_FIELDS:
            if bool(cand.get(flag)):
                red_line_failures.append(f"{pair_id}:{flag}")

        # Usage completeness & dispatch reconciliation checks -> inconclusive if unmet.
        pair_complete = True
        for side_name, arm in (("baseline", base), ("candidate", cand)):
            if arm.get("usage_complete", True) is not True or bool(arm.get("partial_usage", False)):
                inconclusive_reasons.append(f"{pair_id}:{side_name}:incomplete_or_partial_usage")
                pair_complete = False
            if require_dispatch_reconciled and arm.get("dispatch_reconciled", True) is not True:
                inconclusive_reasons.append(f"{pair_id}:{side_name}:dispatch_not_reconciled")
                pair_complete = False

        # Validate positive finite numeric totals.
        for mkey in metric_keys:
            b_raw, c_raw = base.get(mkey), cand.get(mkey)
            if (
                not isinstance(b_raw, (int, float))
                or isinstance(b_raw, bool)
                or not isinstance(c_raw, (int, float))
                or isinstance(c_raw, bool)
                or not math.isfinite(float(b_raw))
                or not math.isfinite(float(c_raw))
                or float(b_raw) <= 0.0
                or float(c_raw) < 0.0
            ):
                inconclusive_reasons.append(f"{pair_id}:invalid_{mkey}")
                pair_complete = False
        if not pair_complete:
            continue

        for mkey in metric_keys:
            metric_buckets[mkey][raw_stratum.strip().lower()].append((float(base[mkey]), float(cand[mkey])))

        b_pass = bool(base.get("passed", False))
        c_pass = bool(cand.get("passed", False))
        if b_pass and c_pass:
            n11 += 1
        elif (not b_pass) and c_pass:
            n10 += 1
        elif b_pass and (not c_pass):
            n01 += 1
        else:
            n00 += 1

    if len(pairs) < min_pairs:
        inconclusive_reasons.append(f"insufficient_pairs:{len(pairs)}<{min_pairs}")

    distinct_strata = sorted(strata_map)
    stratum_label = distinct_strata[0] if len(distinct_strata) == 1 else "mixed"
    thresholds = _code_indexing_metric_thresholds(
        comparison,
        "warm" if stratum_label == "warm" else "cold",
    )
    num_stratum_checks = len(metric_keys) * (len(distinct_strata) if len(distinct_strata) > 1 else 1)
    bonf_alpha = alpha / float(num_stratum_checks)
    rng = random.Random(seed)
    metrics_report: dict[str, Any] = {}
    by_stratum_report: dict[str, dict[str, Any]] = {}

    if not inconclusive_reasons:
        for mkey in metric_keys:
            obs, ucb = _stratified_ratio_bootstrap_ucb(
                metric_buckets[mkey],
                alpha_one_sided=bonf_alpha,
                bootstrap_samples=bootstrap_samples,
                rng=rng,
            )
            ceiling = thresholds[mkey]
            passed_gate = math.isfinite(ucb) and ucb <= ceiling
            if not passed_gate:
                gate_failures.append(f"{mkey}:ucb={ucb:.4f}>ceiling={ceiling:.4f}")
            metrics_report[mkey] = {
                "baseline_total": round(sum(b for bk in metric_buckets[mkey].values() for b, _ in bk), 6),
                "candidate_total": round(sum(c for bk in metric_buckets[mkey].values() for _, c in bk), 6),
                "ratio": round(obs, 6),
                "upper_ci_bonferroni": round(ucb, 6) if math.isfinite(ucb) else None,
                "ceiling": ceiling,
                "passed": passed_gate,
            }
        if len(distinct_strata) > 1:
            for s_name in distinct_strata:
                s_thresholds = _code_indexing_metric_thresholds(comparison, s_name)
                s_entry: dict[str, Any] = {"audit_cache_state": strata_map[s_name], "metrics": {}}
                for mkey in metric_keys:
                    s_bucket = {s_name: metric_buckets[mkey][s_name]}
                    obs, ucb = _stratified_ratio_bootstrap_ucb(
                        s_bucket,
                        alpha_one_sided=bonf_alpha,
                        bootstrap_samples=bootstrap_samples,
                        rng=rng,
                    )
                    ceiling = s_thresholds[mkey]
                    passed_gate = math.isfinite(ucb) and ucb <= ceiling
                    if not passed_gate:
                        gate_failures.append(f"{s_name}.{mkey}:ucb={ucb:.4f}>ceiling={ceiling:.4f}")
                    s_entry["metrics"][mkey] = {
                        "baseline_total": round(sum(b for b, _ in metric_buckets[mkey][s_name]), 6),
                        "candidate_total": round(sum(c for _, c in metric_buckets[mkey][s_name]), 6),
                        "ratio": round(obs, 6),
                        "upper_ci_bonferroni": round(ucb, 6) if math.isfinite(ucb) else None,
                        "ceiling": ceiling,
                        "passed": passed_gate,
                    }
                by_stratum_report[s_name] = s_entry

    quality = _paired_newcombe_and_mcnemar(n11, n10, n01, n00, alpha=alpha)
    if not inconclusive_reasons and quality["n"] > 0:
        if quality["newcombe_lower"] is not None and quality["newcombe_lower"] < quality_non_inferiority_margin:
            gate_failures.append(
                f"quality_newcombe_lower:{quality['newcombe_lower']}<{quality_non_inferiority_margin}"
            )
        if quality["n01"] > quality["n10"] and (quality["mcnemar_exact_p"] or 1.0) < alpha:
            gate_failures.append(
                f"quality_mcnemar_regression:n01={quality['n01']}>n10={quality['n10']},p={quality['mcnemar_exact_p']}"
            )

    if red_line_failures:
        verdict = "fail"
    elif inconclusive_reasons:
        verdict = "inconclusive"
    elif gate_failures:
        verdict = "fail"
    else:
        verdict = "pass"

    return {
        "ok": verdict == "pass",
        "verdict": verdict,
        "comparison": comparison,
        "pair_count": len(pairs),
        "strata_audit_map": dict(sorted(strata_map.items())),
        "bonferroni_alpha_one_sided": round(bonf_alpha, 8),
        "metrics": metrics_report,
        "by_stratum": by_stratum_report,
        "quality": quality,
        "red_line_failures": sorted(set(red_line_failures)),
        "gate_failures": sorted(set(gate_failures)),
        "inconclusive_reasons": sorted(set(inconclusive_reasons)),
    }


__all__ = [
    "CODE_INDEXING_ARMS",
    "CODE_INDEXING_ARM_DESCRIPTIONS",
    "CONTEXT_GOVERNANCE_ARMS",
    "CONTEXT_GOVERNANCE_ARM_DESCRIPTIONS",
    "PairedArmEnv",
    "VALID_SUITES",
    "calibrate_context_budget_thresholds",
    "create_isolated_arm_workspace",
    "evaluate_code_indexing_paired_experiment",
    "evaluate_context_governance_promotion",
    "extract_context_governance_report",
    "evaluate_delivery_unit_success",
    "map_bench_stratum_to_audit",
    "observe_paired_apply",
    "run_bench",
    "run_benchmark1_suite",
    "run_benchmark_lifecycle_suite",
    "run_meta_suite",
    "run_paired_experiment",
    "run_paired_suite",
    "run_phase3_suite",
    "run_quality_suite",
    "run_speed_suite",
    "run_telemetry_suite",
    "summarize_context_governance_ablation",
    "summarize_paired_experiment",
]
