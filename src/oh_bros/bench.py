"""Offline paired speed, telemetry, quality-corpus, and meta-falsification benchmark harness (`oh-bros bench`)."""

from __future__ import annotations

import inspect
import io
import json
import math
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import closing, contextmanager, redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any, TypeGuard

from oh_bros import hooks_cmd, mcp_server
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    AgentRecord,
    AttemptPhaseTimings,
    ClaimedReport,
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
)
from oh_bros.execution.acp_bridge import evaluate_acp_permission
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED, resolve_sandbox_mode
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality import baseline as baseline_mod
from oh_bros.quality import blind_review as blind_review_mod
from oh_bros.quality import selfcheck_portal as selfcheck_portal_mod
from oh_bros.quality import verifier as verifier_mod
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, ScopeConflictError, validate_run_id
from oh_bros.workspace import context_pack as context_pack_mod
from oh_bros.workspace import hydrate as hydrate_mod
from oh_bros.workspace import worktree_pool as worktree_pool_mod
from oh_bros.workspace.isolation import PreparedWorkspace, observe_workspace_changes
from oh_bros.workspace.project_contract import ProjectContract, VerificationConfig
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope

VALID_SUITES: tuple[str, ...] = ("speed", "telemetry", "quality", "meta", "benchmark1")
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
    if os.name == "nt":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(["git", *args], **kwargs)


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
        default_model="flagship-model",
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


def run_speed_suite() -> dict[str, Any]:
    """Benchmark prepare, batched workspace diff (25 files), and baseline cache workloads offline."""
    with tempfile.TemporaryDirectory(prefix="ohbros-bench-speed-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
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
            orig_discover = mcp_server.DiscoveryEngine.discover
            prep_samples_ms: list[float] = []
            prep_ok = True
            try:
                def _fake_discover(self: Any, *, mode: str = "quick", **kwargs: Any) -> list[AgentRecord]:
                    return [bench_agent]

                mcp_server.DiscoveryEngine.discover = _fake_discover  # type: ignore[method-assign]
                run_id = f"bench-prep-{uuid.uuid4().hex[:8]}"
                for i in range(6):
                    t0 = time.perf_counter()
                    raw = mcp_server.oh_bros_prepare(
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
            finally:
                mcp_server.DiscoveryEngine.discover = orig_discover  # type: ignore[method-assign]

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

            return {
                "ok": all(bool(w["ok"]) for w in workloads.values()),
                "workloads": workloads,
            }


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
    with tempfile.TemporaryDirectory(prefix="ohbros-bench-telemetry-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
        with _isolated_bench_env(root):
            repo = root / "repo"
            repo.mkdir(parents=True, exist_ok=True)
            db_path = root / "data" / "bench_telemetry.sqlite"
            db = Ledger(db_path)
            if _inject_check_duration_regression:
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

            return {
                "ok": not errors,
                "wall_s": round(wall_s, 4),
                "checks_count": len(persisted_checks),
                "persisted_checks_sum_s": round(persisted_checks_sum, 4),
                "phase_timings": {k: phase_row.get(k) for k in _PHASE_SECOND_KEYS} if phase_row else {},
                "errors": errors,
            }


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
    payload = {"workspaceRoot": str(repo), "conversationId": f"bench-hook-{uuid.uuid4().hex[:8]}"}
    # Realistic tool lifecycle order: shell command mutates files first, then PostToolUse fires, then Stop runs.
    for rel, content in mutate_tracked.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    for rel, content in untracked.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "run_command", "args": {"command": "echo fixture"}}})
    decision = hooks_cmd.handle_stop(payload)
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
        res = hooks_cmd.handle_pre_tool(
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
        return set(mcp_server._compute_ready_tasks(rows)) == {"good"}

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
        payload = {"workspaceRoot": str(repo), "conversationId": f"bench-hook-{uuid.uuid4().hex[:8]}"}
        for rel in ("src/a.py", "src/b.py"):
            (repo / rel).write_text("changed = 2\n", encoding="utf-8")
            hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
        return hooks_cmd.handle_stop(payload).get("decision") == "continue"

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
        return (
            not high.allowed
            and not critical.allowed
            and high.required_review_families == critical.required_review_families == 2
            and bool(high.missing_requirements)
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
    with tempfile.TemporaryDirectory(prefix="ohbros-bench-quality-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
        for fixture_id, category, fn in _build_quality_fixtures():
            fixture_root = root / fixture_id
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
    return {
        "ok": total >= 30 and caught_count == total,
        "total_fixtures": total,
        "caught": caught_count,
        "catch_rate": catch_rate,
        "by_category": by_category,
        "fixtures": results,
    }


# ── Suite 4: Meta-Falsification ─────────────────────────────────────────────


def _invoke_bench_cli(argv: list[str]) -> tuple[int, dict[str, Any]]:
    """Invoke the real public `oh_bros.cli.main` entrypoint while capturing stdout/stderr."""
    from oh_bros import cli

    out_buf, err_buf = io.StringIO(), io.StringIO()
    with redirect_stdout(out_buf), redirect_stderr(err_buf):
        raw_rc = cli.main(argv)
    rc = int(raw_rc) if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else 1
    try:
        parsed = json.loads(out_buf.getvalue().strip())
        return rc, parsed if isinstance(parsed, dict) else {}
    except ValueError:
        return rc, {}


def run_meta_suite() -> dict[str, Any]:
    """Falsify the benchmark harness itself via real `oh_bros.cli.main`: healthy must exit 0, regressed != 0."""
    argv = ["bench", "--suite", "telemetry", "--json"]
    healthy_rc, healthy_report = _invoke_bench_cli(argv)
    healthy_tel = (healthy_report.get("suites") or {}).get("telemetry") or {}

    orig_init = Ledger._init_db

    def _fault_injected_init(self: Ledger) -> None:
        orig_init(self)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute(
                "CREATE TRIGGER IF NOT EXISTS bench_meta_bad_timing AFTER INSERT ON check_runs BEGIN "
                "UPDATE check_runs SET duration_s=999999 WHERE id=NEW.id; END"
            )

    Ledger._init_db = _fault_injected_init  # type: ignore[method-assign]
    try:
        regressed_rc, regressed_report = _invoke_bench_cli(argv)
    finally:
        Ledger._init_db = orig_init  # type: ignore[method-assign]
    regressed_tel = (regressed_report.get("suites") or {}).get("telemetry") or {}

    ok = healthy_rc == 0 and regressed_rc != 0
    return {
        "ok": ok,
        "healthy_control": {
            "name": "healthy_control",
            "exit_code": healthy_rc,
            "ok": healthy_rc == 0,
            "errors": healthy_tel.get("errors", []),
        },
        "regressed_control": {
            "name": "regressed_control",
            "exit_code": regressed_rc,
            "detected": regressed_rc != 0,
            "errors": regressed_tel.get("errors", []),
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
    with tempfile.TemporaryDirectory(prefix="ohbros-bench-b1-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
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
                cache_dir=paths.cache_dir / "context_packs",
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
            pool_repo = root / "pool_repo"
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
            return {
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

    with tempfile.TemporaryDirectory(prefix="ohbros-bench-b1-live-", ignore_cleanup_errors=True) as tmp:
        root = Path(tmp)
        repo = root / "live_repo"
        with _isolated_bench_env(root / "probe"):
            probe_paths = resolve_paths()
            ensure_dirs(probe_paths)
            _seed_host_configs(probe_paths.config_dir)
            probe_db = Ledger(probe_paths.db_path)
            records = DiscoveryEngine(probe_db, paths=probe_paths).discover(mode="quick")
            rec = next((r for r in records if r.agent_id == target_agent), None)
            if rec is None or not rec.selected_binary:
                return {
                    "ok": False,
                    "measurement_valid": False,
                    "comparable": False,
                    "mode": "live",
                    "agent": target_agent,
                    "error": f"Requested live agent '{target_agent}' is not installed or discovered.",
                }
            flagship = next((m for m in rec.model_options if m.tier == ModelTier.FLAGSHIP), None)
            if flagship is None:
                return {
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
        return {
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


def run_benchmark1_suite(*, live: bool = False, agent: str | None = None) -> dict[str, Any]:
    """Run Benchmark #1 offline component falsification (and optional live paired flagship arm)."""
    offline = _run_benchmark1_offline()
    if not live:
        return offline
    live_res = _run_benchmark1_live(agent=agent)
    return {"ok": bool(offline["ok"]) and bool(live_res["ok"]), "mode": "live", "agent": agent or "codex",
            "offline": offline, "live": live_res}


# ── Entry point ─────────────────────────────────────────────────────────────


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


__all__ = [
    "VALID_SUITES",
    "run_bench",
    "run_benchmark1_suite",
    "run_meta_suite",
    "run_quality_suite",
    "run_speed_suite",
    "run_telemetry_suite",
]
