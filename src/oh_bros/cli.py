"""CLI entrypoint for Oh-Bros (`oh-bros`)."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from oh_bros import __version__, ports
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.recursion_guard import check_recursion_guard


_TIER_ORDER = ("flagship", "workhorse", "fast")


def execute_task(*args: Any, **kwargs: Any) -> Any:
    """Lazy proxy for `oh_bros.runner.execute_task` (kept patchable as `cli.execute_task`)."""
    from oh_bros.storage import mission_view  # noqa: F401 - register runner projection
    from oh_bros.runner import execute_task as _execute_task

    return _execute_task(*args, **kwargs)


def _validate_cli_run_id(run_id: object) -> str:
    """Strict safe run-id via the canonical ledger validator (shared with the MCP server)."""
    if not isinstance(run_id, str):
        raise ValueError(f"Invalid run_id {run_id!r}: run_id must be a string.")
    from oh_bros.storage.sqlite_ledger import validate_run_id

    try:
        return validate_run_id(run_id)
    except ValueError as exc:
        raise ValueError(str(exc)) from exc


def _declared_wrapper_run_id(raw: dict[str, Any], path: Path) -> str | None:
    """Return an explicitly declared wrapper `run_id`, rejecting non-strings and empty values.

    A present-but-invalid value must never be treated as absent: silently ignoring `run_id: 7`,
    `run_id: ""`, or `run_id: null` would let a mismatched plan run under the wrong identity.
    """
    if "run_id" not in raw:
        return None
    value = raw["run_id"]
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"invalid_run_id: run_id in '{path}' must be a non-empty string (got {value!r})"
        )
    return value


def _load_plan_document(path: Path, *, depth: int = 0) -> tuple[dict[str, Any], list[str]]:
    """Load a raw `PartitionPlan`, a nested-`plan` receipt, or a receipt containing `plan_ref`.

    Returns the plan payload plus EVERY non-empty wrapper-level `run_id` encountered while following
    the `plan_ref` chain, so intermediate disagreements can be rejected instead of silently ignored.
    """
    if depth > 4:
        raise ValueError(f"plan_ref chain is too deep (starting at {path})")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"Unable to read plan file '{path}': {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"Plan file '{path}' must contain a JSON object.")
    declared_run_id = _declared_wrapper_run_id(raw, path)
    declared_ids = [declared_run_id] if declared_run_id else []
    nested = raw.get("plan")
    if isinstance(nested, dict):
        nested_run_id = _declared_wrapper_run_id(nested, path)
        return nested, [*declared_ids, *([nested_run_id] if nested_run_id else [])]
    ref = raw.get("plan_ref")
    if isinstance(ref, str) and ref.strip():
        ref_path = Path(ref.strip()).expanduser()
        if not ref_path.is_absolute():
            ref_path = path.parent / ref_path
        payload, referenced_run_ids = _load_plan_document(ref_path, depth=depth + 1)
        return payload, [*declared_ids, *referenced_run_ids]
    return raw, declared_ids


def _format_tier_summary(models_by_tier: object, min_tier: str = "fast") -> str:
    """Compact `flagship=claude-opus(2) workhorse=sonnet fast=haiku` line for doctor output."""
    if not isinstance(models_by_tier, dict) or not models_by_tier:
        return ""
    parts: list[str] = []
    ordered = [t for t in _TIER_ORDER if t in models_by_tier] + [
        t for t in models_by_tier if t not in _TIER_ORDER
    ]
    for tier in ordered:
        val = models_by_tier.get(tier)
        rep: object = None
        count: object = None
        if isinstance(val, dict):
            rep = val.get("rep") or val.get("default") or val.get("slug")
            count = val.get("count", val.get("n"))
        elif isinstance(val, (list, tuple)):
            rep = val[0] if val else None
            count = len(val)
        elif val is not None:
            rep = val
        label = str(rep)[:32] if rep else "-"
        if isinstance(count, int) and count > 1:
            label = f"{label}({count})"
        if tier in _TIER_ORDER and _TIER_ORDER.index(tier) > _TIER_ORDER.index(min_tier):
            label += "[blocked]"
        parts.append(f"{tier}={label}")
    return " ".join(parts)


_NO_OS_SANDBOX_SIGNALS = (
    "no sandbox enforcement for this platform",
    "no os sandbox",
    "sandbox enforcement is not available",
)
# Vendor CLIs whose Windows builds have no OS sandbox enforcement even though their probe passes.
_WINDOWS_NO_OS_SANDBOX_AGENTS = frozenset({"grok-build", "cursor-agent"})


def _probe_no_os_sandbox(probe: dict[str, Any], *, agent_id: str = "") -> bool:
    """True when a probe's free text (or a known Windows vendor build) reports no OS sandbox enforcement.

    `grok-build` / `cursor-agent` Windows builds genuinely ship without an OS sandbox; a passing probe must
    say so honestly instead of a bare `OK` (which would imply an enforced sandbox).
    """
    haystack = " ".join(
        str(probe.get(key) or "") for key in ("reason", "detail", "stderr", "remediation")
    ).casefold()
    if any(signal in haystack for signal in _NO_OS_SANDBOX_SIGNALS):
        return True
    from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE

    return (
        sys.platform == "win32"
        and agent_id in _WINDOWS_NO_OS_SANDBOX_AGENTS
        and probe.get("sandbox_mode", SANDBOX_NATIVE) == SANDBOX_NATIVE
    )


def _print_doctor_table(report: dict) -> None:
    from oh_bros.adapters.cursor_agent import CURSOR_WRITE_OPT_IN_REQUIRED
    from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
    from oh_bros.routing.policy import RoutingPolicy

    print(f"Oh-Bros v{__version__} Doctor")
    print(f"  git:        {report['git']}")
    print(f"  uv:         {report['uv']}")
    print(f"  data_dir:   {report['data_dir']}")
    print(f"  config_dir: {report['config_dir']}")
    policy = RoutingPolicy.model_validate(report.get("routing_policy", {}))
    if report.get("routing_policy_error"):
        print(f"Config Error: {report['routing_policy_error']}")
    elif report.get("routing_policy_compact"):
        print(f"  Routing policy: {json.dumps(report['routing_policy_compact'], ensure_ascii=False)}")
    print("")
    header = f"{'AGENT':<18} {'FAMILY':<10} {'HEALTH':<7} {'AUTH':<9} {'VERSION':<18} {'PROBES / STATUS'}"
    print(header)
    print("-" * len(header))
    remediation_lines = []
    unconfined_active = False
    for a in report["agents"]:
        statuses = []
        for mode, probe in a.get("probes", {}).items():
            sandbox_mode = probe.get("sandbox_mode", SANDBOX_NATIVE)
            unconfined = sandbox_mode == SANDBOX_WORKTREE_UNCONFINED
            unconfined_active |= unconfined
            if probe["passed"]:
                if unconfined:
                    status = "OK(unconfined)"
                elif _probe_no_os_sandbox(probe, agent_id=str(a.get("agent_id") or "")):
                    status = "OK(no_os_sandbox)"
                else:
                    status = "OK"
            elif mode == "write" and (probe.get("reason") or "").startswith(CURSOR_WRITE_OPT_IN_REQUIRED):
                status = "requires machine.yaml opt-in (no OS sandbox on Windows)"
            elif (
                mode == "write" and a["agent_id"] == "deepseek-harness" and sandbox_mode == SANDBOX_NATIVE
                and probe.get("llm_passed") is True and probe.get("shell_passed") is False
            ):
                status = "NO-SHELL"
            else:
                status = "BROKEN"
            recovered = probe.get("recovered_shell_failures") or 0
            if recovered > 0:
                status = f"{status} (recovered {recovered} shell err)"
            statuses.append(f"{mode}:{status}")
            if probe.get("remediation"):
                remediation_lines.append(f"  {a['agent_id']} {mode}: {probe['remediation']}")
        if a.get("breaker"):
            b = a["breaker"]
            statuses.append(f"BREAKER[{b['state']}:{b['failure_kind']}] {b.get('remediation') or ''}".strip())
        probes_str = ", ".join(statuses) or "; ".join(a.get("notes") or [])[:60] or (a.get("default_model") or "-")
        print(
            f"{a['agent_id']:<18} {a['family']:<10} {a['health']:<7} {a['auth']:<9} "
            f"{(a.get('version') or '-')[:18]:<18} {probes_str}"
        )
        exempt = policy.is_native_tier_exempt(a["agent_id"], a.get("executor", "cli"))
        tier_line = _format_tier_summary(
            a.get("models_by_tier") or a.get("tiers"), "fast" if exempt else policy.min_tier,
        )
        if tier_line:
            print(f"{'':<18} tiers: {tier_line}")
    if unconfined_active:
        remediation_lines.append(
            "  worktree_unconfined is active for a probe. A worktree is a working directory, "
            "not an OS or network isolation boundary."
        )
    if remediation_lines:
        print("\nRemediation")
        print("\n".join(remediation_lines))
    if report.get("policy_warnings"):
        print("\nPolicy warnings")
        for warning in report["policy_warnings"]:
            print(f"  {warning}")


def _cli_error(kind: str, exc: BaseException, *, task_id: str | None = None, retryable: bool = False) -> None:
    """Print a single-line structured JSON error to stderr (never a Python traceback)."""
    message = str(exc.args[0]) if isinstance(exc, KeyError) and exc.args else str(exc)
    payload = {"ok": False, "error": kind, "message": message[:1000], "retryable": retryable}
    if task_id:
        payload["task_id"] = task_id
    sys.stderr.write(json.dumps(payload, ensure_ascii=False) + "\n")
    sys.stderr.flush()


def _recursion_block_reason() -> str | None:
    """Same fail-closed guard as the MCP server (`OH_BROS_DEPTH != 0` OR cwd inside a worker worktree)."""
    try:
        return check_recursion_guard()
    except Exception as exc:  # never fail open
        return f"Recursion guard error (fail-closed): {type(exc).__name__}: {exc}"


def _guard_or_none(*, task_id: str | None = None) -> int | None:
    """Emit a clean JSON error and return the exit code when the recursion guard blocks this command."""
    reason = _recursion_block_reason()
    if reason is None:
        return None
    _cli_error("recursion_blocked", RuntimeError(reason), task_id=task_id)
    return 3


def _wrap_cmd_shim(shim: str, args: list[str]) -> str:
    """Build a `cmd.exe /d /s /c "<quoted command line>"` string for a `.cmd` launcher.

    With `/s`, cmd strips exactly the FIRST and LAST quote of everything after `/c`. Passing an argv list
    lets `list2cmdline` quote a spaced shim path, so `/s` would strip that path's own quotes and break the
    launch (e.g. `C:\\Users\\John Smith\\...\\dsh.cmd`). Wrapping the whole quoted command line in one extra
    outer pair of quotes makes `/s` remove only that outer pair.
    """
    comspec = os.environ.get("COMSPEC") or "cmd.exe"
    inner = subprocess.list2cmdline([shim, *args])
    return f'{subprocess.list2cmdline([comspec])} /d /s /c "{inner}"'


def _load_build_dsh_launcher() -> Any:
    """Lazy import of the DSH adapter's shared Windows `.cmd` launcher builder."""
    try:
        from oh_bros.adapters.deepseek_harness import build_dsh_launcher
    except ImportError:  # pragma: no cover - older adapter
        return None
    return build_dsh_launcher


def _dsh_launch_argv(binary: str, entry_type: str, args: list[str]) -> tuple[list[str] | str, dict[str, str]]:
    """Resolve the DSH launch command (shared with the adapter when available)."""
    builder = _load_build_dsh_launcher()
    if builder is not None:
        argv, env_ov, _notes = builder(binary, entry_type, list(args))
        return argv, dict(env_ov or {})
    if entry_type == "cmd":
        from oh_bros.discovery.locators import parse_dsh_cmd_direct_launch

        direct = parse_dsh_cmd_direct_launch(Path(binary))
        if direct:
            base_argv, env_ov = direct
            return [*base_argv, *args], dict(env_ov)
        if os.name == "nt":
            return _wrap_cmd_shim(binary, list(args)), {}
        return ["cmd", "/d", "/s", "/c", binary, *args], {}
    return [binary, *args], {}


def _calibrate_dsh() -> dict:
    """Calibrate DeepSeek Harness headless (`--patch` desktop auth reuse + `--session-id` resume)."""
    from oh_bros.adapters.deepseek_harness import (
        DeepSeekHarnessAdapter,
        generate_dsh_overlay,
        write_dsh_overlay_file,
    )
    from oh_bros.discovery.engine import DiscoveryEngine
    from oh_bros.execution.process_tree import spawn_managed_process
    from oh_bros.storage.sqlite_ledger import Ledger

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    engine = DiscoveryEngine(ledger, paths=paths)
    records = engine.discover(mode="full")
    dsh = next((r for r in records if r.agent_id == "deepseek-harness"), None)
    if dsh is None or not dsh.selected_binary:
        return {"ok": False, "error": "DeepSeek Harness is not installed on this machine."}

    base_env = os.environ.copy()
    base_env["PYTHONUTF8"] = "1"
    base_env["OH_BROS_DEPTH"] = "1"

    cwd = Path.cwd()
    overlay = generate_dsh_overlay(cwd=cwd, read_only=True, effort="low", reuse_desktop_credentials=True)
    overlay_path = write_dsh_overlay_file(paths.cache_dir / "dsh_calibrate_overlay.yml", overlay)
    adapter = DeepSeekHarnessAdapter()

    def _safe_parse(line: str):  # NormalizedEvent | None
        try:
            return adapter.parse_event_line(line)
        except (json.JSONDecodeError, ValueError, RecursionError, MemoryError):
            return None

    def _run_turn(prompt: str, session_id: str | None = None) -> tuple[int, str | None, str, int]:
        args = ["--profile", "headless", "--patch", str(overlay_path), "--json"]
        if session_id:
            args.extend(["--session-id", session_id])
        args.append("-")
        try:
            argv, env_ov = _dsh_launch_argv(str(dsh.selected_binary), dsh.selected_entry_type, args)
        except ValueError as exc:
            return 126, None, f"launcher error: {exc}", 0
        env = {**base_env, **env_ov}
        mp = spawn_managed_process(argv, cwd=cwd, env=env, stdin_bytes=prompt.encode("utf-8"))
        try:
            out_b, _ = mp.popen.communicate(timeout=45.0)
            rc = mp.popen.returncode if mp.popen.returncode is not None else 1
        except subprocess.TimeoutExpired:
            mp.terminate_tree()
            return 124, None, "", 0
        finally:
            mp.close()

        text = (out_b or b"").decode("utf-8", errors="replace")
        events = [e for line in text.splitlines() if (e := _safe_parse(line)) is not None]
        sid = next((e.session_id for e in events if e.session_id), session_id)
        final = adapter.extract_final_text(events=events, stdout_text=text, last_message_file=None)
        return rc, sid, final, len(events)

    rc1, sid1, final1, n_ev1 = _run_turn("Remember token ALPHA_42 and reply ONLY with: STEP1_OK. Do not use tools.")
    if rc1 != 0 or not sid1:
        return {"ok": False, "step": 1, "rc": rc1, "session_id": sid1, "final": final1}

    rc2, sid2, final2, n_ev2 = _run_turn(
        "What token did I ask you to remember? Reply with that token only. Do not use tools.",
        session_id=sid1,
    )
    resume_ok = rc2 == 0 and ("ALPHA_42" in final2)

    # Refresh probe state in ledger
    engine.discover(mode="probe", probe_agents=["deepseek-harness"])
    return {
        "ok": rc1 == 0 and resume_ok,
        "version": dsh.version,
        "family": dsh.family,
        "model": dsh.default_model,
        "session_id": sid1,
        "turn1": {"rc": rc1, "events": n_ev1, "final": final1[:120]},
        "turn2_resume": {"rc": rc2, "events": n_ev2, "final": final2[:120], "memory_verified": resume_ok},
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="oh-bros", description="Oh-Bros multi-agent orchestration CLI.")
    parser.add_argument("-V", "--version", action="version", version=f"oh-bros {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    # setup
    p_setup = sub.add_parser("setup", help="Install Oh-Bros plugin/hooks and run doctor.")
    p_setup.add_argument("--host", choices=["antigravity", "generic-mcp"], default="antigravity")
    p_setup.add_argument("--scope", choices=["global", "project"], default="global")
    p_setup.add_argument("--project-dir", type=Path, default=None)
    p_setup.add_argument("--probe", action="store_true", help="Run live L3 compatibility probes during setup.")
    p_setup.add_argument("--json", action="store_true", dest="as_json")

    # doctor / discover
    for name, help_text in (
        ("doctor", "Inspect discovered agents, auth state, and L0-L3 probes."),
        ("discover", "List available agents and capabilities."),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--probe", action="store_true")
        p.add_argument("--reset-breaker", default=None)
        p.add_argument("--json", action="store_true", dest="as_json")

    # exec
    p_exec = sub.add_parser("exec", help="Execute a prepared task by task_id.")
    p_exec.add_argument("task_id", help="Prepared task_id (e.g. t-0123456789)")
    p_exec.add_argument("--feedback", default="")

    # status
    p_st = sub.add_parser("status", help="Show runs or task ledger for a run.")
    p_st.add_argument("--run-id", default=None)
    p_st.add_argument("--json", action="store_true", dest="as_json")
    p_st.add_argument("--save-state", metavar="FILE", help="Save a UTF-8 JSON host snapshot, or - for stdin.")
    p_st.add_argument("--project-root", help="Project root required by --save-state.")
    p_st.add_argument("--objective", help="Run objective for --save-state (defaults to snapshot direction).")

    # autonomous DAG runtime (never applies to the main workspace)
    p_run = sub.add_parser("run", help="Execute a validated partition plan without applying it.")
    p_run.add_argument("plan_file", help="PartitionPlan JSON file or oh_bros_prepare_dag receipt (plan_ref).")
    run_wait = p_run.add_mutually_exclusive_group()
    run_wait.add_argument("--wait", dest="wait", action="store_true", default=True, help="Wait for the DAG run to finish (the runtime is synchronous).")
    run_wait.add_argument("--no-wait", dest="wait", action="store_false", help="Rejected: background DAG dispatch is not supported.")
    p_run.add_argument("--max-workers", type=int, default=4, metavar="N")
    p_run.add_argument("--json", action="store_true", dest="as_json")

    p_resume = sub.add_parser("resume", help="Resume a crash-interrupted DAG run without applying it.")
    p_resume.add_argument("run_id", help="Run id with a runtime_state.json checkpoint.")
    resume_wait = p_resume.add_mutually_exclusive_group()
    resume_wait.add_argument("--wait", dest="wait", action="store_true", default=True, help="Wait for the DAG run to finish (the runtime is synchronous).")
    resume_wait.add_argument("--no-wait", dest="wait", action="store_false", help="Rejected: background DAG dispatch is not supported.")
    p_resume.add_argument("--max-workers", type=int, default=4, metavar="N")
    p_resume.add_argument("--json", action="store_true", dest="as_json")
    for command in (p_exec, p_st, p_run, p_resume):
        command.add_argument("--format", choices=["default", "human"], default="default",
                             help="Use human for a concise Chinese summary.")

    p_audit = sub.add_parser("audit", help="Show task metrics and recurring findings from the ledger.")
    p_audit.add_argument("--repo", type=Path, metavar="PATH", help="Limit the report to this repository.")
    p_audit.add_argument("--run", dest="run_id", default=None, help="Include critical path and token KPIs for this run.")
    p_audit.add_argument("--min-occurrences", type=int, default=2, metavar="N", help="Minimum occurrences per alert.")
    p_audit.add_argument("--json", action="store_true", dest="as_json")

    # apply / rollback
    p_app = sub.add_parser("apply", help="Safely apply integrated run changes after user confirmation.")
    p_app.add_argument("run_id")
    p_app.add_argument("--mode", choices=["preview", "branch", "patch", "apply"], default="branch")
    p_app.add_argument("--expected-state-id", help="Integration state ID returned by --mode preview.")
    p_app.add_argument("--expected-spec-digest", help="Spec digest returned by --mode preview.")
    p_app.add_argument("--override-reason", default="", help="Audited reason to waive missing/stale proof or review.")
    p_app.add_argument(
        "--mark-applied",
        action="store_true",
        default=False,
        help="Mark a manually merged run as applied in the ledger without modifying workspace files.",
    )
    p_app.add_argument("--json", action="store_true", dest="as_json")

    p_rb = sub.add_parser("rollback", help="Rollback a previously applied run to its pre-apply snapshot.")
    p_rb.add_argument("run_id")
    p_rb.add_argument("--json", action="store_true", dest="as_json")

    # calibrate
    p_cal = sub.add_parser("calibrate", help="Calibrate an agent's live events and session resume.")
    p_cal.add_argument("agent", choices=["dsh"])
    p_cal.add_argument("--json", action="store_true", dest="as_json")

    # hook
    p_hook = sub.add_parser("hook", help="Internal Antigravity lifecycle hook entrypoint.")
    p_hook.add_argument("event", choices=["session-start", "pre-tool", "post-tool", "pre-invocation", "stop"])

    # clean
    p_clean = sub.add_parser("clean", help="Clean up external worktrees and temporary snapshots.")
    p_clean.add_argument("--project-dir", type=Path, default=None)

    # bench
    from oh_bros.bench_suites import VALID_SUITES  # zero-dependency leaf: never pull `bench`/`mcp_server` into `hook`

    p_bench = sub.add_parser("bench", help="Run offline speed, telemetry, quality, and meta regression benchmarks.")
    p_bench.add_argument(
        "--suite",
        choices=["all", *VALID_SUITES],
        default="all",
        help="Benchmark suite to run (default: all).",
    )
    p_bench.add_argument("--live", action="store_true", help="Run optional live paired flagship benchmark (benchmark1).")
    p_bench.add_argument("--agent", default=None, help="Target agent_id for live benchmark1 runs.")
    p_bench.add_argument("--json", action="store_true", dest="as_json")
    p_bench.add_argument("--output", type=Path, default=None, help="Write JSON report to PATH.")

    # uninstall
    p_un = sub.add_parser("uninstall", help="Remove Oh-Bros plugin, hooks, worktrees, and optional data.")
    p_un.add_argument("--scope", choices=["global", "project", "all"], default="global")
    p_un.add_argument("--project-dir", type=Path, default=None)
    p_un.add_argument("--purge", action="store_true", help="Also remove all data, config, and cache directories.")
    p_un.add_argument("--json", action="store_true", dest="as_json")

    return parser


def _save_status_state(args: argparse.Namespace) -> int:
    blocked = _guard_or_none()
    if blocked is not None:
        return blocked
    if not args.run_id or not (args.project_root or "").strip():
        _cli_error("invalid_arguments", ValueError("--save-state requires --run-id and --project-root"))
        return 1

    import sqlite3

    from pydantic import ValidationError

    from oh_bros.contracts import HostStateSnapshot
    from oh_bros.storage.checkpoint import _reject_json_constant
    from oh_bros.storage.host_state import MAX_HOST_STATE_BYTES, host_state_rel_ref, save_host_state
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.task_ops import _run_prepare_lock

    try:
        run_id = _validate_cli_run_id(args.run_id)
    except ValueError as exc:
        _cli_error("invalid_run_id", exc)
        return 1
    try:
        if args.save_state == "-":
            raw = getattr(sys.stdin, "buffer", sys.stdin).read(MAX_HOST_STATE_BYTES + 1)
            if isinstance(raw, str):
                raw = raw.encode("utf-8")
        else:
            with Path(args.save_state).open("rb") as stream:
                raw = stream.read(MAX_HOST_STATE_BYTES + 1)
        if len(raw) > MAX_HOST_STATE_BYTES:
            raise ValueError(f"host state exceeds {MAX_HOST_STATE_BYTES} bytes")
        snapshot = HostStateSnapshot.model_validate(json.loads(raw.decode("utf-8"), parse_constant=_reject_json_constant))
        if snapshot.run_id != run_id:
            raise ValueError("host state run_id mismatch")
        project_root = str(Path(args.project_root).expanduser().resolve())
        paths = resolve_paths()
        ensure_dirs(paths)
        with _run_prepare_lock(run_id, paths):
            ledger = Ledger(paths.db_path)
            ledger.ensure_run(run_id, project_root, objective=args.objective or snapshot.direction)
            _, digest = save_host_state(paths.runs_dir / run_id, snapshot)
    except ValidationError as exc:
        _cli_error("invalid_host_state", ValueError(exc.errors(include_input=False)[0]["msg"]))
        return 1
    except (ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
        _cli_error("invalid_host_state", exc)
        return 1
    print(json.dumps({
        "ok": True, "run_id": run_id, "host_state_ref": host_state_rel_ref(run_id), "sha256": digest,
        "version": snapshot.version, "round": snapshot.round, "max_rounds": snapshot.max_rounds,
        "status": snapshot.status,
    }))
    return 0


def _human_run_summary(
    run_id: str, ledger: Any, runs_dir: Path, *, state: Any = None,
) -> str:
    from oh_bros.storage.checkpoint import load_runtime_checkpoint_readonly
    from oh_bros.storage.human_view import format_human_summary
    from oh_bros.storage.mission_view import build_human_decisions_projection

    run = ledger.get_run(run_id)
    if run is None and state is None:
        return "未找到该运行记录。"
    run = run or {"run_id": run_id}
    tasks = ledger.list_tasks(run_id)
    run_dir = runs_dir / run_id
    checkpoint = state.model_dump(mode="json") if state is not None else load_runtime_checkpoint_readonly(run_dir)
    # The projection consumes the persisted envelope, while the runtime returns its inner state.
    projection = build_human_decisions_projection(
        run=run, tasks=tasks, runtime_checkpoint={"state": checkpoint} if state is not None else checkpoint,
    )
    return format_human_summary(
        run=run, tasks=tasks, pending_decisions=projection["pending_human_decisions"],
        runtime_checkpoint=checkpoint, next_step=state.next_step if state is not None else None,
        mission_ref=str(run_dir / "MISSION.md"),
    )


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    args = build_parser().parse_args(argv)

    if args.command == "hook":
        from oh_bros.hooks_cmd import run_hook

        return run_hook(args.event)

    if args.command == "setup":
        from oh_bros.setup_cmd import run_setup

        res = run_setup(
            host=args.host,
            scope=args.scope,
            project_dir=args.project_dir,
            probe=args.probe,
        )
        if args.as_json:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        else:
            if res.get("plugin_dir"):
                print(f"Installed Oh-Bros plugin -> {res['plugin_dir']}")
            elif res.get("generic_mcp_config"):
                print("Add this to your MCP host config:")
                print(json.dumps(res["generic_mcp_config"], indent=2, ensure_ascii=False))
            print("")
            _print_doctor_table(res["doctor"])
        return 0

    if args.command in ("doctor", "discover"):
        from oh_bros.setup_cmd import run_doctor

        res = run_doctor(probe=args.probe, reset_breaker=args.reset_breaker)
        if args.as_json:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        else:
            _print_doctor_table(res)
        return 0

    if args.command in ("exec", "apply", "rollback", "run", "resume"):
        # Worker processes must never dispatch / apply / roll back Oh-Bros runs (checked BEFORE any side effect).
        blocked = _guard_or_none(task_id=getattr(args, "task_id", None))
        if blocked is not None:
            return blocked

    if args.command in ("run", "resume"):
        from oh_bros.runtime import AutonomousDagRuntime
        from oh_bros.storage.sqlite_ledger import Ledger
        from oh_bros.workspace.feature_partitioner import PartitionPlan

        plan: PartitionPlan | None = None
        if args.command == "run":
            try:
                payload, declared_run_ids = _load_plan_document(Path(args.plan_file))
                plan = PartitionPlan.model_validate(payload)
                _validate_cli_run_id(plan.run_id)
                conflicting = sorted({rid for rid in declared_run_ids if rid != plan.run_id})
                if conflicting:
                    raise ValueError(
                        f"conflicting_plan_ref_run_id: wrapper run_id(s) {conflicting!r} do not match "
                        f"plan run_id {plan.run_id!r}."
                    )
            except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
                _cli_error("invalid_plan", exc)
                return 1
        else:
            try:
                _validate_cli_run_id(args.run_id)
            except (ValueError, TypeError) as exc:
                _cli_error("invalid_run_id", exc)
                return 1

        # The Phase 3 DAG runtime is synchronous: `--wait` is the only supported execution mode.
        if not args.wait:
            _cli_error(
                "wait_unsupported",
                RuntimeError("Background DAG dispatch is not supported by the synchronous runtime; omit --no-wait."),
            )
            return 2

        paths = resolve_paths()
        ledger = Ledger(paths.db_path)
        runtime = AutonomousDagRuntime()
        try:
            if args.command == "run":
                assert plan is not None
                state = runtime.run_plan(plan, ledger=ledger, paths=paths, max_workers=args.max_workers)
            else:
                state = runtime.resume_run(args.run_id, ledger=ledger, paths=paths, max_workers=args.max_workers)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError, json.JSONDecodeError) as exc:
            _cli_error("runtime_error", exc)
            return 1
        if args.as_json:
            response = state.model_dump(mode="json")
            response["wait"] = True
            print(json.dumps(response, indent=2, ensure_ascii=False))
        elif args.format == "human":
            run_id = plan.run_id if plan is not None else args.run_id
            print(_human_run_summary(run_id, ledger, paths.runs_dir, state=state))
        else:
            detail = f" ({state.interrupt.reason})" if state.interrupt is not None else ""
            print(
                f"Oh-Bros {args.command}: {state.status}{detail} "
                f"completed={len(state.completed_tasks)} merged={len(state.merged_tasks)} "
                f"batch_verified={state.batch_verified} wall_clock_s={state.wall_clock_s:.3f} wait=True"
            )
        return 0 if state.status == "completed_ready_for_apply" else 1

    if args.command == "exec":
        from oh_bros.storage.sqlite_ledger import ConflictError, LeaseUnavailableError

        try:
            result = execute_task(args.task_id, feedback=args.feedback)
        except LeaseUnavailableError as exc:
            _cli_error("lease_unavailable", exc, task_id=args.task_id, retryable=True)
            return 2
        except ConflictError as exc:
            _cli_error("conflict", exc, task_id=args.task_id)
            return 1
        except KeyError as exc:
            _cli_error("not_found", exc, task_id=args.task_id)
            return 1
        if args.format == "human":
            label = {
                "succeeded": "已完成", "failed": "失败", "interrupted": "已中断",
                "cancelled": "已取消", "needs_decision": "待人工决策",
            }.get(result.state.value, "未完成")
            failure = getattr(getattr(result, "observed", None), "failure_kind", "none")
            reason = {
                "uninstalled": "未安装", "auth_expired": "认证过期", "quota_exhausted": "额度用尽",
                "rate_limited": "请求受限", "sandbox_broken": "沙箱异常", "tool_degraded": "工具降级",
                "permission_blocked": "权限不足", "timeout": "执行超时", "idle_timeout": "空闲超时",
                "lease_timeout": "租约超时", "cancelled": "已取消", "transient_error": "临时错误",
                "crash": "进程崩溃",
            }.get(failure)
            print(f"任务{label}" + (f"（{reason}）" if reason else ""))
        else:
            print(result.digest)
        return 0 if result.state.value == "succeeded" else 1

    if args.command == "audit":
        from oh_bros.audit import compute_audit_report

        report = compute_audit_report(resolve_paths().db_path, repo=args.repo, min_occurrences=args.min_occurrences,
                                      run_id=args.run_id)
        if args.as_json:
            print(json.dumps(report, indent=2, ensure_ascii=False))
        elif not report["ok"]:
            print(f"Audit failed: {report['error']}", file=sys.stderr)
        else:
            print(f"Audit for {report['repo'] or 'all repositories'}")
            if not report["db_exists"]:
                print("No ledger found.")
            for name, value in report["metrics"].items():
                label = name.replace("_", " ").capitalize()
                display = f"{value:.2%}" if isinstance(value, float) else ("-" if value is None else str(value))
                print(f"  {label:<24} {display}")
            if args.run_id is not None:
                path = report["critical_path"]
                tokens = report["token_kpis"]
                wall = path["wall_clock_s"]
                print(f"\nCritical path for {args.run_id}")
                print(f"  Wall clock                {f'{wall:.3f} s' if wall is not None else 'unknown'}")
                for label, key in (("Orchestration", "orchestration_ratio"), ("Queue", "queue_ratio"),
                                   ("Orchestration + queue", "orchestration_plus_queue_ratio")):
                    ratio = path[key]
                    print(f"  {label:<24} {f'{ratio:.2%}' if ratio is not None else 'unknown'}")
                print("Token KPIs")
                print(f"  Verified code deliveries  {tokens['unique_successful_deliveries']}")
                if tokens.get("branch_ready_runs", 0) > 0:
                    print(f"  Branch-ready runs         {tokens['branch_ready_runs']}")
                print(f"  Accepted reports          {tokens['read_only_accepted_reports']}")
                completed = tokens.get("read_only_completed_reports")
                if completed is not None and completed != tokens["read_only_accepted_reports"]:
                    print(f"  Completed reports         {completed}")
                print(f"  Known token lower bound   {tokens['known_lower_bound_tokens']}")
                for label, key in (("Agent-only per delivery", "agent_only_kpi"), ("End-to-end per delivery", "end_to_end_kpi")):
                    value = tokens[key]
                    display = f"{value:.2f}" if value is not None else "unknown"
                    if key == "end_to_end_kpi" and value is None and tokens.get("host_usage_status") == "unavailable":
                        display = "unknown (host usage unavailable)"
                    print(f"  {label:<24} {display}")
            if report["promotion_alerts"]:
                print("\nPromotion alerts (advisory only)")
                print("COUNT  PATTERN  REPOSITORY  SUMMARY")
                for alert in report["promotion_alerts"]:
                    print(
                        f"{alert['occurrences']:>5}  {alert['pattern_key']}  "
                        f"{alert['norm_project_root']}  {alert['summary']}"
                    )
        return 0 if report["ok"] else 1

    if args.command == "status":
        if args.save_state is not None:
            return _save_status_state(args)
        from oh_bros.storage.host_state import _host_state_exists, host_state_rel_ref
        from oh_bros.storage.sqlite_ledger import Ledger

        paths = resolve_paths()
        ledger = Ledger(paths.db_path)
        if args.run_id:
            try:
                run_id = _validate_cli_run_id(args.run_id)
            except ValueError as exc:
                _cli_error("invalid_run_id", exc)
                return 1
        if args.format == "human" and not args.as_json:
            if args.run_id:
                print(_human_run_summary(run_id, ledger, paths.runs_dir))
            else:
                runs = ledger.list_runs(limit=20)
                print("\n".join(f"{row['run_id']}: {row['status']}" for row in runs) or "暂无运行记录。")
            return 0
        if args.run_id:
            try:
                ref = host_state_rel_ref(run_id) if _host_state_exists(paths.runs_dir / run_id) else None
            except OSError as exc:
                _cli_error("invalid_host_state", exc)
                return 1
            data = {
                "host_state_ref": ref,
                "run": ledger.get_run(args.run_id),
                "tasks": ledger.list_tasks(args.run_id),
                "integrations": ledger.list_integrations(args.run_id),
            }
        else:
            data = {"runs": ledger.list_runs(limit=20)}
        print(json.dumps(data, indent=2, ensure_ascii=False))
        return 0

    if args.command in ("apply", "rollback"):
        import sqlite3

        from oh_bros.storage.sqlite_ledger import Ledger
        from oh_bros.workspace import integrator

        paths = resolve_paths()
        preview = args.command == "apply" and args.mode == "preview"
        try:
            if preview:
                # Ledger.__init__ creates/migrates the DB. Even a missing-run preview must be read-only.
                class PreviewLedger(Ledger):
                    def __init__(self, db_path: Path) -> None:
                        self.db_path = db_path

                    def _connect(self) -> sqlite3.Connection:
                        conn = sqlite3.connect(f"{self.db_path.resolve().as_uri()}?mode=ro", uri=True, isolation_level=None)
                        conn.row_factory = sqlite3.Row
                        return conn

                if not paths.db_path.is_file():
                    raise KeyError(f"Run '{args.run_id}' not found")
                res = integrator.preview_apply_run(args.run_id, ledger=PreviewLedger(paths.db_path), paths=paths)
            elif args.command == "rollback":
                res = integrator.rollback_run(args.run_id, ledger=Ledger(paths.db_path), paths=paths)
            else:
                res = integrator.apply_run_to_main(
                    args.run_id, mode=args.mode, ledger=Ledger(paths.db_path), paths=paths,
                    override_reason=args.override_reason, mark_applied=args.mark_applied,
                    expected_state_id=args.expected_state_id, expected_spec_digest=args.expected_spec_digest,
                    require_preview_binding=args.expected_state_id is not None or args.expected_spec_digest is not None,
                )
        except KeyError as exc:
            _cli_error("not_found", exc)
            return 1
        if preview and not args.as_json and res.get("ok"):
            for field in ("state_id", "spec_digest", "workspace_clean", "allowed", "blocking_reasons"):
                print(f"{field}: {res.get(field)}")
            print(f"changed_files: {len(res['changed_files'])}")
            print(f"diff_stat: {res['diff_stat']}")
        else:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res.get("ok") else 1

    if args.command == "calibrate":
        res = _calibrate_dsh()
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res.get("ok") else 1

    if args.command == "clean":
        from oh_bros.setup_cmd import run_clean

        removed = run_clean(project_dir=args.project_dir)
        print(json.dumps({"ok": True, "removed": removed}, ensure_ascii=False))
        return 0

    if args.command == "bench":
        from oh_bros.bench import run_bench

        token = ports.bench_entries.set(_bench_entry_ports())
        try:
            rc, report = run_bench(suite=args.suite, output=args.output, live=args.live, agent=args.agent)
        finally:
            ports.bench_entries.reset(token)
        if args.as_json:
            print(json.dumps(report, indent=2, ensure_ascii=False))
        else:
            status = "PASS" if rc == 0 else "FAIL"
            print(f"Oh-Bros Bench [{args.suite}]: {status}")
            for name, section in report.get("suites", {}).items():
                sec_ok = "PASS" if section.get("ok") else "FAIL"
                print(f"  {name:<12} {sec_ok}")
        return rc

    if args.command == "uninstall":
        from oh_bros.setup_cmd import run_uninstall

        res = run_uninstall(scope=args.scope, project_dir=args.project_dir, purge=args.purge)
        if args.as_json:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        else:
            print("Oh-Bros uninstalled:")
            for item in res["removed"]:
                print(f"  removed: {item}")
            if not res["removed"]:
                print("  (nothing to remove)")
        return 0

    return 1


def _bench_entry_ports() -> ports.BenchEntryPorts:
    from oh_bros import hooks_cmd, mcp_server

    return ports.BenchEntryPorts(
        hooks_cmd.handle_pre_tool, hooks_cmd.handle_post_tool, hooks_cmd.handle_stop,
        mcp_server._compute_ready_tasks, mcp_server.oh_bros_prepare, mcp_server.oh_bros_prepare_dag,
    )


def _serve_bench_request() -> None:
    """One JSON request from a direct benchmark caller, limited to its fixture operations."""
    operation, payload = json.load(sys.stdin.buffer)
    if operation in {"pre_tool", "post_tool", "stop"}:
        from oh_bros import hooks_cmd

        handlers = {"pre_tool": hooks_cmd.handle_pre_tool, "post_tool": hooks_cmd.handle_post_tool,
                    "stop": hooks_cmd.handle_stop}
        result: Any = handlers[operation](payload)
    else:
        from oh_bros.contracts import AgentRecord

        entries = _bench_entry_ports()
        if operation == "ready":
            result = entries.ready(payload)
        elif operation == "measure_prepares":
            from oh_bros.bench import _measure_prepares

            token = ports.bench_entries.set(entries)
            try:
                result = _measure_prepares(Path(payload[0]), AgentRecord.model_validate(payload[1]))
            finally:
                ports.bench_entries.reset(token)
        elif operation == "prepare_dag":
            from unittest.mock import patch
            from oh_bros.discovery.engine import DiscoveryEngine

            with patch.object(DiscoveryEngine, "discover", return_value=[AgentRecord.model_validate(payload[0])]):
                result = entries.prepare_dag(*payload[1])
        else:
            raise ValueError(f"Unknown benchmark operation: {operation}")
    sys.stdout.buffer.write(json.dumps(result).encode("utf-8"))


_REAL_CLI_MAIN = main


def _invoke_replaced_main(argv: list[str]) -> tuple[int, dict[str, Any]] | None:
    if main is _REAL_CLI_MAIN:
        return None
    from contextlib import redirect_stderr, redirect_stdout
    from io import StringIO

    output = StringIO()
    with redirect_stdout(output), redirect_stderr(StringIO()):
        raw_rc = main(argv)
    rc = raw_rc if isinstance(raw_rc, int) and not isinstance(raw_rc, bool) else 1
    try:
        payload = json.loads(output.getvalue())
    except ValueError:
        payload = {}
    return rc, payload if isinstance(payload, dict) else {}


ports.cli_invoke_override = _invoke_replaced_main


if __name__ == "__main__":
    raise SystemExit(main())
