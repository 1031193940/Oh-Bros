"""CLI entrypoint for Oh-Bros (`oh-bros`)."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

from oh_bros import __version__, ports
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.recursion_guard import check_recursion_guard

if TYPE_CHECKING:
    from oh_bros.workspace.feature_partitioner import ModuleSlice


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


def _queue_parser(parser: argparse.ArgumentParser) -> None:
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("add", "enqueue", "list", "status", "edit", "reorder", "top", "hold", "unhold", "unlock",
                 "delete", "config", "pause", "resume", "verify", "merge", "release", "requeue", "watch"):
        operation = commands.add_parser(name, allow_abbrev=False)
        operation.add_argument("--json", action="store_true", dest="as_json")
        if name == "watch":
            continue
        if name in ("add", "enqueue", "list", "status", "config", "pause", "resume"):
            operation.add_argument("--project-root", required=name in ("add", "enqueue"))
        else:
            operation.add_argument("item_id")
        if name in ("add", "enqueue"):
            operation.add_argument("text", nargs="?")
            operation.add_argument("--prompt")
            continue
        if name in ("list", "status"):
            operation.add_argument("--state", "--state-filter", dest="state_filter")
            operation.add_argument("--limit", type=int, default=25)
            operation.add_argument("--cursor")
            continue
        operation.add_argument("--revision", "--expected-revision", dest="expected_revision",
                               type=str if name in ("config", "pause", "resume") else int)
        if name == "edit":
            operation.add_argument("--owner", default="")
            operation.add_argument("--ttl", type=int, default=120)
            operation.add_argument("--prompt", default="")
            operation.add_argument("--action", dest="edit_action", choices=("acquire", "renew", "cancel", "save"),
                                   default="acquire")
        elif name == "reorder":
            operation.add_argument("--before", dest="before_id")
        elif name == "unlock":
            operation.add_argument("--blocker", required=True)
        elif name == "config":
            settings = operation.add_mutually_exclusive_group(required=True)
            settings.add_argument("--max-concurrent", type=int)
            settings.add_argument("--p4-staging-client")
        elif name == "merge":
            operation.add_argument("--changelist")
        elif name == "release":
            operation.add_argument("--confirm", dest="confirm_release", action="store_true",
                                   help="End scope occupancy and cleanup protection without merging.")
        elif name == "requeue":
            operation.add_argument("--owner", default="")
            operation.add_argument("--confirm", dest="confirm_destroy", action="store_true",
                                   help="Destroy the running conversation and isolated work, then enqueue a copy.")


def _queue_command(args: argparse.Namespace) -> int:
    if (blocked := _guard_or_none()) is not None:
        return blocked
    from oh_bros.ui import service

    options = vars(args).copy()
    del options["command"], options["as_json"]
    action = options.pop("action")
    if action in ("list", "status"):
        result = service.queue_snapshot(**options, paths=resolve_paths())
    else:
        if action == "edit":
            action = options.pop("edit_action")
        if action in ("add", "enqueue"):
            text = options.pop("text")
            options["prompt"] = options["prompt"] or text or ""
        result = service.queue_mutate(action, **options, paths=resolve_paths(), source="cli")
    print(json.dumps(result, ensure_ascii=False, indent=None if args.as_json else 2))
    return 0 if result["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="oh-bros", description="Oh-Bros multi-agent orchestration CLI.")
    parser.add_argument("-V", "--version", action="version", version=f"oh-bros {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)
    evidence = sub.add_parser("evidence", help="Read local workspace lines, omitting confirmed intervals.")
    evidence.add_argument("run_id")
    evidence.add_argument("--task", required=True)
    evidence.add_argument("--path", required=True)
    evidence.add_argument("--start", type=int)
    evidence.add_argument("--end", type=int)
    evidence.add_argument("--full", action="store_true", help="Refetch even previously delivered lines.")
    evidence.add_argument("--json", action="store_true", dest="as_json")

    _queue_parser(sub.add_parser("queue", help="Manage the mission queue and isolated delivery."))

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
    p_st.add_argument("--emit-capsule", action="store_true", help="Emit a bounded JSON handoff for --run-id.")
    p_st.add_argument("--code-query", default=None, help="Host-only read-only code index query (q1.<Base64URL> or JSON).")
    p_st.add_argument("--cursor", default=None, help="Signed HMAC keyset pagination cursor for --code-query.")
    p_st.add_argument("--json", action="store_true", dest="as_json")
    p_st.add_argument("--save-state", metavar="FILE", help="Save a UTF-8 JSON host snapshot, or - for stdin.")
    p_st.add_argument("--project-root", help="Project root required by --save-state.")
    p_st.add_argument("--objective", help="Run objective for --save-state (defaults to snapshot direction).")

    integrate = sub.add_parser("integrate", help="Drain integration jobs or reverify an exact tip.")
    integrate.add_argument("run_id")
    mode = integrate.add_mutually_exclusive_group()
    mode.add_argument("--drain", action="store_true")
    mode.add_argument("--reverify", action="store_true")
    integrate.add_argument("--expected-state-id")
    integrate.add_argument("--expected-spec-digest")
    integrate.add_argument("--expected-verify-gen", type=int)
    integrate.add_argument("--expected-intent-revision", type=int)
    integrate.add_argument("--idempotency-key")
    wait = sub.add_parser("wait", help="Take over runnable integration work and await ledger changes.")
    wait.add_argument("run_id")
    wait.add_argument("--after-seq", type=int, required=True)
    wait.add_argument("--job-id")
    wait.add_argument("--until", help="Comma-separated decision_required,verification_done,failed,completed")
    wait.add_argument("--timeout", type=float, default=1800)
    wait.add_argument("--json", action="store_true", dest="as_json")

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

    host_usage = sub.add_parser("host-usage", help="Account for host model calls.")
    sync = host_usage.add_subparsers(required=True).add_parser("sync", help="Import an Antigravity transcript.")
    sync.add_argument("--run-id", required=True)
    sync.add_argument("--conversation", required=True)
    sync.add_argument("--transcript", type=Path, help="Override the default transcript.jsonl path.")
    sync.add_argument("--lifecycle-id")
    sync.add_argument("--phase-id", default="orchestrate")
    sync.add_argument("--after", help="Inclusive ISO timestamp.")
    sync.add_argument("--before", help="Inclusive ISO timestamp.")
    sync.add_argument("--min-step", type=int)
    sync.add_argument("--max-step", type=int)
    sync.add_argument("--attribution", default="transcript_sync")
    sync.add_argument("--json", action="store_true", dest="as_json")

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
    p_cal = sub.add_parser("calibrate", help="Calibrate agent sessions or context budget thresholds.")
    p_cal.add_argument("agent", nargs="?", choices=["dsh"], default=None)
    p_cal.add_argument("--context", action="store_true", help="Read context observations from the ledger.")
    p_cal.add_argument("--db", type=Path, help="Override the context ledger path.")
    p_cal.add_argument("--min-samples", type=int, default=20)
    p_cal.add_argument("--include-attempts", action="store_true", help="Include historical telemetry attempts.")
    p_cal.add_argument("--replay-windows", action="store_true", help="Recompute missing windows from preferences.")
    p_cal.add_argument("--json", action="store_true", dest="as_json")

    # hook
    p_hook = sub.add_parser("hook", help="Internal Antigravity lifecycle hook entrypoint.")
    p_hook.add_argument("event", choices=["session-start", "pre-tool", "post-tool", "pre-invocation", "stop"])

    # clean
    p_clean = sub.add_parser("clean", help="Clean up external worktrees and temporary snapshots.")
    p_clean.add_argument("--project-dir", type=Path, default=None)

    # bench
    from oh_bros.bench_suites import VALID_SUITES  # zero-dependency leaf: never pull `bench`/`mcp_server` into `hook`

    p_bench = sub.add_parser("bench", help="Run regression benchmarks including offline lifecycle fault checks.")
    p_bench.add_argument(
        "--suite",
        choices=["all", *VALID_SUITES],
        default="all",
        help="Benchmark suite to run (default: all).",
    )
    p_bench.add_argument("--live", action="store_true", help="Enable live benchmark1 or an explicit governance manifest.")
    p_bench.add_argument("--governance-manifest", type=Path, help="Run registered paired trials (requires --live).")
    p_bench.add_argument("--governance-evidence", type=Path, help="Re-evaluate paired evidence offline.")
    p_bench.add_argument("--target-arm", choices=["B", "C", "D", "E"], default="E")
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
    from oh_bros.workspace.project_root import resolve_logical_workspace_root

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
            ledger.ensure_run(
                run_id, project_root, objective=args.objective or snapshot.direction,
                logical_workspace_root=resolve_logical_workspace_root(project_root),
            )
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


def _wait_for_integration(args: argparse.Namespace, ledger: Any, paths: Any) -> int:
    import math
    import sqlite3
    import time
    from contextlib import closing
    from datetime import datetime

    from oh_bros.execution.integration_jobs import drain_integration_jobs
    from oh_bros.workspace.integrator import _wait_deadline

    conditions = {"decision_required", "verification_done", "failed", "completed"}
    until = set(args.until.split(",")) if args.until is not None else conditions
    if (until - conditions or not 0 <= args.after_seq < 2**63 or not math.isfinite(args.timeout) or args.timeout < 0):
        raise ValueError("Invalid wait condition, cursor or timeout")
    rid, deadline, delay = args.run_id, time.monotonic() + args.timeout, 0.05
    marker = paths.data_dir / "runtime/integration.wake"
    with closing(ledger._connect()) as conn:
        def hint() -> tuple[int, int]:
            try:
                stamp = marker.stat().st_mtime_ns
            except OSError:
                stamp = 0
            return stamp, conn.execute("PRAGMA data_version").fetchone()[0]

        while True:
            before = hint()
            conn.execute("BEGIN")
            run = conn.execute("SELECT status,applied_state FROM runs WHERE run_id=?", (rid,)).fetchone()
            job = conn.execute("""SELECT job_id,state,lease_until FROM integration_jobs WHERE run_id=?
                AND (? IS NULL OR job_id=?) ORDER BY rowid DESC LIMIT 1""", (rid, args.job_id, args.job_id)).fetchone()
            if not run or (args.job_id is not None and not job):
                raise ValueError("Unknown run or job")
            states = {r[0] for r in conn.execute("SELECT DISTINCT state FROM tasks WHERE run_id=?", (rid,))}
            events = conn.execute("""SELECT seq,entity_kind,entity_id,change_kind,revision,attempt FROM context_changes
                WHERE run_id=? AND seq>? ORDER BY seq LIMIT 32""", (rid, args.after_seq)).fetchall()
            conn.commit()
            state = job["state"] if job else run["status"]
            terminal = job and state in ("passed", "failed", "stale", "cancelled")
            remaining = deadline - time.monotonic()
            lease = datetime.fromisoformat(job["lease_until"]).timestamp() - time.time() if job and job["lease_until"] else 0
            if job and not terminal and lease <= 0 and remaining > 0:
                token = _wait_deadline.set(deadline)
                try:
                    drain_integration_jobs(rid, ledger=ledger, paths=paths)
                except (TimeoutError, sqlite3.OperationalError) as exc:
                    if not isinstance(exc, TimeoutError) and exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                        raise
                finally:
                    _wait_deadline.reset(token)
                continue
            reason = ""
            if terminal and (args.job_id or "verification_done" in until or (state != "passed" and "failed" in until)):
                reason = "verification_done" if state == "passed" else "failed"
            elif not args.job_id:
                if "failed" in until and (run["status"] in ("cancelled", "failed") or states & {"failed", "interrupted"}):
                    reason = "failed"
                elif "decision_required" in until and states & {"succeeded", "needs_decision"}:
                    reason = "decision_required"
                elif "completed" in until and (run["status"] in ("completed", "completed_ready_for_apply")
                                               or run["applied_state"] == "applied"):
                    reason = "completed"
            if reason or remaining <= 0 or (events and not args.job_id and args.until is None):
                page: dict[str, Any] = dict(run_id=rid, job_id=job["job_id"] if job else None, state=state,
                    reason=reason or ("timeout" if remaining <= 0 else "events"), verification_passed=state == "passed" if terminal else None,
                    after_seq=args.after_seq, events=[])
                for event in events:
                    item = dict(event)
                    if len(json.dumps(item)) > 1024:
                        item = dict(seq=event["seq"], truncated=True)
                    candidate = dict(page, after_seq=event["seq"], events=[*page["events"], item])
                    if len(json.dumps(candidate)) > 2046:
                        break
                    page = candidate
                print(json.dumps(page))
                return int(page["reason"] in ("failed", "timeout"))
            if hint() == before:
                time.sleep(min(delay, max(0, deadline - time.monotonic()), lease if lease > 0 else delay))
            delay = min(1.0, delay * 2) if hint() == before else 0.05


def _evidence_command_isolated(args: argparse.Namespace, state_path_raw: str) -> int:
    """Zero-SQLite, zero-OH_BROS_DATA_DIR `oh-bros evidence` backed by isolated temp-root `state.json`."""
    from oh_bros.check_rules import path_matches_any
    from oh_bros.storage.evidence_state import (
        EvidenceReadV2,
        load_evidence_state_safe,
    )
    from oh_bros.workspace.context_pack import DeliveredInterval, read_evidence_interval
    from oh_bros.workspace.safe_io import read_file_stable_dual_digest, validate_index_rel_path

    root = Path.cwd()
    outcome = validate_index_rel_path(args.path)
    if outcome.isolated_backslash:
        # POSIX literal backslash filenames are isolated and NEVER omitted under S8-A.
        raw_path = root / args.path
        raw_bytes = raw_path.read_bytes() if raw_path.is_file() else b""
        text = raw_bytes.decode("utf-8", errors="replace")
        ev = EvidenceReadV2(
            round_id=None,
            rel_path=str(args.path),
            requested_range=[args.start, args.end],
            file_sha256="",
            rendered_sha256="",
            delivered_mode="full" if text else "empty",
            text=text,
            bypass_reason="posix_literal_backslash_isolated",
        )
        out = (ev.to_json() + "\n") if args.as_json else text
        sys.stdout.write(out)
        return 0
    if not outcome.allowed or outcome.rel_path is None:
        raise ValueError("Invalid evidence path")
    rel = outcome.rel_path

    state = load_evidence_state_safe(state_path_raw)
    active = False
    snapshot_seq: int | None = None
    round_id: str | None = None
    bypass_reason: str | None = None
    prior: list[DeliveredInterval] = []

    if state is not None:
        if state.get("run_id") == args.run_id and state.get("task_id") == args.task:
            snapshot_seq = int(state["snapshot_seq"])
            round_id = str(state.get("round_id") or "")
            protected_rules = [str(p) for p in state.get("protected_rules", []) if isinstance(p, str)]
            if protected_rules and path_matches_any(rel, protected_rules):
                bypass_reason = "protected_rule"
            else:
                active = True
                for item in state.get("confirmed_intervals", []):
                    if not isinstance(item, dict) or item.get("rel_path") != rel:
                        continue
                    try:
                        prior.append(
                            DeliveredInterval(
                                rel_path=rel,
                                start_line=int(item["start_line"]),
                                end_line=int(item["end_line"]),
                                content_sha256=str(item["content_sha256"]),
                                ref=str(item["ref"]),
                            )
                        )
                    except (KeyError, ValueError, TypeError):
                        continue

    stable = read_file_stable_dual_digest(root, root.resolve(), rel, require_single_link=False)
    file_sha = stable.raw_sha256 if (stable is not None and not stable.unstable_source) else ""
    ren_sha = stable.rendered_sha256 if (stable is not None and not stable.unstable_source) else ""
    if stable is None or stable.unstable_source:
        active = False

    result = read_evidence_interval(
        root,
        rel,
        delivered_manifest=prior if active else [],
        start_line=args.start,
        end_line=args.end,
        force_full=args.full,
        transport_confirmed=active,
        bypass_reason=bypass_reason,
    )
    # Re-check `state.json` snapshot_seq & revocation AFTER reading to catch mid-read revocation/compaction.
    if result.omitted:
        post_state = load_evidence_state_safe(state_path_raw)
        if post_state is None or int(post_state.get("snapshot_seq", -1)) != snapshot_seq:
            active = False
            result = read_evidence_interval(
                root, rel, delivered_manifest=[], start_line=args.start, end_line=args.end, force_full=True
            )

    delivered_mode = "empty" if (not result.delivered_manifest and not result.omitted) else (
        "omitted" if result.omitted and not result.delivered_manifest else "full"
    )
    ev2 = EvidenceReadV2(
        round_id=round_id if active else None,
        rel_path=rel,
        requested_range=[args.start, args.end],
        file_sha256=file_sha,
        rendered_sha256=ren_sha,
        delivered_mode=delivered_mode,
        delivered_manifest=[d.model_dump() for d in result.delivered_manifest],
        omitted_intervals=[d.model_dump() for d in result.omitted],
        text=result.text,
        bypass_reason=bypass_reason,
        snapshot_seq=snapshot_seq if active else None,
    )
    if args.as_json:
        output = ev2.to_json() + "\n"
    else:
        output = "".join(
            f"[already delivered {d.rel_path}:{d.start_line}-{d.end_line} {d.ref}]\n" for d in result.omitted
        ) + result.text
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(newline="")
    sys.stdout.write(output)
    return 0


def _evidence_command(args: argparse.Namespace) -> int:
    from oh_bros.storage.evidence_state import EVIDENCE_STATE_ENV

    isolated_state_path = os.environ.get(EVIDENCE_STATE_ENV, "").strip()
    if isolated_state_path:
        return _evidence_command_isolated(args, isolated_state_path)
    token = os.environ.get("OH_BROS_EVIDENCE_ROUND", "").strip()
    if not token:
        raise ValueError("evidence_round_token_required")

    import hashlib

    from oh_bros.contracts import TaskBrief
    from oh_bros.quality.report_parser import evidence_bypass_reason
    from oh_bros.storage.host_context import evidence_tree_key, get_run_checkpoint_epoch
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.workspace.context_pack import DeliveredInterval, _normalize_rel, read_evidence_interval

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run = _validate_cli_run_id(args.run_id)
    task = ledger.get_task(args.task)
    root = Path.cwd()
    if (not task or task["run_id"] != run or task["state"] != "running" or not task["worktree_path"]
            or Path(task["worktree_path"]).resolve(strict=True) != root.resolve()):
        raise ValueError("Expected the active task's workspace")
    brief = TaskBrief.model_validate_json(task["brief_json"])
    rel = _normalize_rel(args.path)
    if not rel or Path(args.path).anchor:
        raise ValueError("Invalid evidence path")
    checkpoint = get_run_checkpoint_epoch(paths, run)
    rows = [r for r in ledger.list_evidence_deliveries(run, task_id=args.task) if r["attempt"] == task["attempt"]]
    scope = next((r for r in reversed(rows) if r["strategy"] == "context"), None)
    context = json.loads(scope["metadata_json"]) if scope else {}
    active = bool(checkpoint >= 0 and scope and context.get("round") == token and scope["delivered_mode"] == "active"
                  and scope["source_digest"] == evidence_tree_key(root))
    reason = evidence_bypass_reason(brief, rel, context.get("protected", []))
    prior: list[DeliveredInterval] = []
    last_digest = None
    if active and scope and not reason:
        for row in reversed(rows):
            if row["id"] <= scope["id"]:
                break
            meta = json.loads(row["metadata_json"])
            if row["rel_path"] != rel or meta.get("round") != token or meta.get("cursor") != scope["id"]:
                continue
            if last_digest is None:
                last_digest = row["source_digest"]
            if (row["session_key"] != scope["session_key"] or row["counter_epoch"] != scope["counter_epoch"]
                    or meta.get("checkpoint") != checkpoint or row["source_digest"] != last_digest):
                break
            if row["transport_confirmed"] and row["delivered_mode"] == "full" and not meta.get("bypass_reason"):
                prior.append(DeliveredInterval(rel_path=rel, content_sha256=row["source_digest"],
                    start_line=row["start_line"], end_line=row["end_line"], ref=meta["ref"]))
    result = read_evidence_interval(root, args.path, delivered_manifest=prior, start_line=args.start, end_line=args.end,
                                    force_full=args.full, transport_confirmed=active, bypass_reason=reason)
    if result.omitted:
        # A compaction fence may have advanced while a large file was being read.
        current = next((r for r in reversed(ledger.list_evidence_deliveries(run, task_id=args.task))
                        if r["strategy"] == "context"), None)
        if current != scope or get_run_checkpoint_epoch(paths, run) != checkpoint:
            active = False
            result = read_evidence_interval(root, args.path, delivered_manifest=[], start_line=args.start, end_line=args.end)
    if args.as_json:
        output = result.model_dump_json() + "\n"
    else:
        output = "".join(f"[already delivered {d.rel_path}:{d.start_line}-{d.end_line} {d.ref}]\n"
                         for d in result.omitted) + result.text
    metadata = dict(round=token if active else None, cursor=scope["id"] if active and scope else None,
                    checkpoint=checkpoint, bypass_reason=reason,
                    output_sha256=hashlib.sha256(output.replace("\r\n", "\n").encode()).hexdigest(),
                    requested=[args.start, args.end], force_full=args.full)
    intervals: list[DeliveredInterval | None] = [*result.delivered_manifest, *result.omitted]
    if not intervals:
        intervals.append(None)
    for item in intervals:
        ledger.record_evidence_delivery(run_id=run, task_id=args.task, attempt=task["attempt"], role=brief.role.value,
            session_key=scope["session_key"] if active and scope else "unconfirmed",
            counter_epoch=scope["counter_epoch"] if active and scope else 0, strategy="S8-A",
            source_digest=item.content_sha256 if item else "", rel_path=rel,
            start_line=item.start_line if item else None, end_line=item.end_line if item else None,
            delivered_mode="empty" if not item else "omitted" if item in result.omitted else "full",
            metadata={**metadata, "ref": item.ref if item else None})
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(newline="")  # Preserve source CRLF on Windows.
    sys.stdout.write(output)
    return 0


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    args = build_parser().parse_args(argv)

    if args.command == "evidence":
        import sqlite3

        try:
            return _evidence_command(args)
        except (ValueError, OSError, sqlite3.Error) as exc:
            _cli_error("evidence", exc, task_id=args.task)
            return 2

    if args.command == "queue":
        return _queue_command(args)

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

    if args.command in ("exec", "apply", "rollback", "run", "resume", "integrate", "wait", "host-usage"):
        # Worker processes must never dispatch / apply / roll back Oh-Bros runs (checked BEFORE any side effect).
        blocked = _guard_or_none(task_id=getattr(args, "task_id", None))
        if blocked is not None:
            return blocked

    if args.command == "host-usage":
        import sqlite3

        from oh_bros.contracts import load_perf_rollout_config
        from oh_bros.host_usage import sync_antigravity_transcript_usage
        from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

        try:
            paths = resolve_paths()
            usage = sync_antigravity_transcript_usage(
                Ledger(paths.db_path), run_id=args.run_id, conversation_id=args.conversation,
                transcript_path=args.transcript, lifecycle_id=args.lifecycle_id, phase_id=args.phase_id,
                after=args.after, before=args.before, min_step=args.min_step, max_step=args.max_step,
                attribution=args.attribution, record_v2=load_perf_rollout_config(paths).usage_v2,
            )
        except (ConflictError, ValueError, OSError, sqlite3.Error) as exc:
            _cli_error("host-usage", exc)
            return 2
        if args.as_json:
            print(json.dumps(usage, ensure_ascii=False))
        else:
            print(f"{args.run_id}: {usage['recorded_host_usage']} host calls, {usage['recorded_usage_events']} new "
                  f"usage events, {usage['skipped_conflicts']} conflicts, {usage['skipped_incomplete']} incomplete.")
        return 0

    # Phase 2 R2-03 / S2-15: Host-only read-only code-index query MUST validate mutual exclusion,
    # strict worktree denial (ignoring OH_BROS_ALLOW_WORKTREE_HOST=1), and cross-process query_auth
    # BEFORE any `Ledger` import or initialization.
    if args.command == "status" and (args.code_query is not None or args.cursor is not None):
        from oh_bros.recursion_guard import check_code_query_host_guard
        from oh_bros.storage.code_index import (
            decode_code_query_token,
            query_sealed_snapshot,
            verify_query_auth,
        )

        try:
            if args.emit_capsule or args.save_state:
                raise ValueError("--code-query cannot be combined with --emit-capsule or --save-state")
            if not args.code_query:
                raise ValueError("--cursor requires --code-query")
            guard_err = check_code_query_host_guard(args.project_root)
            if guard_err:
                raise PermissionError(guard_err)
            rid = _validate_cli_run_id(args.run_id)
            query = decode_code_query_token(args.code_query)
            paths = resolve_paths()
            run_dir = paths.runs_dir / rid
            expected_root = Path(args.project_root) if args.project_root else None
            auth = verify_query_auth(paths, run_dir, run_id=rid, expected_root=expected_root)
            auth_tree_key = str(auth.get("tree_key") or "").strip()
            if not auth_tree_key:
                raise PermissionError("code_query_auth_tree_key_missing")
            target_root = Path(auth["project_root"])
            guard_target_err = check_code_query_host_guard(target_root)
            if guard_target_err:
                raise PermissionError(guard_target_err)
            result = query_sealed_snapshot(
                paths,
                target_root,
                query,
                cursor_token=args.cursor,
                policy_digest=str(auth.get("policy_digest") or ""),
                expected_tree_key=auth_tree_key,
            )
            # Re-verify cross-process authorization after query (detect revocation/rotation).
            verify_query_auth(
                paths,
                run_dir,
                run_id=rid,
                expected_root=target_root,
                expected_tree_key=auth_tree_key,
                expected_policy_digest=str(auth.get("policy_digest") or ""),
            )
            print(json.dumps(result, ensure_ascii=False))
            return 0 if result.get("ok") else 1
        except (ValueError, PermissionError, FileNotFoundError, OSError) as exc:
            err_payload = {"ok": False, "error": str(exc)}
            if args.as_json:
                print(json.dumps(err_payload, ensure_ascii=False))
            else:
                _cli_error("status --code-query", exc)
            return 2 if isinstance(exc, ValueError) else 1

    if args.command in ("integrate", "wait") or (args.command == "status" and args.emit_capsule):
        import sqlite3
        from dataclasses import asdict

        from oh_bros.storage.sqlite_ledger import Ledger

        try:
            rid = _validate_cli_run_id(args.run_id)
            paths = resolve_paths()
            ledger = Ledger(paths.db_path)
            if args.command == "status":
                from oh_bros.storage.host_context import build_host_capsule
                from oh_bros.workspace import integrator  # Register the live release gate.

                print(json.dumps(build_host_capsule(rid, ledger=ledger, paths=paths)))
                return 0
            if args.command == "wait":
                return _wait_for_integration(args, ledger, paths)
            from oh_bros.execution.integration_jobs import drain_integration_jobs
            from oh_bros.workspace.integrator import reverify_integration

            if not ledger.get_run(rid):
                raise ValueError("Unknown run")
            if not args.reverify:
                return drain_integration_jobs(rid, ledger=ledger, paths=paths)
            if not (args.expected_state_id and args.expected_spec_digest and args.idempotency_key and args.expected_verify_gen is not None):
                raise ValueError("--reverify requires --expected-state-id --expected-spec-digest --expected-verify-gen --idempotency-key")
            outcome = reverify_integration(rid, args.expected_state_id, args.expected_spec_digest,
                                          args.expected_verify_gen, args.idempotency_key, ledger=ledger, paths=paths,
                                          expected_intent_revision=args.expected_intent_revision)
            print(json.dumps(asdict(outcome)))
            return int(not outcome.verification_passed)
        except (ValueError, KeyError, RuntimeError, OSError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
            _cli_error(args.command, exc)
            return 1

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
        if bool(args.agent) == args.context:
            print("calibrate requires exactly one of dsh or --context", file=sys.stderr)
            return 2
        if args.context:
            from oh_bros.bench import calibrate_context_budget_thresholds
            from oh_bros.contracts import load_context_budget_config_with_diagnostics

            if args.min_samples < 1:
                print("--min-samples must be positive", file=sys.stderr)
                return 2
            paths = resolve_paths()
            cfg, warning = load_context_budget_config_with_diagnostics(paths)
            report = calibrate_context_budget_thresholds(
                args.db or paths.db_path, min_samples_per_adapter=args.min_samples, include_diagnostics=True,
                include_attempt_history=args.include_attempts, context_policy=cfg if args.replay_windows else None,
                replay_windows=args.replay_windows,
            )
            if warning:
                report["config_warning"] = warning
            if args.as_json:
                print(json.dumps(report, indent=2, ensure_ascii=False))
            else:
                if warning:
                    print(warning, file=sys.stderr)
                print(f"Context calibration ({report['recommended_default_mode']}), {report['total_observations']} observations")
                if report.get("error") or report.get("note"):
                    print(report.get("error") or report.get("note"))
                for agent, buckets in report["adapters"].items():
                    for confidence, bucket in buckets.items():
                        print(f"  {agent} {confidence}  n={bucket['sample_count']}  {bucket['reason']}")
            return 0 if report["ok"] else 1
        res = _calibrate_dsh()
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0 if res.get("ok") else 1

    if args.command == "clean":
        from oh_bros.setup_cmd import run_clean

        removed = run_clean(project_dir=args.project_dir)
        print(json.dumps({"ok": True, "removed": removed}, ensure_ascii=False))
        return 0

    if args.command == "bench":
        if args.governance_manifest or args.governance_evidence:
            return _governance_bench(args)

        from oh_bros.bench import run_bench

        token = ports.bench_entries.set(_bench_entry_ports()) if args.suite != "benchmark_lifecycle" else None
        try:
            rc, report = run_bench(suite=args.suite, output=args.output, live=args.live, agent=args.agent)
        finally:
            if token is not None:
                ports.bench_entries.reset(token)
        if args.as_json:
            print(json.dumps(report, indent=2, ensure_ascii=False))
        else:
            status = "PASS" if rc == 0 else "FAIL"
            print(f"Oh-Bros Bench [{args.suite}]: {status}")
            for name, section in report.get("suites", {}).items():
                sec_ok = "PASS" if section.get("ok") else "FAIL"
                print(f"  {name:<12} {sec_ok}")
                if name == "benchmark_lifecycle":
                    print(f"    Performance certification: {section['status']}")
        return rc

    if args.command == "uninstall":
        from oh_bros.setup_cmd import run_uninstall

        res = run_uninstall(scope=args.scope, project_dir=args.project_dir, purge=args.purge)
        ok = bool(res.get("ok", True))
        if args.as_json:
            print(json.dumps(res, indent=2, ensure_ascii=False))
        else:
            print("Oh-Bros uninstalled:" if ok else "Oh-Bros uninstall incomplete:")
            for item in res.get("removed", []):
                print(f"  removed: {item}")
            for item in res.get("pending", []):
                print(f"  pending: {item}")
            for err in res.get("errors", []):
                print(f"  error: {err}")
            if not res.get("removed") and not res.get("pending") and not res.get("errors"):
                print("  (nothing to remove)")
        return 0 if ok else 1

    return 1


def _governance_driver(arm: str | None) -> list[str]:
    entry = "_governance_warmup" if arm is None else "_governance_trial"
    script = (
        "import os, sys; sys.dont_write_bytecode = True; "
        "sys.path.insert(0, os.path.join(os.getcwd(), 'src'))\n"
        "if not os.path.isfile(os.path.join(sys.path[0], 'oh_bros', '__init__.py')): "
        "raise ImportError('missing isolated oh_bros package')\n"
        f"from oh_bros.cli import {entry}; {entry}()"
    )
    return [sys.executable, "-I", "-c", script] + ([] if arm is None else [arm])


def _governance_fixture(task: dict[str, Any]) -> ModuleSlice:
    import oh_bros
    from oh_bros import bench
    from oh_bros.workspace.feature_partitioner import ModuleSlice

    repo = Path.cwd()
    if not oh_bros.__file__ or not Path(oh_bros.__file__).resolve().is_relative_to(repo / "src" / "oh_bros"):
        raise ValueError("oh_bros must be imported from the isolated clone")
    if bench._run_git(repo, "rev-parse", "HEAD").stdout.strip() != task["source_commit"]:
        raise ValueError("source_commit does not match isolated HEAD")
    if bench._run_git(repo, "status", "--porcelain").stdout:
        raise ValueError("dirty governance workspace")
    fixture_id = _validate_cli_run_id(task["fixture_id"])
    fixture = ModuleSlice.model_validate_json(
        bench._run_git(repo, "show", f"HEAD:fixtures/governance/{fixture_id}.json").stdout
    )
    if (fixture.access.value == "write") != (task["kind"] == "code"):
        raise ValueError("fixture access differs from registration")
    return fixture


def _governance_warmup() -> None:
    from oh_bros.contracts import TaskBrief
    from oh_bros.quality.verifier import merge_effective_checks
    from oh_bros.storage.artifacts import write_text_atomic
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.workspace.context_pack import build_context_pack
    from oh_bros.workspace.project_contract import load_project_contract

    task = json.load(sys.stdin)
    fixture = _governance_fixture(task)
    repo = Path.cwd()
    paths = resolve_paths()
    ensure_dirs(paths)
    Ledger(paths.db_path)
    brief = TaskBrief.model_validate(fixture.model_dump(exclude_none=True))
    contract = load_project_contract(repo)
    checks, _ = merge_effective_checks(
        brief.acceptance_criteria, contract, scope_paths=brief.write_scope, include_project_checks=task["kind"] == "code",
    )
    pack = build_context_pack(
        work_dir=repo, project_root=repo, base_commit=task["source_commit"], brief=brief,
        contract=contract, all_checks=checks, cache_dir=paths.cache_dir / "context_packs", assume_clean=True,
    )
    write_text_atomic(paths.cache_dir / "warm_stratum_receipt.json", json.dumps({
        "pair_id": task["pair_id"], "source_commit": task["source_commit"], "cache_dir": str(paths.cache_dir),
        "pack_id": pack.pack_id, "warmed": True,
    }))


def _governance_trial() -> None:
    """Internal subprocess entry. Only the committed fixture defines the scope and acceptance checks."""
    import time
    from contextlib import suppress

    task = json.load(sys.stdin)
    fixture = _governance_fixture(task)
    from oh_bros import bench, mcp_server
    from oh_bros.audit import compute_run_token_kpis
    from oh_bros.runner import _extract_context_peak_usage
    from oh_bros.runtime import AutonomousDagRuntime
    from oh_bros.storage.host_context import get_host_projection_bytes
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.workspace.feature_partitioner import validate_and_partition_feature

    spec = bench.arm_runtime_spec(sys.argv[1])
    repo = Path.cwd()
    run_id, unit = task["pair_id"], task["delivery_unit_id"]
    plan = validate_and_partition_feature(
        run_id=run_id, project_root=str(repo), objective=fixture.goal, slices=[fixture],
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    started = time.perf_counter()
    prepared = json.loads(mcp_server.oh_bros_prepare(
        run_id=run_id, request_id=fixture.slice_id, project_root=str(repo),
        agent=task["agent_id"], model=task["model"],
        **fixture.model_dump(mode="json", exclude={"slice_id"}, exclude_none=True),
    ))
    if not prepared.get("ok"):
        raise ValueError("governance fixture preparation failed")
    first = json.loads(mcp_server.oh_bros_status(run_id, view=spec["host_view"]))
    AutonomousDagRuntime().run_plan(plan, ledger=ledger, paths=paths, max_workers=1)
    mcp_server.oh_bros_status(run_id, view=spec["host_view"], cursor=first.get("cursor"))
    row = ledger.get_task(prepared["task_id"]) or {}
    mcp_server.oh_bros_artifact(
        f"{run_id}/tasks/{prepared['task_id']}/a{row['attempt']}/report.md", view=spec["artifact_view"],
    )
    if task["kind"] == "code":
        attempt = bench.observe_paired_apply(run_id, unit, ledger=ledger, paths=paths)
    else:
        attempt = {"delivery_unit_id": unit, "access": "read_only", "report_state": row["state"]}
    usage = compute_run_token_kpis(ledger, run_id)
    attempt.update(agent_tokens=usage["agent_only_total_tokens"], host_tokens=usage["host_total_tokens"])
    attempt.update({key: usage[key] for key in (
        "host_usage_count", "host_attribution_complete", "host_usage_status", "host_usage_unattributed_count",
        "host_usage_conflict_count", "host_calls_missing", "rounds_missing_usage",
    ) if key in usage})
    observed = json.loads(row.get("result_json") or "{}").get("observed") or {}
    context = observed.get("context") or {}
    peak_input_tokens = context.get("peak_input_tokens")
    events_ref = observed.get("events_artifact_ref")
    if peak_input_tokens is None and isinstance(events_ref, str) and events_ref:
        transport = (observed.get("phase_timings") or {}).get("agent_transport") or ""
        adapter = (context.get("measurement") or {}).get("adapter_kind") or transport or observed.get("agent_id")
        with suppress(OSError, ValueError):
            peak, _, source, _, _ = _extract_context_peak_usage(
                Path(events_ref), adapter_kind=adapter or task["agent_id"], agent_transport=transport,
            )
            if source in bench._WINDOW_PEAK_SOURCES and type(peak) is int and peak >= 0:
                peak_input_tokens = peak
    # No independent safety audit or usage attribution means no promotion. Never fill missing metrics with zeros.
    print(json.dumps({
        **usage, "attempts": [attempt], "wall_clock_s": time.perf_counter() - started,
        "host_status_bytes": get_host_projection_bytes(paths, run_id).get("status"),
        "peak_input_tokens": peak_input_tokens,
    }))


def _governance_bench(args: argparse.Namespace) -> int:
    import tempfile

    from oh_bros import bench
    from oh_bros.paths import _env_path_unresolved
    from oh_bros.storage.artifacts import write_text_atomic

    manifest_path, evidence_path = args.governance_manifest, args.governance_evidence
    if args.suite != "paired" or (manifest_path and evidence_path):
        print("Use --suite paired with exactly one of --governance-manifest or --governance-evidence", file=sys.stderr)
        return 2
    if manifest_path and not args.live:
        print("--governance-manifest requires explicit --live", file=sys.stderr)
        return 2
    try:
        if args.output and args.output.exists():
            if (not args.output.is_file() or not args.output.stat().st_mode & 0o222
                    or args.output.samefile(manifest_path or evidence_path)):
                raise ValueError("output is read-only, invalid or would overwrite an input")
        if evidence_path:
            report = bench.evaluate_governance_evidence_file(evidence_path, target_arm=args.target_arm)
        else:
            manifest = bench.load_governance_manifest(manifest_path)
            blocked = _guard_or_none()
            if blocked is not None:
                return blocked
            if bench._run_git(Path.cwd(), "rev-parse", "HEAD").stdout.strip() != manifest["source_commit"]:
                raise ValueError("source_commit does not match HEAD")
            # Keep the override lexical so a linked config root cannot disappear during resolution.
            config_dir = _env_path_unresolved("OH_BROS_CONFIG_DIR") or resolve_paths().config_dir
            if bench.compute_config_baseline_sha256(config_dir) != manifest["config_sha256"]:
                _cli_error("governance_bench", ValueError("config_sha256 does not match config baseline"))
                return 2
            with tempfile.TemporaryDirectory(dir=bench._bench_temp_base(), prefix="ctx-") as root:
                report = bench.run_context_governance_ablation(
                    manifest, base_dir=Path(root), source_repo=Path.cwd(), config_baseline_dir=config_dir,
                    driver_factory=_governance_driver, target_arm=args.target_arm,
                    warmup_command=_governance_driver(None),
                )
        payload = json.dumps(report, ensure_ascii=False, allow_nan=False)
        if args.output:
            write_text_atomic(args.output, payload)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        _cli_error("governance_bench", exc)
        return 1
    print(payload)
    return 0 if report["ok"] else 1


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
