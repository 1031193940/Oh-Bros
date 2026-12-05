"""Universal setup, doctor, clean, and uninstall commands (`oh-bros setup|doctor|uninstall|clean`)."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import sys
from importlib import resources
from pathlib import Path
from typing import Any

from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BreakerState, CredentialStatus, ExecutorKind,
    HealthLevel, ModelTier, RiskLevel, TaskBrief, TaskRole,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import APP_NAME, OhBrosPaths, ensure_dirs, resolve_paths, resolve_worktree_root
from oh_bros.routing.policy import load_routing_policy_safe
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger


def _resolve_installed_executables() -> tuple[str, list[str], str, str]:
    """Resolve absolute paths for `(mcp_command, mcp_args, cli_path, python_path)` cleanly across OSes.

    Avoids `uv run` (slow cold start / stdout pollution) and PATH drift.
    Never `.resolve()` `sys.executable`: on POSIX virtualenvs (`bin/python3` is a symlink to
    the base interpreter), dereferencing it leaves the venv and breaks `pyvenv.cfg` imports.
    """
    py_exe = os.path.abspath(sys.executable)
    scripts_dir = Path(py_exe).parent
    mcp_names = ("oh-bros-mcp.exe", "oh-bros-mcp")
    cli_names = ("oh-bros.exe", "oh-bros")

    mcp_exe = next((scripts_dir / n for n in mcp_names if (scripts_dir / n).exists()), None)
    cli_exe = next((scripts_dir / n for n in cli_names if (scripts_dir / n).exists()), None)

    if mcp_exe is None:
        found = shutil.which("oh-bros-mcp")
        mcp_exe = Path(os.path.abspath(found)) if found else None
    if cli_exe is None:
        found = shutil.which("oh-bros")
        cli_exe = Path(os.path.abspath(found)) if found else None

    if mcp_exe:
        mcp_cmd, mcp_args = str(mcp_exe), []
    else:
        mcp_cmd, mcp_args = py_exe, ["-m", "oh_bros.mcp_server"]

    cli_path = str(cli_exe) if cli_exe else py_exe
    return mcp_cmd, mcp_args, cli_path, py_exe


def _copy_plugin_assets(
    dest_dir: Path,
    *,
    mcp_cmd: str,
    mcp_args: list[str],
    cli_path: str,
    py_exe: str,
) -> None:
    """Render bundled plugin assets into `dest_dir` with machine-resolved absolute executables."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    plugin_root = resources.files("oh_bros.assets").joinpath("plugin")

    # Copy static markdown/json/python assets
    for rel in (
        "plugin.json",
        "hook_shim.py",
        "rules/AGENTS.md",
        "skills/orchestrate/SKILL.md",
        "skills/review/SKILL.md",
    ):
        src = plugin_root.joinpath(rel)
        target = dest_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")

    # Render mcp_config.json
    mcp_cfg = {
        "mcpServers": {
            APP_NAME: {
                "command": mcp_cmd,
                "args": mcp_args,
            }
        }
    }
    (dest_dir / "mcp_config.json").write_text(
        json.dumps(mcp_cfg, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    # Prefer a system interpreter so the shim can run during upgrades.
    shim_python = py_exe
    for executable in ("python3", "python"):
        found = shutil.which(executable)
        if found and "windowsapps" not in found.casefold():
            shim_python = found
            break
    shim_args = [shim_python, str((dest_dir / "hook_shim.py").resolve()), cli_path]
    if sys.platform == "win32":
        legacy_shim_cmd = " ".join(f'"{arg}"' for arg in shim_args)
        shim_cmd = f'{legacy_shim_cmd} "{py_exe}"'
    else:
        legacy_shim_cmd = shlex.join(shim_args)
        shim_cmd = shlex.join([*shim_args, py_exe])
    hooks_cfg = {
        "oh-bros-lifecycle": {
            "SessionStart": [
                {
                    "type": "command",
                    "command": f"{legacy_shim_cmd} session-start",
                    "timeout": 10,
                }
            ],
            "PreToolUse": [
                {
                    "matcher": "run_command",
                    "hooks": [
                        {
                            "type": "command",
                            "command": f"{legacy_shim_cmd} pre-tool",
                            "timeout": 5,
                        }
                    ],
                }
            ],
            "PostToolUse": [
                {
                    "matcher": "write_file|edit_file",
                    "hooks": [
                        {
                            "type": "command",
                            "command": f"{shim_cmd} post-tool",
                            "timeout": 5,
                        }
                    ],
                }
            ],
            "PreInvocation": [
                {
                    "type": "command",
                    "command": f"{shim_cmd} pre-invocation",
                    "timeout": 5,
                }
            ],
            "Stop": [
                {
                    "type": "command",
                    "command": f"{legacy_shim_cmd} stop",
                    "timeout": 5,
                }
            ],
        }
    }
    (dest_dir / "hooks.json").write_text(
        json.dumps(hooks_cfg, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


def run_setup(
    *,
    host: str = "antigravity",
    scope: str = "global",
    project_dir: Path | None = None,
    probe: bool = False,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    paths = paths or resolve_paths()
    ensure_dirs(paths)
    mcp_cmd, mcp_args, cli_path, py_exe = _resolve_installed_executables()

    result: dict[str, Any] = {
        "host": host,
        "scope": scope,
        "mcp_command": mcp_cmd,
        "mcp_args": mcp_args,
        "data_dir": str(paths.data_dir),
        "config_dir": str(paths.config_dir),
    }

    if host == "antigravity":
        if scope == "project":
            base = (project_dir or Path.cwd()).resolve()
            plugin_dir = base / ".agents" / "plugins" / APP_NAME
        else:
            plugin_dir = paths.global_plugin_dir
        _copy_plugin_assets(
            plugin_dir,
            mcp_cmd=mcp_cmd,
            mcp_args=mcp_args,
            cli_path=cli_path,
            py_exe=py_exe,
        )
        result["plugin_dir"] = str(plugin_dir)
    elif host == "generic-mcp":
        snippet = {
            "mcpServers": {
                APP_NAME: {
                    "command": mcp_cmd,
                    "args": mcp_args,
                }
            }
        }
        result["generic_mcp_config"] = snippet

    # Run doctor automatically as part of setup
    doctor_res = run_doctor(probe=probe, paths=paths)
    result["doctor"] = doctor_res
    return result


def _agent_is_usable(record: AgentRecord) -> bool:
    return (
        bool(record.selected_binary) and record.health != HealthLevel.ABSENT
        and record.auth_state not in (AuthState.FAILED, AuthState.REQUIRED)
        and not (record.breaker and record.breaker.state == BreakerState.OPEN)
    )


def run_doctor(
    *,
    probe: bool = False,
    reset_breaker: str | None = None,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    paths = paths or resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    engine = DiscoveryEngine(ledger, paths=paths)
    records = engine.discover(mode="probe" if probe else "full", reset_breaker=reset_breaker)
    policy, prefs, policy_err = load_routing_policy_safe(paths)
    disabled_agents = prefs.get("disabled_agents")
    disabled = {str(agent_id) for agent_id in disabled_agents} if isinstance(disabled_agents, list) else set()
    warnings = []
    tiers = tuple(ModelTier)  # Highest first, as displayed by doctor.
    allowed_tiers = tiers[:tiers.index(policy.min_tier) + 1]

    git_bin = shutil.which("git")
    uv_bin = shutil.which("uv")

    items = []
    for r in records:
        if not policy_err and r.agent_id not in disabled and r.executor == ExecutorKind.CLI and _agent_is_usable(r):
            matches = [option for option in r.model_options if option.tier in allowed_tiers]
            if not matches and any(option.tier_src == "inferred" for option in r.model_options):
                warnings.append(f"{r.agent_id}: no models meet min_tier '{policy.min_tier}'. "
                                "Map inferred slugs under model_tiers: in preferences.yaml.")
            if matches and all(option.credential == CredentialStatus.UNKNOWN for option in matches):
                warnings.append(f"{r.agent_id}: all models meeting min_tier '{policy.min_tier}' have "
                                "credential=unknown. Run oh-bros doctor --probe.")
        items.append(
            {
                "agent_id": r.agent_id,
                "family": r.family,
                "executor": r.executor.value,
                "health": r.health.value,
                "auth": r.auth_state.value,
                "version": r.version,
                "binary": r.selected_binary,
                "default_model": r.default_model,
                "models_by_tier": r.models_by_tier,
                "efforts": r.efforts,
                "probes": {
                    k: {
                        "passed": v.passed, "reason": v.reason, "duration_s": v.duration_s,
                        "llm_passed": v.llm_passed, "shell_passed": v.shell_passed,
                        "sandbox_mode": v.sandbox_mode, "remediation": v.remediation,
                    }
                    for k, v in r.mode_probes.items()
                },
                "breaker": r.breaker.model_dump() if r.breaker and r.breaker.state.value != "closed" else None,
                "notes": r.notes,
            }
        )

    if not policy_err and not policy.is_default():
        router = Router(ledger, paths=paths)
        for role in TaskRole:
            access = AccessMode.WRITE if role == TaskRole.IMPLEMENT else AccessMode.READ_ONLY
            brief = TaskBrief(
                goal="doctor check", role=role, risk=RiskLevel.MEDIUM, access=access,
                exclude_families=["google"] if role == TaskRole.VERIFY_REVIEW else [],
            )
            decision = router.route(brief, records)
            if decision.selected_agent is None:
                warnings.append(f"{role.value}: {decision.degraded_reason}")
    return {
        "routing_policy": policy.model_dump(mode="json"),
        "routing_policy_compact": policy.compact_dict(),
        "routing_policy_error": policy_err,
        "policy_warnings": warnings,
        "git": git_bin or "NOT FOUND",
        "uv": uv_bin or "NOT FOUND",
        "data_dir": str(paths.data_dir),
        "config_dir": str(paths.config_dir),
        "agents": items,
    }


def run_clean(*, project_dir: Path | None = None, paths: OhBrosPaths | None = None) -> list[str]:
    """Remove leftover external worktrees/snapshots."""
    paths = paths or resolve_paths()
    removed: list[str] = []
    candidates = {paths.default_worktree_root}
    if project_dir:
        candidates.add(resolve_worktree_root(project_dir, paths=paths))
    for root in candidates:
        if root.exists() and root.is_dir():
            shutil.rmtree(root, ignore_errors=True)
            removed.append(str(root))
    return removed


def run_uninstall(
    *,
    scope: str = "global",
    project_dir: Path | None = None,
    purge: bool = False,
    paths: OhBrosPaths | None = None,
) -> dict[str, Any]:
    """Cleanly remove installed plugin files, worktrees, and (with --purge) all state/config/cache dirs."""
    paths = paths or resolve_paths()
    removed: list[str] = []

    if scope in ("global", "all") and paths.global_plugin_dir.exists():
        shutil.rmtree(paths.global_plugin_dir, ignore_errors=True)
        removed.append(str(paths.global_plugin_dir))

    if scope in ("project", "all"):
        base = (project_dir or Path.cwd()).resolve()
        proj_plugin = base / ".agents" / "plugins" / APP_NAME
        if proj_plugin.exists():
            shutil.rmtree(proj_plugin, ignore_errors=True)
            removed.append(str(proj_plugin))

    removed.extend(run_clean(project_dir=project_dir, paths=paths))

    if purge:
        for d in (paths.data_dir, paths.config_dir, paths.cache_dir):
            if d.exists():
                shutil.rmtree(d, ignore_errors=True)
                removed.append(str(d))
        # Also remove parent ~/.oh-bros folder if empty after purging subdirs
        parent_home = Path.home() / ".oh-bros"
        if parent_home.exists() and not any(parent_home.iterdir()):
            parent_home.rmdir()
            removed.append(str(parent_home))

    return {"ok": True, "removed": removed, "purged": purge}
