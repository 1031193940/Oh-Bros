"""Codex CLI adapter (UTF-8 stdin, JSONL, session resume, Windows sandbox fallback)."""

from __future__ import annotations

import ipaddress
import json
import os
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from oh_bros.adapters.base import (
    AdapterCapabilities, AdapterUsageSemantics, InvocationSpec, NormalizedEvent,
    apply_safe_env_overrides, is_offline_network_policy,
)
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.sandbox_rules import SANDBOX_WORKTREE_UNCONFINED

_TOOL_ITEM_TYPES = ("command_execution", "tool_call", "mcp_tool_call")
_PROXY_ENV_NAMES = frozenset({"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"})
_PROXY_SCHEME_PORTS = {"http": 80, "https": 443}


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _float_or_none(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _env_value(env: Mapping[str, str], name: str) -> str | None:
    """Read an environment entry by name, ignoring key case."""
    wanted = name.upper()
    for key, value in env.items():
        if key.upper() == wanted:
            return value
    return None


def _codex_home(env: Mapping[str, str]) -> Path:
    configured = (_env_value(env, "CODEX_HOME") or "").strip()
    return Path(configured).expanduser() if configured else Path.home() / ".codex"


def _windows_sandbox_is_elevated(codex_home: Path) -> bool:
    try:
        with (codex_home / "config.toml").open("rb") as stream:
            config = tomllib.load(stream)
    except (OSError, ValueError):
        return False
    features = config.get("features")
    if isinstance(features, dict) and features.get("prefer_mxc") is True:
        return False
    windows = config.get("windows")
    if not isinstance(windows, dict):
        return False
    setting = windows.get("sandbox")
    return isinstance(setting, str) and setting.strip().casefold() == "elevated"


def _loopback_proxy_ports(env: Mapping[str, str]) -> set[int]:
    ports: set[int] = set()
    for key, value in env.items():
        if key.upper() not in _PROXY_ENV_NAMES:
            continue
        raw = (value or "").strip()
        if not raw:
            continue
        # Scheme-less proxies such as `127.0.0.1:17890` need the `//` hint so urlsplit treats the host correctly.
        candidate = raw if ("://" in raw or raw.startswith("//")) else f"//{raw}"
        try:
            parsed = urlsplit(candidate)
            host = parsed.hostname
            port = parsed.port
        except ValueError:
            continue
        if port is None:
            port = _PROXY_SCHEME_PORTS.get(parsed.scheme.casefold())
        if not host or port is None or not 0 < port < 65536:
            continue
        normalized = host.casefold()
        is_loopback = normalized == "localhost"
        if not is_loopback:
            try:
                is_loopback = ipaddress.ip_address(normalized).is_loopback
            except ValueError:
                is_loopback = False
        if is_loopback:
            ports.add(port)
    return ports


def _windows_sandbox_drift_reason(codex_home: Path, desired_ports: set[int]) -> str | None:
    marker = codex_home / ".sandbox" / "setup_marker.json"
    try:
        payload = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError, RecursionError):
        return "setup_marker.json is missing or malformed"
    if not isinstance(payload, dict):
        return "setup_marker.json is not a JSON object"
    stored = payload.get("proxy_ports")
    if not isinstance(stored, list) or not all(
        isinstance(port, int) and not isinstance(port, bool) and 0 < port < 65536 for port in stored
    ):
        return "setup_marker.json proxy_ports is missing or malformed"
    if set(stored) != desired_ports:
        return f"loopback proxy ports drifted (marker={sorted(set(stored))}, desired={sorted(desired_ports)})"
    return None


def _env_key(env: Mapping[str, str], name: str) -> str | None:
    wanted = name.upper()
    for key in env:
        if key.upper() == wanted:
            return key
    return None


def _windows_path_entries(path_value: str) -> list[str]:
    entries: list[str] = []
    current: list[str] = []
    in_quotes = False
    for char in path_value:
        if char == '"':
            in_quotes = not in_quotes
            continue
        if char == ";" and not in_quotes:
            item = "".join(current).strip()
            if item:
                entries.append(item)
            current = []
            continue
        current.append(char)
    item = "".join(current).strip()
    if item:
        entries.append(item)
    return entries


def _path_has_windowsapps(value: str | Path) -> bool:
    text = str(value).replace("/", "\\")
    return any(part.casefold() == "windowsapps" for part in text.split("\\"))


def _is_windows_abs_path(raw: str) -> bool:
    text = raw.strip()
    if not text:
        return False
    if Path(text).is_absolute():
        return True
    if len(text) >= 3 and text[0].isalpha() and text[1] == ":" and text[2] in {"\\", "/"}:
        return True
    return text.startswith(("\\\\", "//"))


def _candidate_targets_windowsapps(candidate: Path) -> bool:
    if _path_has_windowsapps(candidate):
        return True
    try:
        resolved = os.path.realpath(candidate)
    except OSError:
        return False
    return _path_has_windowsapps(resolved)


def _is_regular_file(candidate: Path) -> bool:
    try:
        return candidate.is_file()
    except OSError:
        return False


def _windowsapps_alias_present(candidate: Path) -> bool:
    try:
        present = os.path.lexists(candidate)
    except OSError:
        return False
    if not present:
        return False
    try:
        return not candidate.is_dir()
    except OSError:
        return True


def _env_relative_file(env: Mapping[str, str], name: str, relative: Path) -> Path | None:
    root = (_env_value(env, name) or "").strip()
    if not root or not _is_windows_abs_path(root):
        return None
    candidate = Path(root) / relative
    if _candidate_targets_windowsapps(candidate) or not _is_regular_file(candidate):
        return None
    return candidate


def _prepend_path_dir(env: dict[str, str], directory: Path) -> None:
    path_key = _env_key(env, "PATH")
    if path_key is None:
        return
    current = env[path_key]
    entries = _windows_path_entries(current)
    if entries and Path(entries[0]) == directory:
        return
    rendered = f'"{directory}"' if ";" in str(directory) else str(directory)
    env[path_key] = f"{rendered};{current}" if current else rendered


def _stabilize_windows_powershell_path(env: dict[str, str], notes: list[str]) -> None:
    explicit_raw = next(
        (value.strip() for key, value in env.items() if key.upper() == "CODEX_POWERSHELL_PATH" and value.strip()),
        None,
    )
    explicit_windowsapps = explicit_raw is not None and _candidate_targets_windowsapps(Path(explicit_raw))
    if explicit_raw is not None and not explicit_windowsapps:
        return
    path_key = _env_key(env, "PATH")
    entries = _windows_path_entries(env[path_key]) if path_key is not None else []
    if not explicit_windowsapps:
        if path_key is None:
            return
        first_is_windowsapps = False
        found_pwsh = False
        for entry in entries:
            if not _is_windows_abs_path(entry):
                continue
            candidate = Path(entry) / "pwsh.exe"
            in_apps = _candidate_targets_windowsapps(candidate) or _candidate_targets_windowsapps(Path(entry))
            present = _windowsapps_alias_present(candidate) if in_apps else _is_regular_file(candidate)
            if present:
                found_pwsh = True
                first_is_windowsapps = in_apps
                break
        if not found_pwsh or not first_is_windowsapps:
            return

    replacement: Path | None = None
    is_pwsh = True
    trusted_env: Mapping[str, str] = os.environ
    for entry in entries:
        if not _is_windows_abs_path(entry):
            continue
        candidate = Path(entry) / "pwsh.exe"
        if _candidate_targets_windowsapps(candidate) or _candidate_targets_windowsapps(Path(entry)):
            continue
        if _is_regular_file(candidate):
            replacement = candidate
            break
    if replacement is None:
        for name in ("ProgramFiles", "ProgramW6432"):
            replacement = _env_relative_file(trusted_env, name, Path("PowerShell") / "7" / "pwsh.exe")
            if replacement is not None:
                break
    if replacement is None:
        is_pwsh = False
        for entry in entries:
            if not _is_windows_abs_path(entry):
                continue
            candidate = Path(entry) / "powershell.exe"
            if _candidate_targets_windowsapps(candidate) or _candidate_targets_windowsapps(Path(entry)):
                continue
            if _is_regular_file(candidate):
                replacement = candidate
                break
    if replacement is None:
        relative = Path("System32") / "WindowsPowerShell" / "v1.0" / "powershell.exe"
        for name in ("SystemRoot", "WINDIR"):
            replacement = _env_relative_file(trusted_env, name, relative)
            if replacement is not None:
                break
    if replacement is None:
        if explicit_windowsapps:
            for key in [item for item in env if item.upper() == "CODEX_POWERSHELL_PATH"]:
                del env[key]
        return

    for key in [item for item in env if item.upper() == "CODEX_POWERSHELL_PATH"]:
        del env[key]
    env["CODEX_POWERSHELL_PATH"] = str(replacement)
    if is_pwsh:
        _prepend_path_dir(env, replacement.parent)
    notes.append(
        "Windows native sandbox: set CODEX_POWERSHELL_PATH to a non-WindowsApps PowerShell executable."
    )


class CodexAdapter:
    agent_id = "codex"
    usage_semantics = AdapterUsageSemantics(
        input_includes_cache_read=True,
        input_includes_cache_write=True,
        output_includes_reasoning=True,
    )
    capabilities = AdapterCapabilities(
        supports_native_prefix_cache=True,
        direct_read_only=True, resume=True, context_signal="cumulative_only",
        read_only_offline_enforced=True, usage_semantics=usage_semantics,
    )

    def build_invocation(
        self,
        *,
        agent: AgentRecord,
        brief: TaskBrief,
        prompt_text: str,
        cwd: Path,
        attempt_dir: Path,
        model: str | None,
        effort: str | None,
        resume_session_id: str | None,
        fallback_write_sandbox: bool,
        provider: str | None = None,
        env_overrides: dict[str, str] | None = None,
        sandbox_mode: str = "native",
        disable_shell_tools: bool = False,
        force_unelevated: bool = False,
    ) -> InvocationSpec:
        assert agent.selected_binary, "codex binary missing"
        last_msg = attempt_dir / "last_message.md"
        notes: list[str] = []

        # Hard policy: READ_ONLY is ALWAYS `read-only` (never escalated by breakers or unconfined opt-in);
        # WRITE is `danger-full-access` ONLY for the policy-verified `worktree_unconfined` mode.
        if brief.access == AccessMode.WRITE:
            sandbox = "danger-full-access" if sandbox_mode == SANDBOX_WORKTREE_UNCONFINED else "workspace-write"
        else:
            sandbox = "read-only"
            if fallback_write_sandbox:
                notes.append("read_only mode breaker is open, but read-only tasks never escalate; keeping read-only sandbox.")
        if sandbox == "danger-full-access":
            notes.append("worktree_unconfined: Codex OS sandbox disabled inside a verified isolated worktree.")
        if disable_shell_tools:
            notes.append("disable_shell_tools requested: Codex CLI has no per-tool switch; shell stays sandbox-governed.")

        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=(agent.account_fingerprint != "default"),
            adapter_kind=self.agent_id,
        )

        # Codex's elevated Windows sandbox runs a firewall setup step that can hang a headless process when the
        # persisted proxy ports drift. Fall back to the unelevated sandbox without changing the task sandbox.
        windows_override: list[str] = []
        force_unelevated = bool(force_unelevated) or os.environ.get("OH_BROS_CODEX_FORCE_UNELEVATED") == "1"
        if sys.platform == "win32" and sandbox != "danger-full-access":
            _stabilize_windows_powershell_path(env, notes)
            if force_unelevated:
                windows_override = ["-c", 'windows.sandbox="unelevated"']
                notes.append(
                    'Windows headless Codex sandbox: forcing windows.sandbox="unelevated" '
                    f"(explicit opt-in); task sandbox remains {sandbox}."
                )
            else:
                codex_home = _codex_home(env)
                desired_ports = _loopback_proxy_ports(env)
                if _windows_sandbox_is_elevated(codex_home):
                    drift_reason = _windows_sandbox_drift_reason(codex_home, desired_ports)
                    if drift_reason:
                        windows_override = ["-c", 'windows.sandbox="unelevated"']
                        notes.append(
                            "Windows headless Codex sandbox: forcing windows.sandbox=\"unelevated\" "
                            f"({drift_reason}); task sandbox remains {sandbox}."
                        )

        network_override = ["-c", 'web_search="disabled"'] if is_offline_network_policy(brief) else []
        if resume_session_id:
            argv: list[str] = [agent.selected_binary, "exec", "resume"]
            if model and model != "default":
                argv.extend(["-m", model])
            if effort and effort != "default":
                argv.extend(["-c", f'model_reasoning_effort="{effort}"'])
            argv.extend(
                [
                    "-c",
                    'approval_policy="never"',
                    # Pin the resolved sandbox so a resumed session cannot drift out of the policy.
                    "-c",
                    f'sandbox_mode="{sandbox}"',
                    "-c",
                    "notify=[]",
                    *windows_override,
                    *network_override,
                    "--skip-git-repo-check",
                    "--json",
                    "-o",
                    str(last_msg),
                    resume_session_id,
                    "-",
                ]
            )
        else:
            argv = [agent.selected_binary, "exec"]
            if model and model != "default":
                argv.extend(["-m", model])
            if effort and effort != "default":
                argv.extend(["-c", f'model_reasoning_effort="{effort}"'])
            argv.extend(
                [
                    "-c",
                    'approval_policy="never"',
                    "-c",
                    "notify=[]",
                    *windows_override,
                    *network_override,
                    "-s",
                    sandbox,
                    "-C",
                    str(cwd),
                    "--skip-git-repo-check",
                    "--color",
                    "never",
                    "--json",
                    "-o",
                    str(last_msg),
                    "-",
                ]
            )

        return InvocationSpec(
            argv=argv,
            cwd=cwd,
            env=env,
            stdin_bytes=prompt_text.encode("utf-8"),
            last_message_file=last_msg,
            notes=notes,
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        s = line.strip()
        if not s or not s.startswith("{"):
            return None
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            return None
        if not isinstance(obj, dict):
            return None

        ev_type = str(obj.get("type", ""))
        tid = obj.get("thread_id") or obj.get("session_id")
        if tid and ev_type in ("thread.started", "session.started", ""):
            return NormalizedEvent(kind="session_started", session_id=str(tid), raw=obj)

        item = obj.get("item", {})
        # Codex 0.178 emits a separate exec envelope around each command_execution.
        if (ev_type in ("item.started", "item.completed") and isinstance(item, dict)
                and item.get("type") == "tool_call" and str(item.get("tool") or "").strip().lower() == "exec"):
            return NormalizedEvent(kind="other", session_id=str(tid) if tid else None, raw=obj)

        if ev_type == "item.started":
            if isinstance(item, dict) and item.get("type") in _TOOL_ITEM_TYPES:
                return NormalizedEvent(
                    kind="tool_start",
                    session_id=str(tid) if tid else None,
                    tool_name=str(item.get("type")),
                    raw=obj,
                    call_id=str(item.get("id") or "") or None,
                )

        if ev_type == "item.completed":
            if isinstance(item, dict):
                itype = str(item.get("type", ""))
                if itype in _TOOL_ITEM_TYPES:
                    output = item.get("aggregated_output") or item.get("output")
                    exit_code = item.get("exit_code")
                    return NormalizedEvent(
                        kind="tool_end",
                        session_id=str(tid) if tid else None,
                        text=output if isinstance(output, str) else None,
                        tool_name=itype,
                        raw=obj,
                        call_id=str(item.get("id") or "") or None,
                        exit_code=exit_code if isinstance(exit_code, int) and not isinstance(exit_code, bool) else None,
                    )
                if itype == "agent_message" and isinstance(item.get("text"), str):
                    return NormalizedEvent(
                        kind="message",
                        session_id=str(tid) if tid else None,
                        text=item["text"],
                        raw=obj,
                    )

        if ev_type == "turn.completed":
            usage = obj.get("usage")
            in_tok = _int_or_none(usage.get("input_tokens")) if isinstance(usage, dict) else None
            cached_tok = _int_or_none(usage.get("cached_input_tokens")) if isinstance(usage, dict) else None
            out_tok = _int_or_none(usage.get("output_tokens")) if isinstance(usage, dict) else None
            reasoning_tok = (
                _int_or_none(usage.get("reasoning_output_tokens")) if isinstance(usage, dict) else None
            )
            raw_cost = obj.get("total_cost_usd", usage.get("cost_usd") if isinstance(usage, dict) else None)
            cost_usd = _float_or_none(raw_cost)
            return NormalizedEvent(
                kind="final",
                session_id=str(tid) if tid else None,
                raw=obj,
                input_tokens=in_tok,
                cached_input_tokens=cached_tok,
                output_tokens=out_tok,
                reasoning_output_tokens=reasoning_tok,
                cost_usd=cost_usd,
            )
        if ev_type in ("error", "turn.failed"):
            return NormalizedEvent(
                kind="error",
                session_id=str(tid) if tid else None,
                text=str(obj.get("message") or obj.get("error") or ""),
                raw=obj,
            )

        return NormalizedEvent(kind="other", session_id=str(tid) if tid else None, raw=obj)

    def extract_final_text(
        self,
        *,
        events: list[NormalizedEvent],
        stdout_text: str,
        last_message_file: Path | None,
    ) -> str:
        if last_message_file and last_message_file.exists():
            txt = last_message_file.read_text(encoding="utf-8", errors="replace").strip()
            if txt:
                return txt
        for ev in reversed(events):
            if ev.kind in ("final", "message") and ev.text:
                return ev.text
        return stdout_text.strip()
