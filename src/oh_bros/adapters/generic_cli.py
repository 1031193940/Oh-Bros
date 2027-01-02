"""Generic declarative CLI adapter driven by `~/.config/oh-bros/custom_agents.yaml`."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import (
    AdapterCapabilities,
    InvocationSpec,
    NormalizedEvent,
    _env_override_is_valid,
    apply_safe_env_overrides,
    is_auth_env_key,
    is_identity_env_key,
)
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.runtime_primitives import EFFORT_RANK, resolve_effort_for_option


def _append_flag(argv: list[str], flag: str, value: str) -> None:
    """Append a CLI flag, honoring the ``--flag=value`` form when the flag says so."""
    flag = flag.strip()
    if flag.endswith("="):
        argv.append(f"{flag}{value}")
    else:
        argv.extend([flag, value])


def _declared_efforts(raw: Any) -> list[str]:
    """Keep non-blank, non-``default`` effort names from a declared list."""
    if not isinstance(raw, (list, tuple)):
        return []
    return [
        item.strip()
        for item in raw
        if isinstance(item, str) and item.strip() and item.strip().casefold() != "default"
    ]


class GenericCLIAdapter:
    def __init__(self, agent_id: str, config: dict[str, Any]) -> None:
        self.agent_id = agent_id
        self.config = config
        self.buffers_tool_start: bool = bool(config.get("buffers_tool_start", False))
        raw_ro_args = config.get("read_only_args")
        has_valid_ro_args = (
            isinstance(raw_ro_args, (list, tuple))
            and bool(raw_ro_args)
            and all(isinstance(tok, str) and bool(tok.strip()) for tok in raw_ro_args)
        )
        self.capabilities = AdapterCapabilities(
            direct_read_only=has_valid_ro_args,
            resume=False,
            text_stdout=True,
            context_signal="none",
        )

    def _resolve_effort(self, effort: str | None, agent: AgentRecord) -> tuple[str | None, list[str]]:
        """Map the requested effort onto a declared CLI value, clamping or omitting when unsupported."""
        wire, _, notes = self._resolve_effort_with_canonical(effort, agent)
        return wire, notes

    def _resolve_effort_with_canonical(
        self, effort: str | None, agent: AgentRecord,
    ) -> tuple[str | None, str | None, list[str]]:
        raw = (effort or "").strip().casefold()
        original = (effort or "").strip()
        if not raw or raw == "default":
            default_effort = self.config.get("default_effort")
            if not (
                isinstance(default_effort, str)
                and default_effort.strip()
                and default_effort.strip().casefold() != "default"
            ):
                return None, None, []
            original = default_effort.strip()
            raw = original.casefold()

        raw_map = self.config.get("effort_map")
        emap: dict[str, Any] = {}
        if isinstance(raw_map, dict):
            emap = {
                str(key).strip().casefold(): value
                for key, value in raw_map.items()
                if isinstance(key, str) and key.strip()
            }

        # Filter blanks/"default" before falling back so a map-only agent still exposes its keys.
        allowed = (
            _declared_efforts(self.config.get("efforts"))
            or _declared_efforts(agent.efforts)
            or list(emap)
        )

        def mapped_effort(key: str, notes: list[str]) -> tuple[str | None, str | None, list[str]]:
            mapped = emap[key]
            if mapped is None or not str(mapped).strip():
                return None, None, notes
            wire = str(mapped).strip()
            wire_cf = wire.casefold()
            canonical = wire_cf if wire_cf in EFFORT_RANK else key if key in EFFORT_RANK else None
            return wire, canonical, notes

        # A declared map is authoritative: an explicit blank/null mapping omits the flag.
        if raw in emap:
            return mapped_effort(raw, [])

        if allowed:
            exact = next((item for item in allowed if item.casefold() == raw), None)
            if exact is not None:
                return exact, raw if raw in EFFORT_RANK else None, []
            canonical_by_lower = {
                item.casefold(): item for item in allowed if item.casefold() in EFFORT_RANK
            }
            if raw in EFFORT_RANK and canonical_by_lower:
                picked = resolve_effort_for_option(list(canonical_by_lower), raw, None)[0]
                if picked is not None:
                    picked_cf = picked.casefold()
                    clamped = canonical_by_lower.get(picked_cf, picked)
                    notes = [f"generic_cli: clamped effort '{original}' -> '{clamped}'."]
                    if picked_cf in emap:
                        return mapped_effort(picked_cf, notes)
                    return clamped, picked_cf, notes
            # Never escalate a custom/unknown effort to this adapter's strongest effort.
            return None, None, [f"generic_cli: unsupported effort '{original}' omitted."]

        return original or None, raw if raw in EFFORT_RANK else None, []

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
    ) -> InvocationSpec:
        # Declarative CLIs have no sandbox / per-tool switches: both policy knobs are accepted and ignored.
        assert agent.selected_binary, f"{self.agent_id} binary missing"
        args_key = "read_only_args" if brief.access == AccessMode.READ_ONLY else "write_args"
        raw_args = self.config.get(args_key)
        if raw_args is None:
            raw_args = self.config.get("args")
        if raw_args is None:
            raw_args = []
        if not isinstance(raw_args, (list, tuple)):
            raise ValueError(
                f"generic_cli '{self.agent_id}': {args_key}/args must be a token list, "
                f"got {type(raw_args).__name__}"
            )
        argv = [agent.selected_binary, *[str(arg) for arg in raw_args]]

        model_flag = self.config.get("model_flag")
        if model and model != "default" and isinstance(model_flag, str) and model_flag.strip():
            _append_flag(argv, model_flag, model)

        resolved_effort, canonical_effort, notes = self._resolve_effort_with_canonical(effort, agent)
        effort_flag = self.config.get("effort_flag")
        flag_delivered = False
        if resolved_effort is not None and isinstance(effort_flag, str) and effort_flag.strip():
            _append_flag(argv, effort_flag, resolved_effort)
            flag_delivered = True

        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=(agent.account_fingerprint != "default"),
            adapter_kind="generic_cli",
        )

        # Inject effort_env after isolation and literally: a ``${env:VAR}`` effort value must
        # never expand a host secret that the isolation step just stripped.
        effort_env = self.config.get("effort_env")
        delivered_env_key: str | None = None
        if resolved_effort is not None and isinstance(effort_env, str) and effort_env.strip():
            env_key = effort_env.strip()
            explicit_override = any(
                isinstance(key, str) and key.upper() == env_key.upper()
                for key in (env_overrides or {})
            )
            if (
                not explicit_override
                and _env_override_is_valid(env_key, resolved_effort)
                and not is_auth_env_key(env_key)
                and not is_identity_env_key(env_key)
            ):
                if os.name == "nt":
                    for alias in [name for name in env if name != env_key and name.upper() == env_key.upper()]:
                        env.pop(alias, None)
                env[env_key] = resolved_effort
                delivered_env_key = env_key
            elif explicit_override:
                actual = env.get(env_key) if os.name != "nt" else next(
                    (value for key, value in env.items() if key.upper() == env_key.upper()), None,
                )
                if actual == resolved_effort:
                    delivered_env_key = env_key

        return InvocationSpec(
            argv=argv,
            cwd=cwd,
            env=env,
            stdin_bytes=prompt_text.encode("utf-8"),
            notes=notes,
            effective_effort=canonical_effort if flag_delivered or delivered_env_key else None,
            effort_reported=True,
            effort_env_key=delivered_env_key if not flag_delivered else None,
            effort_env_value=resolved_effort if delivered_env_key and not flag_delivered else None,
        )

    def parse_event_line(self, line: str) -> NormalizedEvent | None:
        s = line.strip()
        if not s:
            return None
        return NormalizedEvent(kind="message", text=s)

    def extract_final_text(
        self,
        *,
        events: list[NormalizedEvent],
        stdout_text: str,
        last_message_file: Path | None,
    ) -> str:
        return stdout_text.strip()
