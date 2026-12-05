"""Generic declarative CLI adapter driven by `~/.config/oh-bros/custom_agents.yaml`."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from oh_bros.adapters.base import InvocationSpec, NormalizedEvent, apply_safe_env_overrides
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief


class GenericCLIAdapter:
    def __init__(self, agent_id: str, config: dict[str, Any]) -> None:
        self.agent_id = agent_id
        self.config = config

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
        raw_args = self.config.get(args_key) or self.config.get("args") or []
        argv = [agent.selected_binary, *[str(a) for a in raw_args]]

        if model and self.config.get("model_flag"):
            argv.extend([str(self.config["model_flag"]), model])

        env = apply_safe_env_overrides(
            os.environ.copy(), env_overrides,
            strip_inherited_auth=(agent.account_fingerprint != "default"),
            adapter_kind="generic_cli",
        )

        return InvocationSpec(
            argv=argv,
            cwd=cwd,
            env=env,
            stdin_bytes=prompt_text.encode("utf-8"),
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
