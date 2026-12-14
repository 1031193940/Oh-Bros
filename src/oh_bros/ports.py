"""Composition ports shared by the execution, benchmark and entry layers."""

from __future__ import annotations

from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from oh_bros.contracts import ProjectContract


class MissionRefreshPort(Protocol):
    def __call__(
        self, run_dir: Path, *, run: dict[str, Any], tasks: list[dict[str, Any]],
        breakers: list[dict[str, Any]], ledger: Any, project_root: Path | None,
        contract: ProjectContract, min_lane: str | None,
    ) -> None: ...


refresh_mission_view: MissionRefreshPort | None = None


@dataclass(frozen=True)
class BenchEntryPorts:
    pre_tool: Callable[[dict[str, Any]], dict[str, Any]]
    post_tool: Callable[[dict[str, Any]], dict[str, Any]]
    stop: Callable[[dict[str, Any]], dict[str, Any]]
    ready: Callable[[list[dict[str, Any]]], list[str]]
    prepare: Callable[..., str]
    prepare_dag: Callable[..., str]


bench_entries: ContextVar[BenchEntryPorts | None] = ContextVar("bench_entries", default=None)
cli_invoke_override: Callable[[list[str]], tuple[int, dict[str, Any]] | None] | None = None
