"""Composition ports shared by the execution, benchmark and entry layers."""

from __future__ import annotations

import io
import os
import sys
from datetime import datetime, timezone
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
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
collect_integration_observations_port: Callable[..., dict[str, dict[str, Any]]] | None = None
collect_release_gate_evidence_port: Callable[..., dict[str, Any]] | None = None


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


def read_chunk(stream: Any, size: int = 8192) -> bytes:
    """Read an available chunk from a pipe/stream without waiting for a newline."""
    read1 = getattr(stream, "read1", None)
    if callable(read1):
        chunk = read1(size)
        if isinstance(chunk, (bytes, bytearray)):
            return bytes(chunk)
    fileno = getattr(stream, "fileno", None)
    if callable(fileno):
        try:
            return os.read(fileno(), size)
        except (OSError, ValueError, io.UnsupportedOperation):
            pass
    chunk = stream.read(size)
    return bytes(chunk) if isinstance(chunk, (bytes, bytearray)) else b""


def strip_inline_comment(line: str) -> str:
    """Return ``line`` truncated at the first ``#`` that is outside a quoted literal.

    Both single- and double-quoted strings are tracked, with backslash escapes honoured, so
    ``input=b"#", cwd=new_dir,`` keeps its ``cwd=`` kwarg while ``x = 1  # cwd=new_dir`` does not.
    """
    quote: str | None = None
    escaped = False
    for index, char in enumerate(line):
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
        elif char in ("'", '"'):
            quote = char
        elif char == "#":
            return line[:index]
    return line


def parse_utc_iso(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def share_legacy_bindings(module_name: str, owner: ModuleType, names: tuple[str, ...] | dict[str, str]) -> None:
    """Keep explicit overrides at a former import path visible to its relocated implementation.

    Normal calls use ordinary imports. The old module may still be used to replace a
    platform binding, clock or workspace operation for a caller's execution context.
    """
    targets = names if isinstance(names, dict) else {name: name for name in names}

    class LegacyModule(ModuleType):
        def __setattr__(self, name: str, value: Any) -> None:
            if name in targets:
                setattr(owner, targets[name], value)
            super().__setattr__(name, value)

    sys.modules[module_name].__class__ = LegacyModule
