"""Fail-closed recursion guard shared by the CLI and the MCP server.

This is a zero-MCP leaf module: it must never import `oh_bros.mcp_server`, the runner, the discovery
engine, or an adapter. `oh_bros.cli` imports the guard during startup, so keeping this module light is
what lets a fresh CLI import avoid the expensive MCP/agent stack.

The worktree containment check is intentionally lexical (no write probes): resolving whether the
current directory is inside a configured/default/Windows-drive worktree root must never create or
delete files on disk, not even a temporary `.oh-bros-write-probe-*`.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from oh_bros.paths import load_yaml_file, resolve_paths

DEPTH_ENV = "OH_BROS_DEPTH"
ALLOW_WORKTREE_HOST_ENV = "OH_BROS_ALLOW_WORKTREE_HOST"
WORKTREE_ROOT_ENV = "OH_BROS_WORKTREE_ROOT"
WORKTREE_DIRNAME = ".oh-bros-wt"

_DEPTH_BLOCK_MESSAGE = (
    "Recursion blocked: worker processes (OH_BROS_DEPTH >= 1) cannot dispatch Oh-Bros tasks."
)
_WORKTREE_BLOCK_MESSAGE = (
    "Recursion blocked: this MCP server runs inside an Oh-Bros worker worktree "
    "(cwd under the worktree root); workers cannot dispatch Oh-Bros tasks."
)


def _lexical_abs(path: Path | str) -> Path:
    """Absolute path without following symlinks/reparse points or touching the filesystem."""
    return Path(os.path.abspath(os.path.expanduser(str(path))))


def _is_within(path: Path, root: Path) -> bool:
    """Lexical containment check (case-insensitive on Windows)."""
    try:
        path_parts = Path(os.path.normcase(os.path.normpath(str(path)))).parts
        root_parts = Path(os.path.normcase(os.path.normpath(str(root)))).parts
    except (OSError, ValueError):
        return False
    if not root_parts or len(path_parts) < len(root_parts):
        return False
    return path_parts[: len(root_parts)] == root_parts


def _configured_worktree_root(config_dir: Path) -> Path | None:
    """Read `worktree_root` from `machine.yaml` without creating anything."""
    configured = load_yaml_file(config_dir / "machine.yaml").get("worktree_root")
    if isinstance(configured, str) and configured.strip():
        return _lexical_abs(configured.strip())
    return None


def _candidate_worktree_roots(cwd: Path, resolved_cwd: Path | None = None) -> list[Path]:
    """Collect every root a worker worktree could live under, resolved lexically."""
    roots: list[Path] = []

    env_root = os.environ.get(WORKTREE_ROOT_ENV, "").strip()
    if env_root:
        roots.append(_lexical_abs(env_root))

    try:
        paths = resolve_paths()
    except Exception:  # the guard must never crash a read-only containment check
        paths = None
    if paths is not None:
        try:
            configured = _configured_worktree_root(paths.config_dir)
        except Exception:
            configured = None
        if configured is not None:
            roots.append(configured)
        roots.append(_lexical_abs(paths.default_worktree_root))

    if sys.platform == "win32":
        drives = [cwd.drive]
        # A cross-drive junction can make the real cwd live on another drive's worktree root.
        if resolved_cwd is not None and resolved_cwd.drive.casefold() != cwd.drive.casefold():
            drives.append(resolved_cwd.drive)
        for drive in drives:
            if drive:
                # Drive-root fallback used by `resolve_worktree_root`; checked lexically so a
                # read-only cwd probe never touches the disk.
                roots.append(_lexical_abs(f"{drive}\\{WORKTREE_DIRNAME}"))

    return roots


def _path_inside_worker_worktree_core(path: Path | str | None, *, honor_override: bool) -> bool:
    """Check both the supplied path and its real location without write probes."""
    if not path:
        return False
    if honor_override and os.environ.get(ALLOW_WORKTREE_HOST_ENV, "").strip() == "1":
        return False
    try:
        cwd = _lexical_abs(path)
    except (OSError, RuntimeError, ValueError):
        return False
    try:
        # Read-only normalization preserves symlink/junction containment; it never writes a probe.
        resolved_cwd = cwd.resolve()
    except (OSError, RuntimeError, ValueError):
        resolved_cwd = cwd
    if any(
        WORKTREE_DIRNAME in [part.lower() for part in candidate.parts]
        for candidate in (cwd, resolved_cwd)
    ):
        return True
    try:
        roots = _candidate_worktree_roots(cwd, resolved_cwd)
    except Exception:  # fail closed only on evidence, never crash the guard
        return False
    for root in roots:
        try:
            lexical_root = _lexical_abs(root)
        except (OSError, RuntimeError, ValueError):
            continue
        if _is_within(cwd, lexical_root):
            return True
        try:
            if _is_within(resolved_cwd, lexical_root.resolve()):
                return True
        except (OSError, RuntimeError, ValueError):
            continue
    return False


def path_inside_worker_worktree(path: Path | str | None) -> bool:
    """Check both the supplied path and its real location without write probes."""
    return _path_inside_worker_worktree_core(path, honor_override=True)


def path_inside_worker_worktree_strict(path: Path | str | None) -> bool:
    """Strict worktree containment check that ALWAYS ignores `OH_BROS_ALLOW_WORKTREE_HOST=1` (R2-03)."""
    return _path_inside_worker_worktree_core(path, honor_override=False)


def check_code_query_host_guard(target_root: Path | str | None = None) -> str | None:
    """Strict host-only guard for `--code-query`: rejects worker depth and worktree cwd/targets,
    explicitly IGNORING `OH_BROS_ALLOW_WORKTREE_HOST=1`.
    """
    if is_worker_depth():
        return _DEPTH_BLOCK_MESSAGE
    try:
        if path_inside_worker_worktree_strict(Path.cwd()):
            return _WORKTREE_BLOCK_MESSAGE
    except (OSError, RuntimeError, ValueError):
        return _WORKTREE_BLOCK_MESSAGE
    if target_root is not None and path_inside_worker_worktree_strict(target_root):
        return _WORKTREE_BLOCK_MESSAGE
    return None


def _cwd_inside_worker_worktree() -> bool:
    try:
        return path_inside_worker_worktree(Path.cwd())
    except (OSError, RuntimeError, ValueError):
        return False


def is_worker_depth() -> bool:
    return os.environ.get(DEPTH_ENV, "").strip() not in ("", "0")


def _check_recursion_guard() -> str | None:
    """Fail-closed recursion guard for every mutating / active tool."""
    if is_worker_depth():
        return _DEPTH_BLOCK_MESSAGE
    if _cwd_inside_worker_worktree():
        return _WORKTREE_BLOCK_MESSAGE
    return None


def check_recursion_guard() -> str | None:
    """Public alias of the fail-closed recursion guard (reused by the `oh-bros` CLI boundary)."""
    return _check_recursion_guard()
