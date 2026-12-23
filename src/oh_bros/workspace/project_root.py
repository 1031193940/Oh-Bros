"""Resolve scheduling identity separately from the directory where a Run executes."""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root
from oh_bros.workspace.isolation import _run_git
from oh_bros.workspace.perforce import detect_p4_repo

_ROOT_TTL_SECONDS = 3.0


@dataclass(frozen=True)
class WorkspaceRootInfo:
    project_root: Path
    norm_project_root: str
    subdir_hint: str


@lru_cache(maxsize=256)
def _vcs_root(path: Path, epoch: int, environment: tuple[str | None, ...]) -> Path:
    if not path.is_dir():
        return path
    try:
        result = _run_git(path, ["rev-parse", "--show-toplevel"], timeout=3.0)
    except subprocess.TimeoutExpired as exc:
        raise ValueError("Git workspace root lookup timed out") from exc
    except FileNotFoundError:
        pass
    else:
        if result.returncode == 0 and result.stdout.strip():
            return Path(result.stdout.strip())
    mapped, client_root, _ = detect_p4_repo(path)
    if mapped and client_root is not None:
        return client_root
    # Plain snapshot projects have no verified parent. Never infer one from a sibling or ancestor.
    return path


def resolve_workspace_root_info(
    raw_path: str | Path, ledger: Ledger | None = None, *, detected_root: Path | None = None,
) -> WorkspaceRootInfo:
    """Use an existing VCS probe when available. Never cache a card's mutable isolation binding."""
    path = Path(raw_path).expanduser().resolve()
    if ledger is not None:
        item = ledger.get_queue_item_for_isolation(path)
        if item:
            norm = item["norm_project_root"]
            return WorkspaceRootInfo(Path(norm), norm, "")
    if detected_root is None:
        env = tuple(os.environ.get(k) for k in ("GIT_DIR", "GIT_WORK_TREE", "P4PORT", "P4CLIENT", "P4CONFIG", "P4USER"))
        detected_root = _vcs_root(path, int(time.monotonic() / _ROOT_TTL_SECONDS), env)
    root = detected_root.expanduser().resolve()
    relative = path.relative_to(root)
    return WorkspaceRootInfo(root, normalize_project_root(root), relative.as_posix() if relative.parts else "")


def resolve_logical_workspace_root(
    raw_path: str | Path, ledger: Ledger | None = None, *, detected_root: Path | None = None,
) -> str:
    return resolve_workspace_root_info(raw_path, ledger, detected_root=detected_root).norm_project_root
