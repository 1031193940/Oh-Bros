"""Pure, centralized Windows worker-sandbox policy guard.

Every decision to grant `worktree_unconfined` write access MUST go through
`resolve_sandbox_mode`, which enforces four hard gates in order:

1. Read-only tasks are ALWAYS `native`. On Windows, cursor-agent has no vendor OS sandbox.
   Its accepted read-only blind-review mode relies solely on ask mode and Shell/Mcp deny rules.
2. Only an explicit per-agent opt-in in `<config_dir>/machine.yaml` (`sandbox.per_agent.<agent_id>`) counts.
   `preferences.yaml`, project `.oh-bros.yaml`, and any global / wildcard `sandbox.mode` are ignored on purpose.
3. The worker cwd must be an isolated directory (inside the worktree root, the runs dir, or an explicitly allowed
   temporary probe dir), mutually non-containing with the project root, and not a reparse point escaping its root.
4. Only then `worktree_unconfined` is granted.

`snapshot_critical_host_metadata` / `diff_critical_host_metadata` detect an unconfined worker tampering with the
host-level state it could reach, including Oh-Bros configuration, plugin hooks, and shared Git config / hooks.

This module has no side effects besides reading files; it never writes.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
import sys
import tempfile
from pathlib import Path
from typing import Any

from oh_bros.contracts import AccessMode
from oh_bros.paths import OhBrosPaths, load_yaml_file, resolve_paths, resolve_worktree_root

SANDBOX_NATIVE = "native"
SANDBOX_WORKTREE_UNCONFINED = "worktree_unconfined"
VALID_SANDBOX_MODES = frozenset({SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED})

# Ordered (signature, reason tag) table of real Windows sandbox failure signatures.
# NOTE: patterns are written (`\s+`, `[4]`, `0x[cC]`, word-boundary lookbehinds) so that neither this module's own
# source, nor reason tags such as `win32_dll_init_0xc0000142`, self-match when a worker greps the codebase.
_SANDBOX_SIGNATURES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"SetNamedSecurityInfoW\s+failed", re.IGNORECASE), "win32_acl_write_dac"),
    (
        re.compile(
            r"(?<![0-9A-Za-z_])0x[cC]0000142(?![0-9A-Fa-f])|(?<![\d_])322122579[4](?!\d)|"
            r"(?<![\d_])-107374150[2](?!\d)|STATUS_DLL_INIT[_]FAILED",
            re.IGNORECASE,
        ),
        "win32_dll_init_0xc0000142",
    ),
    (re.compile(r"code-mode\s+host\s+is\s+disabled", re.IGNORECASE), "codex_code_mode_disabled"),
    (
        re.compile(r"offline\s+firewall\s+settings\s+changed|sandbox\s+setup\s+required", re.IGNORECASE),
        "codex_windows_firewall_setup_required",
    ),
    (re.compile(r"CreateProcessAsUserW\s+failed", re.IGNORECASE), "windows_sandbox_spawn_error"),
    (re.compile(r"windows\s+sandbox\s+failed", re.IGNORECASE), "windows_sandbox_spawn_error"),
    (re.compile(r"grantWrite\(", re.IGNORECASE), "win32_acl_grant_write"),
)

SANDBOX_ERROR_PATTERNS = re.compile(
    "|".join(f"(?:{pattern.pattern})" for pattern, _ in _SANDBOX_SIGNATURES),
    re.IGNORECASE,
)

_MAX_HOOK_FILES = 2000
_HASH_CHUNK = 1 << 16
_UNREADABLE = "<unreadable>"


def agent_has_vendor_os_sandbox(
    agent_id: str, *, platform: str | None = None, windows_build: int | None = None,
) -> bool:
    """Whether policy can request the adapter's native sandbox on this platform."""
    host = sys.platform if platform is None else platform
    if host != "win32":
        return True
    if agent_id == "antigravity":
        if windows_build is None:
            if sys.platform != "win32" or not hasattr(sys, "getwindowsversion"):
                return False
            windows_build = getattr(sys.getwindowsversion(), "build", 0)
        return windows_build >= 26100
    return agent_id != "cursor-agent"


def detect_sandbox_error_signature(text: str) -> str | None:
    """Return the short reason tag of the first known Windows sandbox failure signature in `text`, else None."""
    if not isinstance(text, str) or not text:
        return None
    if not SANDBOX_ERROR_PATTERNS.search(text):
        return None
    for pattern, tag in _SANDBOX_SIGNATURES:
        if pattern.search(text):
            return tag
    return None


def get_configured_agent_sandbox_mode(agent_id: str, *, paths: OhBrosPaths | None = None) -> str:
    """Read ONLY `<config_dir>/machine.yaml` -> `sandbox.per_agent.<agent_id>`.

    Any other source (preferences.yaml, project `.oh-bros.yaml`, global `sandbox.mode`, wildcard keys) is
    deliberately ignored. Missing / malformed / unknown values fail closed to `native`.
    """
    if not isinstance(agent_id, str) or not agent_id.strip() or agent_id.strip() == "*":
        return SANDBOX_NATIVE
    paths = paths or resolve_paths()
    machine = load_yaml_file(paths.config_dir / "machine.yaml")
    sandbox_cfg = machine.get("sandbox")
    if not isinstance(sandbox_cfg, dict):
        return SANDBOX_NATIVE
    per_agent = sandbox_cfg.get("per_agent")
    if not isinstance(per_agent, dict):
        return SANDBOX_NATIVE
    value = per_agent.get(agent_id)
    if isinstance(value, str) and value.strip().lower() == SANDBOX_WORKTREE_UNCONFINED:
        return SANDBOX_WORKTREE_UNCONFINED
    return SANDBOX_NATIVE


def _real(path: Path) -> Path:
    """Fully resolved (symlinks + junctions), case-normalized absolute path for containment comparisons."""
    return Path(os.path.normcase(os.path.realpath(os.path.abspath(os.fspath(path)))))


def _is_within(child: Path, parent: Path, *, allow_equal: bool) -> bool:
    if child == parent:
        return allow_equal
    try:
        child.relative_to(parent)
    except ValueError:
        return False
    return True


def _mutually_non_containing(a: Path, b: Path) -> bool:
    return not (_is_within(a, b, allow_equal=True) or _is_within(b, a, allow_equal=True))


def _is_reparse_point(path: Path) -> bool:
    try:
        if path.is_symlink() or path.is_junction():
            return True
        attrs = getattr(os.lstat(path), "st_file_attributes", 0)
    except OSError:
        return False
    return bool(attrs & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0))


def _is_filesystem_root(path: Path) -> bool:
    return path == Path(path.anchor) or path.parent == path


def verify_isolated_worktree_cwd(
    *,
    cwd: Path,
    project_root: Path,
    paths: OhBrosPaths | None = None,
    allow_temp_dir: Path | None = None,
) -> tuple[bool, str]:
    """Verify `cwd` is an isolated, disposable directory that cannot reach the user's project checkout.

    Allowed isolated roots (by realpath): the resolved worktree root (plus `paths.default_worktree_root`),
    `paths.runs_dir`, and an optional
    `allow_temp_dir` (which itself must live strictly inside `paths.cache_dir` or the system temp directory).
    `cwd` must be strictly inside the worktree root / runs dir (or equal-or-inside `allow_temp_dir`), must be
    mutually non-containing with `project_root`, and must not be a reparse point escaping its root.
    Returns `(True, "ok")` or `(False, "<reason>")`.
    """
    paths = paths or resolve_paths()
    try:
        cwd_lexical = Path(os.path.abspath(os.fspath(cwd)))
        if not cwd_lexical.is_dir():
            return False, "cwd_missing"
        cwd_real = _real(cwd_lexical)
        project_real = _real(project_root)
        if _is_filesystem_root(cwd_real):
            return False, "cwd_is_filesystem_root"

        # Gate 2: cwd and project_root must be mutually non-containing.
        if cwd_real == project_real:
            return False, "cwd_equals_project_root"
        if _is_within(cwd_real, project_real, allow_equal=False):
            return False, "cwd_inside_project_root"
        if _is_within(project_real, cwd_real, allow_equal=False):
            return False, "project_root_inside_cwd"

        # Collect allowed isolated roots; a root that overlaps the project or is a filesystem root is discarded.
        strict_roots: list[Path] = []
        for candidate in (
            resolve_worktree_root(project_root, paths=paths),
            paths.default_worktree_root,
            paths.runs_dir,
        ):
            root = _real(candidate)
            if root not in strict_roots and not _is_filesystem_root(root) and _mutually_non_containing(root, project_real):
                strict_roots.append(root)
        temp_roots: list[Path] = []
        if allow_temp_dir is not None:
            temp_real = _real(allow_temp_dir)
            temp_bases = (_real(paths.cache_dir), _real(Path(tempfile.gettempdir())))
            if not any(_is_within(temp_real, base, allow_equal=False) for base in temp_bases):
                return False, "allow_temp_dir_outside_cache_or_tmp"
            if _is_filesystem_root(temp_real) or not _mutually_non_containing(temp_real, project_real):
                return False, "allow_temp_dir_overlaps_project_root"
            temp_roots.append(temp_real)
        if not strict_roots and not temp_roots:
            return False, "no_valid_isolated_root"

        def _inside_allowed(path: Path) -> bool:
            return any(_is_within(path, root, allow_equal=False) for root in strict_roots) or any(
                _is_within(path, root, allow_equal=True) for root in temp_roots
            )

        # Gate 3: a reparse-point cwd must still land inside an allowed isolated root.
        if _is_reparse_point(cwd_lexical) and not _inside_allowed(cwd_real):
            return False, "cwd_reparse_point_escapes_isolated_root"

        # Gate 1: the resolved cwd must be inside an allowed isolated root.
        if not _inside_allowed(cwd_real):
            return False, "cwd_outside_isolated_roots"
    except (OSError, ValueError, RuntimeError) as exc:
        return False, f"cwd_check_error:{type(exc).__name__}"
    return True, "ok"


def resolve_sandbox_mode(
    *,
    agent_id: str,
    access: AccessMode,
    cwd: Path,
    project_root: Path,
    paths: OhBrosPaths | None = None,
    allow_temp_dir: Path | None = None,
) -> tuple[str, str]:
    """Single source of truth for the effective worker sandbox mode. Returns `(mode, reason)`."""
    if access != AccessMode.WRITE:
        return SANDBOX_NATIVE, "read_only_forced_native"
    paths = paths or resolve_paths()
    configured = get_configured_agent_sandbox_mode(agent_id, paths=paths)
    if configured != SANDBOX_WORKTREE_UNCONFINED:
        return SANDBOX_NATIVE, "default_native"
    ok, reason = verify_isolated_worktree_cwd(
        cwd=cwd, project_root=project_root, paths=paths, allow_temp_dir=allow_temp_dir,
    )
    if not ok:
        return SANDBOX_NATIVE, f"cwd_guard_rejected:{reason}"
    return SANDBOX_WORKTREE_UNCONFINED, "machine_yaml_opt_in_verified"


def _sha256_file(path: Path) -> str | None:
    """SHA-256 hex of a regular file; None when missing; a sentinel when present but unreadable."""
    try:
        if not path.is_file():
            return None
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(_HASH_CHUNK), b""):
                digest.update(chunk)
        return digest.hexdigest()
    except FileNotFoundError:
        return None
    except OSError:
        return _UNREADABLE


def _resolve_git_dirs(project_root: Path) -> tuple[Path | None, Path | None]:
    """Return `(git_dir, common_dir)` for a normal `.git` dir or a worktree / submodule `.git` file."""
    dot_git = Path(project_root) / ".git"
    try:
        if dot_git.is_dir():
            git_dir = dot_git
        elif dot_git.is_file():
            content = dot_git.read_text(encoding="utf-8", errors="replace").strip()
            if not content.lower().startswith("gitdir:"):
                return None, None
            target = Path(content.split(":", 1)[1].strip())
            git_dir = target if target.is_absolute() else dot_git.parent / target
        else:
            return None, None
        git_dir = Path(os.path.realpath(git_dir))
        common_dir = git_dir
        commondir_file = git_dir / "commondir"
        if commondir_file.is_file():
            raw = commondir_file.read_text(encoding="utf-8", errors="replace").strip()
            if raw:
                common = Path(raw)
                common_dir = Path(os.path.realpath(common if common.is_absolute() else git_dir / common))
        return git_dir, common_dir
    except OSError:
        return None, None


STOP_DISPATCH_CONTROL_NAME = "stop_dispatch.json"
_STOP_DISPATCH_LABEL = f"oh_bros:{STOP_DISPATCH_CONTROL_NAME}"


def read_stop_dispatch_record(paths: OhBrosPaths | None = None) -> dict[str, Any] | None:
    import json

    resolved = paths or resolve_paths()
    path = resolved.data_dir / STOP_DISPATCH_CONTROL_NAME
    try:
        if not path.is_file():
            return None
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def is_authorized_stop_dispatch_transition(
    before_record: dict[str, Any] | None,
    after_record: dict[str, Any] | None,
) -> bool:
    """Return True ONLY for host-authorized monotonic de-escalation (never deletion/tamper/re-enable).

    Authorized monotonic de-escalation:
    - `after_record` exists (deletion is NEVER authorized),
    - `after_record.get("authorized_by") == "host"` and `after_record.get("active") is False`
      (re-enabling `active=True` is NEVER authorized),
    - `after_record.get("revoked") is True`, and
    - `after_record.get("auth_seq")` is strictly greater than `before_record.get("auth_seq", 0)`.
    """
    if after_record is None:
        return False
    if after_record.get("authorized_by") != "host":
        return False
    if after_record.get("active") is not False or after_record.get("revoked") is not True:
        return False
    prev_seq = before_record.get("auth_seq", 0) if isinstance(before_record, dict) else 0
    next_seq = after_record.get("auth_seq")
    if type(prev_seq) is not int or type(next_seq) is not int:
        return False
    return next_seq > prev_seq


def snapshot_critical_host_metadata(*, project_root: Path, paths: OhBrosPaths | None = None) -> dict[str, str]:
    """SHA-256 every host-level file an unconfined worker could abuse. Missing files are skipped cleanly.

    Labels use `oh_bros:<filename>`, `git:config`, `git:config.worktree`, or `git:hooks/<relative posix path>`.
    """
    paths = paths or resolve_paths()
    snapshot: dict[str, str] = {}

    def _add(label: str, path: Path) -> None:
        digest = _sha256_file(path)
        if digest is not None:
            snapshot[label] = digest

    for name in ("machine.yaml", "preferences.yaml", "custom_agents.yaml"):
        _add(f"oh_bros:{name}", paths.config_dir / name)
    _add(_STOP_DISPATCH_LABEL, paths.data_dir / STOP_DISPATCH_CONTROL_NAME)
    _add("oh_bros:hooks.json", paths.global_plugin_dir / "hooks.json")

    git_dir, common_dir = _resolve_git_dirs(project_root)
    if common_dir is not None:
        _add("git:config", common_dir / "config")
        _add("git:config.worktree", (git_dir or common_dir) / "config.worktree")
        hooks_dir = common_dir / "hooks"
        if hooks_dir.is_dir():
            count = 0
            for dirpath, dirnames, filenames in os.walk(hooks_dir, followlinks=False):
                dirnames.sort()
                for name in sorted(filenames):
                    if count >= _MAX_HOOK_FILES:
                        snapshot["git:hooks/<truncated>"] = "truncated"
                        return snapshot
                    full = Path(dirpath) / name
                    rel = full.relative_to(hooks_dir).as_posix()
                    _add(f"git:hooks/{rel}", full)
                    count += 1
    return snapshot


def diff_critical_host_metadata(
    before: dict[str, str],
    after: dict[str, str],
    *,
    before_stop_record: dict[str, Any] | None = None,
    after_stop_record: dict[str, Any] | None = None,
) -> list[str]:
    """Sorted labels that were added, modified, or deleted between two snapshots.

    An authorized monotonic stop-dispatch de-escalation is exempted only when verified via
    `before_stop_record`/`after_stop_record`; deletion, tampering, or re-enable still flags.
    """
    before = before or {}
    after = after or {}
    changed = [label for label in set(before) | set(after) if before.get(label) != after.get(label)]
    if _STOP_DISPATCH_LABEL in changed and is_authorized_stop_dispatch_transition(
        before_stop_record, after_stop_record
    ):
        changed.remove(_STOP_DISPATCH_LABEL)
    return sorted(changed)


__all__ = [
    "SANDBOX_ERROR_PATTERNS",
    "SANDBOX_NATIVE",
    "SANDBOX_WORKTREE_UNCONFINED",
    "STOP_DISPATCH_CONTROL_NAME",
    "VALID_SANDBOX_MODES",
    "agent_has_vendor_os_sandbox",
    "detect_sandbox_error_signature",
    "diff_critical_host_metadata",
    "get_configured_agent_sandbox_mode",
    "is_authorized_stop_dispatch_transition",
    "read_stop_dispatch_record",
    "resolve_sandbox_mode",
    "snapshot_critical_host_metadata",
    "verify_isolated_worktree_cwd",
]
