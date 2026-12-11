"""Cross-platform path and configuration resolution for Oh-Bros.

Zero hardcoded drive letters or user paths. Supports explicit environment variable
overrides (`OH_BROS_*`) for tests, CI, and custom machine layouts.

Hot-path modules import this module on every hook, so heavyweight optional imports
(`yaml`, `platformdirs`, `uuid`) are deferred until the branch that needs them.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

APP_NAME = "oh-bros"


class _PlatformProxy:
    """Zero-import shim for `platform.system()`; preserves test monkeypatching."""

    @staticmethod
    def system() -> str:
        return "Windows" if (sys.platform == "win32" or os.name == "nt") else sys.platform


platform = _PlatformProxy()


def user_data_dir(appname: str, appauthor: str | Literal[False] | None = False) -> str:
    from platformdirs import user_data_dir as _user_data_dir

    return _user_data_dir(appname, appauthor=appauthor)


def user_config_dir(appname: str, appauthor: str | Literal[False] | None = False) -> str:
    from platformdirs import user_config_dir as _user_config_dir

    return _user_config_dir(appname, appauthor=appauthor)


def user_cache_dir(appname: str, appauthor: str | Literal[False] | None = False) -> str:
    from platformdirs import user_cache_dir as _user_cache_dir

    return _user_cache_dir(appname, appauthor=appauthor)


# Kept as a frozen dataclass (not NamedTuple) because callers use dataclasses.replace()
# on OhBrosPaths (for example the UI config router).
@dataclass(frozen=True)
class OhBrosPaths:
    data_dir: Path
    config_dir: Path
    cache_dir: Path
    db_path: Path
    runs_dir: Path
    default_worktree_root: Path
    global_plugin_dir: Path


def _env_path(key: str) -> Path | None:
    raw = os.environ.get(key)
    if raw and raw.strip():
        return Path(raw.strip()).expanduser().resolve()
    return None


def _lexical_path(raw: str) -> Path:
    """Expand `~` and anchor relative paths without resolving symlinks or folding `'..'`."""
    expanded = os.path.expanduser(raw.strip())
    p = Path(expanded)
    return (p if p.is_absolute() else Path.cwd() / p) if ".." in p.parts else Path(os.path.abspath(expanded))


def _env_path_unresolved(key: str) -> Path | None:
    """Resolve an env path to an absolute lexical path without following final symlinks/junctions."""
    raw = os.environ.get(key)
    return _lexical_path(raw) if raw and raw.strip() else None


def _platform_default_raw(kind: Literal["data", "config", "cache"]) -> str | None:
    """Return raw OS-default path string via lazy platformdirs, or `None` on Windows/unsupported."""
    if platform.system() == "Windows":
        return None
    resolver = {
        "data": user_data_dir,
        "config": user_config_dir,
        "cache": user_cache_dir,
    }[kind]
    try:
        return resolver(APP_NAME, appauthor=False)
    except NotImplementedError:
        return None


def resolve_state_dirs_lexical() -> tuple[Path, Path, Path]:
    """Return `(data_dir, config_dir, cache_dir)` lexically without resolving symlinks or folding `'..'`."""
    def _default_lex(kind: Literal["data", "config", "cache"]) -> Path:
        raw = _platform_default_raw(kind)
        return _lexical_path(raw) if raw is not None else (Path.home() / ".oh-bros" / kind)

    return (
        _env_path_unresolved("OH_BROS_DATA_DIR") or _env_path_unresolved("PLUGIN_DATA") or _default_lex("data"),
        _env_path_unresolved("OH_BROS_CONFIG_DIR") or _default_lex("config"),
        _env_path_unresolved("OH_BROS_CACHE_DIR") or _default_lex("cache"),
    )


def _platform_default(kind: Literal["data", "config", "cache"]) -> Path:
    """Resolve one OS-default directory, importing platformdirs only when needed.

    Synthetic ``sys.platform`` values can make platformdirs' Windows backend raise
    ``NotImplementedError``; fall back to the home-relative layout used on Windows.
    """
    raw = _platform_default_raw(kind)
    return Path(raw).resolve() if raw is not None else (Path.home() / ".oh-bros" / kind)


def resolve_paths() -> OhBrosPaths:
    """Resolve OS-appropriate directories with environment variable overrides.

    Explicit overrides are read first so the platform default (and its `platformdirs`
    import) is only computed for an unset directory. On Windows, defaults under
    `Path.home() / ".oh-bros"` (matching `.claude`, `.codex`, `.dsh`, and `.gemini`)
    to avoid Microsoft Store Python's `AppData\\Local` virtualization.
    """
    data_override = _env_path("OH_BROS_DATA_DIR") or _env_path("PLUGIN_DATA")
    config_override = _env_path("OH_BROS_CONFIG_DIR")
    cache_override = _env_path("OH_BROS_CACHE_DIR")
    raw_cache_override = _env_path_unresolved("OH_BROS_CACHE_DIR")

    data_dir = data_override or _platform_default("data")
    config_dir = config_override or _platform_default("config")
    if cache_override is not None and raw_cache_override is not None:
        cache_dir = cache_override
        raw_cache_dir = raw_cache_override
    else:
        raw_user_cache = _platform_default_raw("cache")
        if raw_user_cache is not None:
            cache_dir = cache_override or Path(raw_user_cache).resolve()
            raw_cache_dir = raw_cache_override or _lexical_path(raw_user_cache)
        else:
            fallback_cache = Path.home() / ".oh-bros" / "cache"
            cache_dir = cache_override or fallback_cache
            raw_cache_dir = raw_cache_override or fallback_cache

    default_wt = _env_path_unresolved("OH_BROS_WORKTREE_ROOT") or (raw_cache_dir / "wt")

    global_plugin_dir = _env_path_unresolved("OH_BROS_GLOBAL_PLUGIN_DIR") or (
        Path.home() / ".gemini" / "config" / "plugins" / APP_NAME
    )

    return OhBrosPaths(
        data_dir=data_dir,
        config_dir=config_dir,
        cache_dir=cache_dir,
        db_path=data_dir / "oh-bros.sqlite",
        runs_dir=data_dir / "runs",
        default_worktree_root=default_wt,
        global_plugin_dir=global_plugin_dir,
    )


def resolve_worktree_root(project_root: Path, paths: OhBrosPaths | None = None) -> Path:
    """Choose a short external worktree root, preferring the same drive on Windows.

    Priority:
    1. `OH_BROS_WORKTREE_ROOT` env var
    2. `worktree_root` in `machine.yaml`
    3. Windows: `<SameDrive>:\\.oh-bros-wt` if writable, else `<cache_dir>\\wt`
    4. POSIX: `<cache_dir>/wt`
    """
    paths = paths or resolve_paths()
    env_wt = _env_path_unresolved("OH_BROS_WORKTREE_ROOT")
    if env_wt is not None:
        return env_wt

    machine_cfg = load_yaml_file(paths.config_dir / "machine.yaml")
    configured = machine_cfg.get("worktree_root")
    if isinstance(configured, str) and configured.strip():
        return _lexical_path(configured)

    if sys.platform == "win32":
        drive = project_root.resolve().drive
        if drive:
            candidate = Path(f"{drive}\\.oh-bros-wt")
            if _is_creatable_dir(candidate):
                return candidate

    return paths.default_worktree_root


def _is_creatable_dir(candidate: Path) -> bool:
    """Return True iff `candidate` (or its nearest existing ancestor) is a writable directory."""
    import uuid

    target = candidate
    try:
        while not target.exists():
            if target.is_symlink():
                return False
            parent = target.parent
            if parent == target:
                return False
            target = parent
        if not target.is_dir():
            return False
    except OSError:
        return False

    probe = target / f".oh-bros-write-probe-{os.getpid()}-{uuid.uuid4().hex}"
    fd: int | None = None
    created = False
    try:
        fd = os.open(probe, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        created = True
        return True
    except OSError:
        return False
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if created:
            try:
                probe.unlink()
            except OSError:
                pass


def load_yaml_file(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    import yaml

    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
        return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def save_yaml_file(path: Path, data: dict[str, Any]) -> None:
    import yaml

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        yaml.safe_dump(data, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    tmp.replace(path)


def ensure_dirs(paths: OhBrosPaths) -> None:
    paths.data_dir.mkdir(parents=True, exist_ok=True)
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    paths.cache_dir.mkdir(parents=True, exist_ok=True)
    paths.runs_dir.mkdir(parents=True, exist_ok=True)
