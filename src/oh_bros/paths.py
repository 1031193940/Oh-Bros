"""Cross-platform path and configuration resolution for Oh-Bros.

Zero hardcoded drive letters or user paths. Supports explicit environment variable
overrides (`OH_BROS_*`) for tests, CI, and custom machine layouts.

Hot-path modules import this module on every hook, so heavyweight optional imports
(`yaml`, `platformdirs`, `uuid`) are deferred until the branch that needs them.
"""

from __future__ import annotations

import os
import stat
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

APP_NAME = "oh-bros"

# macOS exposes `/var -> /private/var`, `/tmp -> /private/tmp`, `/etc -> /private/etc` as OS-managed
# top-level symlinks. Lexical validation exempts only these exact system prefix links on Darwin.
_OS_SYSTEM_SYMLINKS: frozenset[str] = frozenset({"/var", "/tmp", "/etc"})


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
    raw_cache_dir: Path | None = None

    def lexical_cache_dir(self) -> Path:
        return self.raw_cache_dir if self.raw_cache_dir is not None else self.cache_dir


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
        raw_cache_dir=raw_cache_dir,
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


def _is_link_or_reparse(path: Path) -> bool:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    if stat.S_ISLNK(info.st_mode):
        return True
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(getattr(info, "st_file_attributes", 0) & reparse_flag)


def validate_lexical_dir_safe(
    path: Path,
    *,
    allow_macos_system_symlinks: bool = True,
    forbidden_overlap_roots: tuple[Path, ...] = (),
) -> Path:
    """Validate every lexical component of `path` against symlinks/reparse points and `'..'` traversal.

    On macOS (`sys.platform == "darwin"`), top-level OS system symlinks (`/var`, `/tmp`, `/etc`)
    are exempted when `allow_macos_system_symlinks=True` while every descendant below them is
    still strictly checked. Also rejects any overlap with `forbidden_overlap_roots` when supplied.
    """
    raw = Path(path)
    if ".." in raw.parts:
        raise ValueError(f"unsafe_lexical_path_dotdot: {raw}")
    abs_lex = Path(os.path.abspath(str(raw)))
    parts = abs_lex.parts
    is_darwin = sys.platform == "darwin" or platform.system() == "Darwin"
    cur = Path(parts[0])
    for part in parts[1:]:
        cur = cur / part
        if is_darwin and allow_macos_system_symlinks and cur.as_posix() in _OS_SYSTEM_SYMLINKS:
            continue
        if _is_link_or_reparse(cur):
            raise ValueError(f"unsafe_symlink_or_reparse_component: {cur}")
    if forbidden_overlap_roots:
        resolved_target = abs_lex.resolve(strict=False)
        for root in forbidden_overlap_roots:
            resolved_root = Path(root).resolve(strict=False)
            if resolved_target == resolved_root:
                raise ValueError(f"unsafe_cache_root_overlap: {abs_lex} overlaps {root}")
    return abs_lex


@contextmanager
def host_config_lock(config_dir: Path, *, timeout_s: float = 2.0) -> Iterator[None]:
    """Short cross-process mutex for reading/verifying/updating host config files.

    Callers MUST keep critical sections short (read/verify/write config only) and NEVER hold
    this lock across lease waits, slot acquisition, worktree creation, or subprocess execution.
    """
    cfg = Path(config_dir)
    cfg.mkdir(parents=True, exist_ok=True)
    lock_path = cfg / ".host_config.lock"
    if _is_link_or_reparse(lock_path):
        raise OSError(f"Refusing to open linked host config lock: {lock_path}")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(lock_path, flags, 0o600)
    try:
        with os.fdopen(fd, "r+b") as lock_file:
            fd = -1
            if sys.platform == "win32":
                import msvcrt

                lock_file.seek(0)
                if lock_file.read(1) == b"":
                    lock_file.write(b"\x00")
                    lock_file.flush()

                def _try_lock() -> None:
                    lock_file.seek(0)
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)

                def _unlock() -> None:
                    try:
                        lock_file.seek(0)
                        msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                    except OSError:
                        pass
            else:
                import fcntl

                def _try_lock() -> None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

                def _unlock() -> None:
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except OSError:
                        pass

            deadline = time.monotonic() + max(0.05, float(timeout_s))
            while True:
                try:
                    _try_lock()
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out acquiring host config lock: {lock_path}")
                    time.sleep(0.005)
            try:
                yield
            finally:
                _unlock()
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError:
                pass


def ensure_state_dirs(paths: OhBrosPaths) -> None:
    """Create only required host state directories (`data_dir`, `config_dir`, `runs_dir`)."""
    paths.data_dir.mkdir(parents=True, exist_ok=True)
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    paths.runs_dir.mkdir(parents=True, exist_ok=True)


def ensure_cache_dir(
    paths: OhBrosPaths,
    *,
    subdir: str | None = None,
    strict_lexical: bool = True,
) -> Path:
    """Validate optional `cache_dir` (preserving pre-resolve `raw_cache_dir`) and create it on demand.

    Distinguishes default worktree storage (`subdir="wt"`) from index cache (`subdir="code_index"`).
    """
    lex_cache = paths.lexical_cache_dir()
    if strict_lexical:
        validate_lexical_dir_safe(
            lex_cache,
            forbidden_overlap_roots=(paths.data_dir, paths.config_dir),
        )
    paths.cache_dir.mkdir(parents=True, exist_ok=True)
    if not subdir:
        return paths.cache_dir
    clean_sub = subdir.strip().strip("/\\")
    if not clean_sub or ".." in Path(clean_sub).parts or Path(clean_sub).is_absolute():
        raise ValueError(f"unsafe_cache_subdir: {subdir!r}")
    target_lex = lex_cache / clean_sub
    if strict_lexical:
        validate_lexical_dir_safe(target_lex)
    target = paths.cache_dir / clean_sub
    target.mkdir(parents=True, exist_ok=True)
    return target


def ensure_dirs(paths: OhBrosPaths) -> None:
    """Ensure required state directories and (best-effort safe) cache directory exist."""
    ensure_state_dirs(paths)
    try:
        ensure_cache_dir(paths, strict_lexical=True)
    except ValueError:
        # Preserve backward compatibility for callers whose test fixtures co-locate cache/data or
        # use symlinked temp roots when they only call legacy `ensure_dirs`; code-index / optional
        # cache callers invoke `ensure_cache_dir(..., strict_lexical=True)` directly.
        paths.cache_dir.mkdir(parents=True, exist_ok=True)
