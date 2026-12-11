"""Worktree dependency hydration, Python false-green guard, and `.env` least-privilege loader.

Key invariants:
- NEVER share main repo `.venv` via junction/symlink (editable installs point back to main repo `src/`,
  causing catastrophic false-green test passes!).
- Any legitimate reparse points created during hydration (e.g., read-only `node_modules` junction)
  are recorded in an external `hydration_manifest.json` so `scan_reparse_points` only whitelists them.
- Main repo `.env` is NEVER blindly copied to worker worktrees; only allowlisted variable names are
  parsed and injected into Hub's own trusted verification subprocesses, with automatic log redaction.
- Every Hub-run subprocess inside a worktree (hydration, import probes, verification checks) gets an
  isolated environment (`build_isolated_env`): interpreter-selection variables that could resolve code
  from the MAIN repo (`PYTHONPATH`, `VIRTUAL_ENV`, `UV_PROJECT_ENVIRONMENT`, ...) and main-repo virtualenv
  `PATH` entries (an activated `<main>\\.venv\\Scripts`) are removed, and the worktree's own `.venv` is
  activated instead.
- Shell commands go through `build_shell_invocation`, which preserves embedded quotes verbatim on Windows
  (`"%ComSpec%" /d /s /c "<cmd>"`). Passing an argv *list* to cmd.exe routes through `list2cmdline`, which
  escapes inner quotes as `\\"` — syntax cmd.exe does not understand — so `"C:\\py.exe" -m pytest` could
  never launch. Multi-line commands are made fail-fast (cmd.exe otherwise silently drops every line after
  the first; `sh -c` otherwise masks earlier failures with a later success).
"""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

from oh_bros.paths import resolve_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.isolation import (
    _norm_link_target,
    _run_git,
    _strip_extended_fs_prefix,
    is_reparse_or_symlink,
)
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

IS_WINDOWS = sys.platform == "win32"
_CREATE_NO_WINDOW = 0x08000000 if IS_WINDOWS else 0
_ENV_LINE_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$")

# Variables that steer *which* interpreter / environment / import path a child process uses. Inherited
# from the Hub, they can make a worktree check silently import the MAIN repo's code => false green.
ENV_SELECTION_KEYS: tuple[str, ...] = (
    "PYTHONPATH",
    "PYTHONHOME",
    "PYTHONSTARTUP",
    "PYTHONEXECUTABLE",
    "__PYVENV_LAUNCHER__",
    "VIRTUAL_ENV",
    "VIRTUAL_ENV_PROMPT",
    "UV_PROJECT_ENVIRONMENT",
    "PIPENV_ACTIVE",
    "POETRY_ACTIVE",
)

MIN_REDACT_LEN = 4
REDACTION_MARK = "***REDACTED***"


@dataclass
class HydrationResult:
    ok: bool = True
    steps_run: list[str] = field(default_factory=list)
    allowed_reparse: set[str] = field(default_factory=set)
    allowed_reparse_targets: dict[str, str] = field(default_factory=dict)
    allowed_reparse_target_identities: dict[str, dict[str, Any]] = field(default_factory=dict)
    copied_env_files: list[str] = field(default_factory=list)
    extra_env: dict[str, str] = field(default_factory=dict)
    manifest_entries: list[dict[str, Any]] = field(default_factory=list)
    manifest_path: Path | None = None
    error: str | None = None
    # True only when `verify_python_editable_root` really spawned; a warm trust-cache hit stays False.
    editable_probe_ran: bool = False


def compute_lockfile_digest(project_root: Path) -> str:
    """Hash dependency lockfiles (and the pinned interpreter selection) to key the pre-warmed pool."""
    hasher = hashlib.sha256()
    lockfiles = (
        "uv.lock",
        "pyproject.toml",
        "pnpm-lock.yaml",
        "package-lock.json",
        "Cargo.lock",
        ".python-version",
        ".oh-bros.yaml",
    )
    for name in lockfiles:
        p = project_root / name
        if p.exists() and p.is_file():
            hasher.update(name.encode("utf-8"))
            hasher.update(p.read_bytes())
    return hasher.hexdigest()[:16]


def compute_hydration_contract_digest(contract: ProjectContract) -> str:
    """SHA-256 over the JSON-normalized hydration config (any config change invalidates the warm stamp)."""
    return hashlib.sha256(
        json.dumps(contract.hydration.model_dump(mode="json"), sort_keys=True, default=str).encode("utf-8")
    ).hexdigest()


def _hydrate_stamp_core_payload(work_dir: Path, contract: ProjectContract) -> dict[str, str]:
    """Cheap invalidation keys: lockfile/path/python/config + `.venv` manifest."""
    return {
        "lockfile_digest": compute_lockfile_digest(work_dir),
        "work_dir": str(work_dir.resolve()),
        "python_version": _venv_python_version(work_dir),
        "venv_manifest_digest": _compute_venv_manifest_digest(work_dir),
        "contract_digest": compute_hydration_contract_digest(contract),
    }


def _hydrate_core_digest(core_payload: dict[str, str]) -> str:
    return hashlib.sha256(json.dumps(core_payload, sort_keys=True).encode("utf-8")).hexdigest()
def _read_regular_small_text(path: Path, max_bytes: int = 4096) -> str | None:
    """Non-blocking regular-file read (`O_NONBLOCK` + `fstat`), failing closed above `max_bytes`."""
    stream = _open_regular_pth(path)
    if stream is None:
        return None
    with stream:
        data = stream.read(max_bytes + 1)
    return None if len(data) > max_bytes else data.decode("utf-8", errors="replace").strip()


def _read_worktree_head(work_dir: Path) -> str | None:
    """Zero-spawn detached `HEAD` commit read; symbolic refs return None (safe re-probe, no stale bind)."""
    git_entry = work_dir / ".git"
    try:
        if git_entry.is_dir():
            gitdir = git_entry
        else:
            pointer = _read_regular_small_text(git_entry)
            if not pointer or not pointer.casefold().startswith("gitdir:"):
                return None
            gitdir_raw = pointer.split(":", 1)[1].strip()
            if not gitdir_raw:
                return None
            gitdir = Path(gitdir_raw)
            if not gitdir.is_absolute():
                gitdir = (work_dir / gitdir).resolve()
        head = _read_regular_small_text(gitdir / "HEAD")
    except (OSError, ValueError):
        return None
    return head if head and not head.startswith("ref:") else None
def _hydrate_trust_path(work_dir: Path) -> Path:
    """Hub-owned trust record outside the worker-writable worktree (keyed by resolved path)."""
    try:
        resolved = str(work_dir.resolve())
    except OSError:
        resolved = os.path.abspath(str(work_dir))
    key = hashlib.sha256(resolved.encode("utf-8", "surrogatepass")).hexdigest()[:24]
    return resolve_paths().cache_dir / "hydrate_trust" / f"{key}.json"
def _read_hydrate_trust(work_dir: Path, core_payload: dict[str, str]) -> dict[str, Any] | None:
    """Hub trust record, accepted ONLY while its `core_digest` matches the live invalidation keys."""
    trust_path = _hydrate_trust_path(work_dir)
    if is_path_within(trust_path, work_dir):
        return None  # never read Hub trust records from a worker-writable worktree
    try:
        data = json.loads(trust_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("core_digest") != _hydrate_core_digest(core_payload):
        return None
    return data


def _read_hydrate_link_trust(work_dir: Path) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """Read Hub-owned link approvals even after the Python stamp/core digest drifted.

    The record lives outside `work_dir`, so workers cannot forge it; every link is re-validated against its
    exact target + inode identity by the caller before it is honored.
    """
    trust_path = _hydrate_trust_path(work_dir)
    if is_path_within(trust_path, work_dir):
        return {}, {}
    try:
        data = json.loads(trust_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}, {}
    if not isinstance(data, dict):
        return {}, {}
    raw_targets = data.get("allowed_reparse_targets")
    raw_identities = data.get("allowed_reparse_target_identities")
    if not isinstance(raw_targets, dict) or not isinstance(raw_identities, dict):
        return {}, {}
    targets = {str(k): str(v) for k, v in raw_targets.items()}
    identities = {str(k): dict(v) for k, v in raw_identities.items() if isinstance(v, dict)}
    return targets, identities


def _write_hydrate_link_trust(
    work_dir: Path,
    env_targets: dict[str, str],
    env_identities: dict[str, dict[str, Any]],
) -> None:
    """Persist Hub-approved link metadata without claiming any verified Python-editable state."""
    trust_path = _hydrate_trust_path(work_dir)
    if is_path_within(trust_path, work_dir):
        return  # never write Hub trust records inside a worker-writable worktree
    data: dict[str, Any] = {}
    try:
        existing = json.loads(trust_path.read_text(encoding="utf-8"))
        if isinstance(existing, dict):
            data = existing
    except (OSError, ValueError):
        pass
    data["allowed_reparse_targets"] = dict(env_targets)
    data["allowed_reparse_target_identities"] = dict(env_identities)
    try:
        write_text_atomic(trust_path, json.dumps(data, indent=2, ensure_ascii=False))
    except OSError:
        pass  # A missing trust record only forces safe cold probes later.

def _hydrate_stamp_payload(
    work_dir: Path,
    contract: ProjectContract,
    *,
    editable_root_verified: bool | None = None,
    env_reparse_info: tuple[dict[str, str], dict[str, dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Full stamp payload: core invalidation keys, editable-root verdict and cached env link metadata.

    `editable_root_verified=None` means "not required by this contract" (never claim a probe ran when it did
    not); callers that actually ran the probe pass the real verdict explicitly.
    """
    payload: dict[str, Any] = dict(_hydrate_stamp_core_payload(work_dir, contract))
    payload["editable_root_verified"] = (
        bool(editable_root_verified)
        if editable_root_verified is not None
        else not contract.hydration.python.verify_editable_root
    )
    if env_reparse_info is None:
        env_targets, env_identities = _collect_env_reparse_info(work_dir)
    else:
        env_targets, env_identities = env_reparse_info
    payload["allowed_reparse"] = sorted(env_targets)
    payload["allowed_reparse_targets"] = dict(env_targets)
    payload["allowed_reparse_target_identities"] = dict(env_identities)
    return payload


def _read_hydrate_stamp(work_dir: Path, contract: ProjectContract) -> dict[str, Any] | None:
    """Validated CORE stamp payload; worker-writable security fields are intentionally stripped."""
    stamp = work_dir / ".venv" / ".oh-bros-hydrate.stamp"
    if is_reparse_or_symlink(stamp):
        return None
    try:
        raw = _read_regular_small_text(stamp, max_bytes=65536)
        if raw is None:
            return None
        data = json.loads(raw)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    py_exe = worktree_venv_bin(work_dir) / ("python.exe" if IS_WINDOWS else "python")
    if not py_exe.exists():
        return None
    expected = _hydrate_stamp_core_payload(work_dir, contract)
    if not all(data.get(k) == v for k, v in expected.items()):
        return None
    return dict(expected)


def _hydrate_stamp_matches(work_dir: Path, contract: ProjectContract) -> bool:
    """True iff the recorded warm-hydration stamp matches lockfile/path/python/config AND the venv interpreter
    still exists (so a full `uv sync` can be safely skipped)."""
    return _read_hydrate_stamp(work_dir, contract) is not None


def _write_hydrate_stamp(
    work_dir: Path,
    contract: ProjectContract,
    *,
    editable_root_verified: bool | None = None,
    editable_packages: list[str] | None = None,
    editable_verified_sources: list[dict[str, Any]] | None = None,
    env_reparse_info: tuple[dict[str, str], dict[str, dict[str, Any]]] | None = None,
) -> None:
    stamp = work_dir / ".venv" / ".oh-bros-hydrate.stamp"
    payload = _hydrate_stamp_payload(
        work_dir,
        contract,
        editable_root_verified=editable_root_verified,
        env_reparse_info=env_reparse_info,
    )
    core_keys = ("lockfile_digest", "work_dir", "python_version", "venv_manifest_digest", "contract_digest")
    # Keep the worker-writable local stamp compact (it is capped at 64 KiB on read). The full link
    # metadata lives only in the Hub-owned trust record, which is read without that cap.
    local_payload = {key: payload[key] for key in core_keys}
    local_payload["editable_root_verified"] = payload["editable_root_verified"]
    write_text_atomic(stamp, json.dumps(local_payload, indent=2, ensure_ascii=False))
    trust_path = _hydrate_trust_path(work_dir)
    if is_path_within(trust_path, work_dir):
        return  # never write Hub trust records inside a worker-writable worktree
    trust: dict[str, Any] = {
        "core_digest": _hydrate_core_digest({key: payload[key] for key in core_keys}),
        "editable_root_verified": bool(payload["editable_root_verified"]),
        "head": _read_worktree_head(work_dir) or "",
        "allowed_reparse_targets": dict(payload["allowed_reparse_targets"]),
        "allowed_reparse_target_identities": dict(payload["allowed_reparse_target_identities"]),
    }
    if trust["editable_root_verified"] and editable_packages is not None and editable_verified_sources is not None:
        trust["editable_packages"] = list(editable_packages)
        trust["editable_verified_sources"] = [dict(src) for src in editable_verified_sources]
    try:
        write_text_atomic(trust_path, json.dumps(trust, indent=2, ensure_ascii=False))
    except OSError:
        pass  # A missing trust record only forces safe cold probes later.


# ── Path normalization helpers ──────────────────────────────────────────────


def _norm(p: str | os.PathLike[str]) -> str:
    raw = os.fspath(p)
    try:
        resolved = os.path.realpath(raw)
    except (OSError, ValueError):
        resolved = os.path.abspath(raw)
    return os.path.normcase(resolved)


def is_path_within(child: str | os.PathLike[str], parent: str | os.PathLike[str]) -> bool:
    """Case-, symlink- and junction-normalized containment check (False across drives)."""
    c, p = _norm(child), _norm(parent)
    try:
        return os.path.commonpath([c, p]) == p
    except ValueError:
        return False


def worktree_venv_bin(work_dir: Path) -> Path:
    return work_dir / ".venv" / ("Scripts" if IS_WINDOWS else "bin")


def _short_python_version(raw: str) -> str:
    """Normalize a version string (`3.12.1`, `3.12.1.final.0`) to `major.minor` when parseable."""
    m = re.match(r"^\s*(\d+)\.(\d+)", str(raw))
    return f"{m.group(1)}.{m.group(2)}" if m else str(raw).strip()


def _venv_python_version(work_dir: Path) -> str:
    """Actual interpreter version of the worktree venv (pyvenv.cfg -> `.python-version` -> host)."""
    cfg = work_dir / ".venv" / "pyvenv.cfg"
    if cfg.is_file() and not is_reparse_or_symlink(cfg):
        try:
            lines = cfg.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            lines = []
        parsed: dict[str, str] = {}
        for line in lines:
            key, sep, value = line.partition("=")
            if sep:
                parsed[key.strip().lower()] = value.strip()
        for key in ("version", "version_info"):
            if parsed.get(key):
                return _short_python_version(parsed[key])
    pinned = work_dir / ".python-version"
    if pinned.is_file() and not is_reparse_or_symlink(pinned):
        try:
            for line in pinned.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.strip() and not line.lstrip().startswith("#"):
                    return _short_python_version(line)
        except OSError:
            pass
    return f"{sys.version_info.major}.{sys.version_info.minor}"


def _entry_signature(hasher: Any, label: str, st: os.stat_result) -> None:
    hasher.update(label.encode("utf-8", "surrogateescape"))
    hasher.update(b"\0")
    if stat.S_ISDIR(st.st_mode):
        hasher.update(b"dir\0")
    elif stat.S_ISLNK(st.st_mode):
        hasher.update(b"link\0")
    else:
        hasher.update(b"file\0")
        hasher.update(str(int(st.st_size)).encode("ascii"))
        hasher.update(b"\0")
        hasher.update(f"{stat.S_IMODE(st.st_mode):o}".encode("ascii"))
        hasher.update(b"\0")


def _is_reparse_stat(st: os.stat_result) -> bool:
    """Link/reparse verdict directly from an `lstat`/`DirEntry.stat(follow_symlinks=False)` result."""
    if stat.S_ISLNK(st.st_mode):
        return True
    if IS_WINDOWS:
        return bool(getattr(st, "st_file_attributes", 0) & 0x0400)  # FILE_ATTRIBUTE_REPARSE_POINT
    return False


_PTH_HASH_MAX_BYTES = 4 * 1024 * 1024


def _open_regular_pth(path: Path | str) -> IO[bytes] | None:
    """Open a regular `.pth` file non-blockingly (`O_NONBLOCK` + `fstat` on the open fd, zero TOCTOU)."""
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    fh: IO[bytes] | None = None
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return None
        fh = os.fdopen(fd, "rb")
        return fh
    finally:
        if fh is None:
            os.close(fd)


def _hash_pth_target(hasher: Any, path: str) -> None:
    """Bind a `.pth` file's readable target bytes (mutating a symlinked target must invalidate).

    Oversized or unreadable targets feed a fresh random nonce instead: such a target can never be
    cached, so a mutable `.pth` target can never reuse a stale warm hit.
    """
    try:
        pth_file = _open_regular_pth(path)
        if pth_file is None:
            raise OSError("pth target is not a regular file")
        consumed = 0
        with pth_file:
            while consumed <= _PTH_HASH_MAX_BYTES:
                chunk = pth_file.read(65536)
                if not chunk:
                    break
                consumed += len(chunk)
                hasher.update(chunk)
        if consumed > _PTH_HASH_MAX_BYTES:
            raise OSError("pth target exceeds hash cap")
    except OSError:
        hasher.update(b"unhashed:" + os.urandom(8))
    hasher.update(b"\0")


def _hash_link_target(hasher: Any, path: str) -> None:
    """Bind a link's target string so retargeting a same-named link invalidates the venv digest."""
    hasher.update(b"target\0")
    try:
        hasher.update(os.readlink(path).encode("utf-8", "surrogateescape"))
    except OSError:
        hasher.update(b"unreadable")
    hasher.update(b"\0")


def _compute_venv_manifest_digest(work_dir: Path) -> str:
    """Fast, deterministic fingerprint of the hydrated `.venv` contents.

    Hashes `pyvenv.cfg`, the venv `bin`/`Scripts` entry names+sizes, and every regular file inside
    `site-packages` recursively by `(rel_path, size, mtime_ns)`. The warm-hydration stamp itself
    and `__pycache__` directories (and their contents) are excluded; standalone `.pyc`/`.pyo`
    modules outside `__pycache__` remain hashed so sourceless bytecode changes invalidate warm hits.

    Every directory is enumerated with a single `os.scandir` pass and each entry is classified from
    `DirEntry.stat(follow_symlinks=False)` (which carries `st_file_attributes` on Windows), so no
    redundant `Path`/`os.lstat` call is made per file.
    """
    hasher = hashlib.sha256()
    venv = work_dir / ".venv"
    if not venv.is_dir() or is_reparse_or_symlink(venv):
        return hasher.hexdigest()

    cfg = venv / "pyvenv.cfg"
    hasher.update(b"pyvenv.cfg\0")
    if cfg.is_file() and not is_reparse_or_symlink(cfg):
        try:
            hasher.update(cfg.read_bytes())
        except OSError:
            hasher.update(b"unreadable")
    else:
        hasher.update(b"missing")
    hasher.update(b"\0")

    bindir = worktree_venv_bin(work_dir)
    if bindir.is_dir() and not is_reparse_or_symlink(bindir):
        try:
            with os.scandir(bindir) as it:
                for de in sorted(it, key=lambda e: e.name):
                    if de.name == "__pycache__":
                        continue
                    try:
                        st = de.stat(follow_symlinks=False)
                    except OSError:
                        continue
                    _entry_signature(hasher, f"bin/{de.name}", st)
                    if _is_reparse_stat(st):
                        _hash_link_target(hasher, de.path)
        except OSError:
            pass

    site_packages_dirs: list[Path] = [venv / "site-packages", venv / "Lib" / "site-packages", venv / "lib" / "site-packages"]
    try:
        site_packages_dirs.extend(sorted((venv / "lib").glob("python*/site-packages")))
    except OSError:
        pass
    seen_site: set[str] = set()
    for site_packages in site_packages_dirs:
        try:
            site_key = os.path.normcase(str(site_packages.resolve()))
        except OSError:
            site_key = os.path.normcase(str(site_packages))
        if site_key in seen_site:
            continue
        seen_site.add(site_key)
        if not site_packages.is_dir() or is_reparse_or_symlink(site_packages):
            continue
        base_label = site_packages.relative_to(venv).as_posix()
        stack: list[tuple[Path, str]] = [(site_packages, base_label)]
        while stack:
            cur_dir, cur_prefix = stack.pop()
            try:
                with os.scandir(cur_dir) as it:
                    dir_entries = sorted(it, key=lambda e: e.name)
            except OSError:
                continue
            subdirs: list[tuple[Path, str]] = []
            for de in dir_entries:
                name = de.name
                if name in ("__pycache__", ".oh-bros-hydrate.stamp"):
                    continue
                try:
                    st = de.stat(follow_symlinks=False)
                except OSError:
                    continue
                rel_label = f"{cur_prefix}/{name}"
                if stat.S_ISDIR(st.st_mode):
                    _entry_signature(hasher, rel_label, st)
                    if _is_reparse_stat(st):
                        _hash_link_target(hasher, de.path)
                    else:
                        subdirs.append((Path(de.path), rel_label))
                elif stat.S_ISLNK(st.st_mode):
                    _entry_signature(hasher, rel_label, st)
                    _hash_link_target(hasher, de.path)
                    if name.lower().endswith(".pth"):
                        _hash_pth_target(hasher, de.path)
                elif stat.S_ISREG(st.st_mode):
                    _entry_signature(hasher, rel_label, st)
                    hasher.update(str(int(st.st_mtime_ns)).encode("ascii"))
                    hasher.update(b"\0")
                    # Editable `.pth` files steer imports; bind bytes so a same-size/timestamp rewrite invalidates.
                    if name.lower().endswith(".pth"):
                        _hash_pth_target(hasher, de.path)
                else:
                    _entry_signature(hasher, rel_label, st)
            for sub in reversed(subdirs):
                stack.append(sub)
    return hasher.hexdigest()


def _is_unsafe_rel(rel: str) -> bool:
    """Reject traversal / absolute / drive / NTFS-stream relative paths (component-wise, so legit names
    such as `a..b.py` stay addressable — a substring check would let such files dodge a revert)."""
    parts = rel.split("/")
    if any(part in ("", ".", "..") for part in parts):
        return True
    return IS_WINDOWS and ":" in rel  # `C:` drive prefixes and `file:stream` alternate data streams


def resolve_inside(root: Path, rel: str) -> Path | None:
    """`root / rel`, or None if `rel` is unsafe or any EXISTING parent component is a symlink/junction.

    Destructive operations (revert, artifact cleanup) must never act *through* a reparse point: a
    worker-planted junction `x -> C:\\main_repo` would otherwise turn `delete x/file` into a deletion
    inside the main repo.
    """
    clean = rel.replace("\\", "/").strip().lstrip("/")
    if not clean or _is_unsafe_rel(clean):
        return None
    cur = root
    parts = clean.split("/")
    for part in parts[:-1]:
        cur = cur / part
        if is_reparse_or_symlink(cur):
            return None
    return root.joinpath(*parts)


def remove_entry(path: Path) -> None:
    """Remove a file, directory tree or link WITHOUT following links (a junction is unlinked, not emptied)."""
    if is_reparse_or_symlink(path):
        try:
            os.unlink(path)
        except (IsADirectoryError, PermissionError, OSError):
            os.rmdir(path)
        return
    if path.is_dir():
        shutil.rmtree(path)
    elif os.path.lexists(path):
        path.unlink()


def prune_empty_parents(path: Path, stop_at: Path) -> None:
    """Remove now-empty parent directories of `path` up to (excluding) `stop_at`."""
    stop = _norm(stop_at)
    cur = path.parent
    while _norm(cur) != stop and is_path_within(cur, stop_at):
        try:
            cur.rmdir()
        except OSError:
            return
        cur = cur.parent


def _is_virtualenv_tool_dir(entry: str) -> bool:
    """True for a venv `Scripts`/`bin` dir or a `node_modules/.bin` dir (environment-owned tool shims)."""
    p = Path(entry)
    if p.name.lower() in ("scripts", "bin") and (p.parent / "pyvenv.cfg").is_file():
        return True
    return p.name == ".bin" and p.parent.name == "node_modules"


# ── Isolated subprocess environment & shell invocation ─────────────────────


def build_isolated_env(
    *,
    work_dir: Path,
    project_root: Path | None = None,
    base_env: dict[str, str] | None = None,
    pycache_prefix: Path | None = None,
) -> dict[str, str]:
    """Environment for Hub-run subprocesses inside `work_dir` that cannot resolve main-repo code.

    - drops interpreter/venv selection variables (`ENV_SELECTION_KEYS`);
    - drops `PATH` entries that are virtualenv tool dirs inside `project_root` but outside `work_dir`
      (e.g. the user's activated `<main>/.venv/Scripts`, whose `pytest` imports the main repo's editable
      install — every worktree check would silently test the MAIN repo);
    - activates `<work_dir>/.venv` (PATH prefix + `VIRTUAL_ENV`) when it is a real, non-linked directory;
    - routes bytecode into `pycache_prefix` (outside the worktree) when given, otherwise disables bytecode
      writes. Either way checks never litter `__pycache__/` into the candidate diff, and with a prefix
      Python also ignores any `__pycache__/*.pyc` planted next to sources.
    """
    env = dict(os.environ if base_env is None else base_env)
    for key in list(env):
        if key.upper() in ENV_SELECTION_KEYS or key in ENV_SELECTION_KEYS:
            env.pop(key, None)

    path_key = "PATH"
    if IS_WINDOWS:
        path_key = next((k for k in env if k.upper() == "PATH"), "PATH")
    kept: list[str] = []
    for entry in env.get(path_key, "").split(os.pathsep):
        candidate = entry.strip().strip('"')
        if not candidate:
            continue
        if (
            project_root is not None
            and is_path_within(candidate, project_root)
            and not is_path_within(candidate, work_dir)
            and _is_virtualenv_tool_dir(candidate)
        ):
            continue
        kept.append(entry)

    venv_dir = work_dir / ".venv"
    bin_dir = worktree_venv_bin(work_dir)
    if bin_dir.is_dir() and not is_reparse_or_symlink(venv_dir):
        bin_norm = _norm(bin_dir)
        kept = [e for e in kept if _norm(e.strip().strip('"')) != bin_norm]
        kept.insert(0, str(bin_dir))
        env["VIRTUAL_ENV"] = str(venv_dir)
    env[path_key] = os.pathsep.join(kept)

    if pycache_prefix is not None:
        env.pop("PYTHONDONTWRITEBYTECODE", None)
        env["PYTHONPYCACHEPREFIX"] = str(pycache_prefix)
    else:
        env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _resolve_comspec() -> str:
    comspec = os.environ.get("ComSpec") or os.environ.get("COMSPEC") or ""
    if comspec and os.path.isabs(comspec) and os.path.isfile(comspec):
        return comspec
    system_root = os.environ.get("SystemRoot") or os.environ.get("SYSTEMROOT") or r"C:\Windows"
    return os.path.join(system_root, "System32", "cmd.exe")


def _windows_join_lines(cmd: str) -> str:
    """cmd.exe silently ignores everything after the first newline: chain lines fail-fast with `&&`."""
    parts: list[str] = []
    pending = ""
    for raw in cmd.splitlines():
        line = raw.strip()
        if line.endswith("^"):  # explicit cmd line continuation
            pending += line[:-1].rstrip() + " "
            continue
        line = (pending + line).strip()
        pending = ""
        low = line.lower()
        if not line or low == "rem" or low.startswith("rem ") or line.startswith("::"):
            continue
        parts.append(line)
    if pending.strip():
        parts.append(pending.strip())
    return " && ".join(parts)


def build_shell_invocation(cmd: str) -> str | list[str]:
    """Popen-ready shell invocation that runs `cmd` verbatim (embedded quotes intact) and fail-fast.

    Windows: returns a *string* command line `"<ComSpec>" /d /s /c "<cmd>"`. With `/s`, cmd.exe strips
    exactly the outer quote pair and executes the rest unchanged; `/d` skips registry AutoRun hooks; the
    fully-qualified ComSpec avoids current-directory executable search hijacking.
    POSIX: `["/bin/sh", "-c", cmd]`, with `set -e` prepended for multi-line scripts.
    """
    if IS_WINDOWS:
        inner = _windows_join_lines(cmd) if ("\n" in cmd or "\r" in cmd) else cmd.strip()
        return f'"{_resolve_comspec()}" /d /s /c "{inner}"'
    script = cmd
    if "\n" in cmd.strip():
        script = "set -e\n" + cmd
    return ["/bin/sh", "-c", script]


def _run_cmd(
    argv: list[str] | str,
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
    timeout: float = 180.0,
) -> subprocess.CompletedProcess[str]:
    kwargs: dict[str, Any] = {
        "cwd": str(cwd),
        "env": env,
        "stdin": subprocess.DEVNULL,
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "timeout": timeout,
    }
    if IS_WINDOWS:
        kwargs["creationflags"] = _CREATE_NO_WINDOW
    return subprocess.run(argv, **kwargs)


def _create_readonly_link(link_path: Path, target_path: Path) -> bool:
    """Create a directory junction (Windows) or symlink (POSIX) without requiring admin privileges."""
    if link_path.exists():
        return True
    try:
        if sys.platform == "win32":
            try:
                import _winapi  # CPython-internal, but stable since 3.5 and needs no shell quoting

                _winapi.CreateJunction(str(target_path), str(link_path))
                return True
            except (ImportError, AttributeError, OSError):
                pass
            res = _run_cmd(
                build_shell_invocation(f'mklink /J "{link_path}" "{target_path}"'),
                cwd=link_path.parent,
                timeout=10.0,
            )
            return res.returncode == 0
        os.symlink(target_path, link_path, target_is_directory=True)
        return True
    except (OSError, subprocess.SubprocessError):
        return False


# ── Python false-green guard ────────────────────────────────────────────────


def _detect_python_package_names(work_dir: Path, configured_name: str | None) -> list[str]:
    if configured_name:
        return [configured_name]
    src_dir = work_dir / "src"
    if not src_dir.is_dir():
        return []
    return sorted(
        child.name
        for child in src_dir.iterdir()
        if child.is_dir() and child.name.isidentifier() and (child / "__init__.py").exists()
    )


def _detect_python_package_name(work_dir: Path, configured_name: str | None) -> str | None:
    """Backward-compatible single-package variant of `_detect_python_package_names`."""
    names = _detect_python_package_names(work_dir, configured_name)
    return names[0] if names else None


_PROBE_MARKER = "OHBROS_IMPORT_PROBE="
# Uses ONLY already-loaded modules (os/sys/importlib) so a stray `json.py` at the repo root (cwd is on
# sys.path for `-c`) cannot hijack the probe; `find_spec` locates packages WITHOUT executing them.
_PROBE_SCRIPT = (
    "import importlib.util, os, sys\n"
    "res = {'prefix': os.path.realpath(sys.prefix), 'packages': {}}\n"
    "for name in [n for n in sys.argv[1].split(',') if n]:\n"
    "    rec = {'locations': [], 'error': None}\n"
    "    try:\n"
    "        spec = importlib.util.find_spec(name)\n"
    "    except Exception as exc:\n"
    "        spec = None\n"
    "        rec['error'] = type(exc).__name__ + ': ' + str(exc)\n"
    "    if spec is None:\n"
    "        rec['error'] = rec['error'] or 'module not found'\n"
    "    else:\n"
    "        locs = list(spec.submodule_search_locations or [])\n"
    "        if spec.origin and os.path.isabs(spec.origin):\n"
    "            locs.insert(0, spec.origin)\n"
    "        rec['raw_locations'] = [os.path.abspath(p) for p in locs]\n"
    "        rec['locations'] = [os.path.realpath(p) for p in locs]\n"
    "    res['packages'][name] = rec\n"
    f"print({_PROBE_MARKER!r} + ascii(res))\n"
)


_LAST_EDITABLE_PROBE_SOURCES = threading.local()


def verify_python_editable_root(
    work_dir: Path,
    package_name: str | None = None,
    *,
    project_root: Path | None = None,
) -> tuple[bool, str]:
    """Hard anti-false-green guard: the worktree venv must resolve every package INSIDE `work_dir`.

    Fails when: `.venv` is a symlink/junction (shared environment); the venv's `sys.prefix` lives outside
    the worktree; any probed package (or namespace-package portion) resolves outside the worktree (e.g. an
    editable `.pth` still pointing at the main repo's `src/`); or no probed package is importable at all.
    The probe runs with the same isolated environment as verification checks, so an inherited
    `PYTHONPATH` can neither fake a pass nor fake a failure.
    """
    _LAST_EDITABLE_PROBE_SOURCES.result = None
    venv_dir = work_dir / ".venv"
    if is_reparse_or_symlink(venv_dir):
        target = os.path.realpath(venv_dir)
        return (
            False,
            f"FALSE-GREEN GUARD TRIGGERED: worktree '.venv' is a symlink/junction to '{target}'! "
            "Never share the main repo .venv.",
        )

    pkgs = _detect_python_package_names(work_dir, package_name)
    if not pkgs:
        _LAST_EDITABLE_PROBE_SOURCES.result = {"packages": [], "sources": []}
        return True, "no src/<pkg> detected"
    py_exe = worktree_venv_bin(work_dir) / ("python.exe" if IS_WINDOWS else "python")
    if not py_exe.exists():
        return True, "no local .venv yet"

    probe_cmd = f"exec(bytes.fromhex({_PROBE_SCRIPT.encode('utf-8').hex()!r}).decode('utf-8'))"
    env = build_isolated_env(work_dir=work_dir, project_root=project_root)
    try:
        res = _run_cmd([str(py_exe), "-c", probe_cmd, ",".join(pkgs)], cwd=work_dir, env=env, timeout=30.0)
    except (OSError, subprocess.SubprocessError) as exc:
        return False, f"Import probe for {pkgs} could not run in hydrated .venv: {exc}"
    marker_line = next(
        (ln for ln in reversed((res.stdout or "").splitlines()) if ln.startswith(_PROBE_MARKER)), None
    )
    if res.returncode != 0 or marker_line is None:
        return False, f"Failed probing {pkgs} in hydrated .venv: {(res.stderr or res.stdout).strip()[:200]}"
    try:
        data = ast.literal_eval(marker_line[len(_PROBE_MARKER) :])
    except (ValueError, SyntaxError) as exc:
        return False, f"Unparseable import probe output: {exc}"

    resolved_work = Path(os.path.realpath(work_dir))
    prefix = str(data.get("prefix") or "")
    if not prefix or not is_path_within(prefix, resolved_work):
        return (
            False,
            f"FALSE-GREEN GUARD TRIGGERED: worktree interpreter sys.prefix '{prefix}' is OUTSIDE "
            f"worktree '{resolved_work}'! Never share main repo .venv.",
        )

    resolved, missing, verified_sources, seen_sources, unverifiable_source = [], [], [], set(), False
    for pkg in pkgs:
        rec = data.get("packages", {}).get(pkg) or {}
        locations = [str(x) for x in rec.get("locations") or []]
        raw_locations = [str(x) for x in rec.get("raw_locations") or locations]
        if len(raw_locations) != len(locations):
            unverifiable_source = True
            raw_locations = locations
        if rec.get("error") or not locations:
            missing.append(f"{pkg} ({rec.get('error') or 'no location'})")
            continue
        outside = [loc for loc in locations if not is_path_within(loc, resolved_work)]
        if outside:
            return (
                False,
                f"FALSE-GREEN GUARD TRIGGERED: package '{pkg}' imported from '{outside[0]}' "
                f"which is OUTSIDE worktree '{resolved_work}'! Never share main repo .venv.",
            )
        for raw_loc, loc in zip(raw_locations, locations):
            if os.path.normcase(os.path.realpath(raw_loc)) != os.path.normcase(loc):
                unverifiable_source = True
                continue
            key = (_norm(loc), os.path.normcase(raw_loc))
            if key in seen_sources:
                continue
            seen_sources.add(key)
            try:
                st = os.lstat(loc)
            except OSError:
                unverifiable_source = True
                continue
            if not _is_reparse_stat(st) and (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode)):
                verified_sources.append(
                    {"path": loc, "raw_path": raw_loc, "is_dir": stat.S_ISDIR(st.st_mode)}
                )
            else:
                unverifiable_source = True
        resolved.append(f"{pkg} -> {locations[0]}")

    if missing and (package_name or not resolved):
        return False, f"Failed importing {', '.join(missing)} in hydrated .venv"
    detail = "; ".join(resolved)
    if missing:
        detail += f" (not importable, ignored: {', '.join(missing)})"
    _LAST_EDITABLE_PROBE_SOURCES.result = (
        {"packages": list(pkgs), "sources": verified_sources}
        if not missing and not unverifiable_source and not any("." in p for p in pkgs) and verified_sources
        else None
    )
    return True, detail


def _editable_verified_sources_valid(work_dir: Path, package_name: str | None, trust_data: dict[str, Any]) -> bool:
    """Confirm every module/package source verified by the cached editable-root probe still exists safely."""
    live_pkgs = _detect_python_package_names(work_dir, package_name)
    cached_pkgs, cached_sources = trust_data.get("editable_packages"), trust_data.get("editable_verified_sources")
    if any("." in p for p in live_pkgs) or not isinstance(cached_pkgs, list) or not isinstance(cached_sources, list):
        return False
    if not all(isinstance(p, str) for p in cached_pkgs) or cached_pkgs != live_pkgs:
        return False
    if not live_pkgs:
        return len(cached_sources) == 0
    if not cached_sources:
        return False
    try:
        work_real = Path(os.path.realpath(work_dir))
    except OSError:
        return False
    for entry in cached_sources:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("path"), str)
            or not entry["path"]
            or not isinstance(entry.get("raw_path"), str)
            or not entry["raw_path"]
            or not isinstance(entry.get("is_dir"), bool)
        ):
            return False
        p, raw_p, is_dir = Path(entry["path"]), Path(entry["raw_path"]), entry["is_dir"]
        try:
            if not p.is_absolute() or not is_path_within(p, work_real) or _has_reparse_component_inside(work_real, p):
                return False
            st = os.lstat(p)
            if stat.S_ISLNK(st.st_mode) or is_reparse_or_symlink(p) or not is_path_within(os.path.realpath(p), work_real):
                return False
            if (not stat.S_ISDIR(st.st_mode)) if is_dir else (not stat.S_ISREG(st.st_mode)):
                return False
            if (
                not raw_p.is_absolute()
                or not (
                    is_path_within(raw_p, work_real)
                    or is_path_within(raw_p, Path(os.path.abspath(work_dir)))
                )
            ):
                return False
            st_raw = os.stat(raw_p)
            if (not stat.S_ISDIR(st_raw.st_mode)) if is_dir else (not stat.S_ISREG(st_raw.st_mode)):
                return False
            if os.path.normcase(os.path.realpath(raw_p)) != os.path.normcase(str(p)):
                return False
        except (OSError, ValueError):
            return False
    return True


# ── Hydration ───────────────────────────────────────────────────────────────

_HYDRATED_ENV_DIRS = (".venv", "node_modules", ".oh-bros-cargo-target")


def _capture_reparse_target_identity(target_path: Path) -> dict[str, Any] | None:
    """Capture immutable final-target identity iff `target_path` itself is NOT a symlink/reparse point."""
    try:
        if is_reparse_or_symlink(target_path):
            return None
        real_str = os.path.realpath(target_path)
        real_path = Path(real_str)
        if is_reparse_or_symlink(real_path):
            return None
        st = os.lstat(target_path)
        st_real = os.lstat(real_path)
        if stat.S_ISLNK(st.st_mode) or stat.S_ISLNK(st_real.st_mode):
            return None
        if not os.path.samestat(st, st_real):
            return None
    except OSError:
        return None
    norm_real = _norm_link_target(real_str)
    if not norm_real:
        return None
    return {
        "target_realpath": norm_real,
        "target_dev": int(st.st_dev),
        "target_ino": int(st.st_ino),
        "target_is_dir": bool(stat.S_ISDIR(st.st_mode)),
    }


def _has_reparse_component_inside(root: Path, target: Path) -> bool:
    """True if `target` or any parent component inside `root` is a symlink/reparse point (or unreadable)."""
    try:
        rel_parts = target.relative_to(root).parts
    except ValueError:
        return True
    cur = root
    for part in rel_parts:
        cur = cur / part
        try:
            if is_reparse_or_symlink(cur):
                return True
        except OSError:
            return True
    return False


def _has_executable_pth_files(work_dir: Path) -> bool:
    """True when a `.pth` may execute code (`import ...`) or add a search root outside `work_dir`.

    Fails CLOSED: a symlink/reparse `.pth`, a non-regular or oversized file, or ANY `OSError`/`ValueError` returns True.
    """
    venv = work_dir / ".venv"
    site_dirs = [venv / "site-packages", venv / "Lib" / "site-packages", venv / "lib" / "site-packages"]
    try:
        site_dirs.extend(sorted((venv / "lib").glob("python*/site-packages")))
    except OSError:
        pass
    try:
        work_real = os.path.realpath(work_dir)
        for site in site_dirs:
            try:
                if is_reparse_or_symlink(site):
                    return True
                if not site.is_dir():
                    continue
                with os.scandir(site) as it:
                    pths = [Path(de.path) for de in it if de.name.lower().endswith(".pth")]
            except OSError:
                return True
            for pth in pths:
                try:
                    if is_reparse_or_symlink(pth):
                        return True  # target content is outside the hashed tree: never trust it
                    fh = _open_regular_pth(pth)
                    if fh is None:
                        return True
                    with fh:
                        data = fh.read(_PTH_HASH_MAX_BYTES + 1)
                    if len(data) > _PTH_HASH_MAX_BYTES:
                        return True
                except OSError:
                    return True
                for line in data.decode("utf-8", errors="replace").splitlines():
                    stripped = line.strip()
                    if not stripped or stripped.startswith("#"):
                        continue
                    if stripped.startswith(("import ", "import\t")):
                        return True
                    entry = Path(stripped) if os.path.isabs(stripped) else (site / stripped)
                    if not is_path_within(os.path.realpath(entry), work_real):
                        return True
    except (OSError, ValueError):
        return True
    return False


def _cached_env_links_valid(
    work_dir: Path,
    raw_targets: dict[Any, Any],
    raw_identities: dict[Any, Any] | None = None,
) -> bool:
    """Every cached link must still exist, keep its recorded target, and match its recorded target identity."""
    for rel, expected in raw_targets.items():
        full = work_dir / str(rel)
        try:
            if not os.path.lexists(full):
                return False
            if _norm_link_target(os.readlink(full)) != str(expected):
                return False
            if raw_identities is not None:
                expected_identity = raw_identities.get(rel)
                if not isinstance(expected_identity, dict):
                    return False
                if _capture_reparse_target_identity(Path(os.path.realpath(full))) != expected_identity:
                    return False
        except OSError:
            return False
    return True


def _collect_env_reparse_info(
    work_dir: Path, env_dirs: tuple[str, ...] = _HYDRATED_ENV_DIRS,
) -> tuple[dict[str, str], dict[str, dict[str, Any]]]:
    """Record normalized link targets and final target identities inside real hydrated env dirs."""
    recorded: dict[str, str] = {}
    identities: dict[str, dict[str, Any]] = {}
    for env_name in env_dirs:
        env_dir = work_dir / env_name
        if not env_dir.is_dir() or is_reparse_or_symlink(env_dir):
            continue
        for dirpath, dirnames, filenames in os.walk(env_dir, followlinks=False):
            dp = Path(dirpath)
            for d in list(dirnames):
                full = dp / d
                if is_reparse_or_symlink(full):
                    rel = full.relative_to(work_dir).as_posix()
                    try:
                        raw_target = os.readlink(full)
                        norm_target = _norm_link_target(raw_target)
                        clean_t = _strip_extended_fs_prefix(raw_target)
                        t_path = Path(clean_t) if os.path.isabs(clean_t) else (full.parent / clean_t)
                        ident = _capture_reparse_target_identity(t_path)
                        if norm_target and ident is not None:
                            recorded[rel] = norm_target
                            identities[rel] = ident
                    except OSError:
                        pass
                    dirnames.remove(d)
            for f in filenames:
                full = dp / f
                if is_reparse_or_symlink(full):
                    rel = full.relative_to(work_dir).as_posix()
                    try:
                        raw_target = os.readlink(full)
                        norm_target = _norm_link_target(raw_target)
                        clean_t = _strip_extended_fs_prefix(raw_target)
                        t_path = Path(clean_t) if os.path.isabs(clean_t) else (full.parent / clean_t)
                        ident = _capture_reparse_target_identity(t_path)
                        if norm_target and ident is not None:
                            recorded[rel] = norm_target
                            identities[rel] = ident
                    except OSError:
                        pass
    return recorded, identities


def _collect_env_reparse_targets(work_dir: Path) -> dict[str, str]:
    """Record normalized link targets for all symlinks/junctions inside real hydrated env directories."""
    recorded, _ = _collect_env_reparse_info(work_dir)
    return recorded


def _is_git_worktree_root(work_dir: Path) -> bool:
    res = _run_git(work_dir, ["rev-parse", "--show-toplevel"])
    if res.returncode != 0 or not res.stdout.strip():
        return False
    top = res.stdout.strip()
    return is_path_within(work_dir, top) and is_path_within(top, work_dir)


def _is_git_tracked(work_dir: Path, clean_rel: str) -> bool:
    """Return True if tracked in Git (or fail closed on git errors; only rc == 1 means untracked)."""
    res = _run_git(work_dir, ["--literal-pathspecs", "ls-files", "--error-unmatch", "--", clean_rel])
    return res.returncode != 1


def _prior_copied_env_files(attempt_dir: Path) -> set[str]:
    """Collect `copied_env_files` recorded in prior attempt manifests under `attempt_dir.parent`."""
    parent = attempt_dir.parent
    if not parent.is_dir():
        return set()
    prior: set[str] = set()
    try:
        children = sorted(parent.iterdir())
    except OSError:
        return prior
    for child in children:
        if not child.is_dir() or is_reparse_or_symlink(child):
            continue
        mf = child / "hydration_manifest.json"
        if not mf.is_file() or is_reparse_or_symlink(mf):
            continue
        try:
            data = json.loads(mf.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(data, dict) and isinstance(data.get("copied_env_files"), list):
            for item in data["copied_env_files"]:
                if isinstance(item, str) and item.strip():
                    prior.add(item.strip().replace("\\", "/").lstrip("/"))
    return prior


def hydrate_workspace(
    *,
    project_root: Path,
    work_dir: Path,
    read_only: bool,
    attempt_dir: Path,
    contract: ProjectContract | None = None,
    reused_worktree: bool = False,
) -> HydrationResult:
    """Hydrate dependencies inside `work_dir` according to `.oh-bros.yaml` / lockfiles."""
    contract = contract or load_project_contract(project_root)
    result = HydrationResult()
    hcfg = contract.hydration
    # Stamp state shared by the Python hydration block and the final env-link collection pass.
    stamp_dirty = False
    editable_root_verified = False
    editable_packages: list[str] | None = None
    editable_verified_sources: list[dict[str, Any]] | None = None
    stamp_env_info: tuple[dict[str, str], dict[str, dict[str, Any]]] | None = None
    trust_data: dict[str, Any] | None = None
    py_hydration_active = False
    node_hydration_active = False
    warm_hit = False
    pre_venv_targets: dict[str, str] = {}
    pre_venv_identities: dict[str, dict[str, Any]] = {}
    post_venv_targets: dict[str, str] = {}
    post_venv_identities: dict[str, dict[str, Any]] = {}
    pre_node_targets: dict[str, str] = {}
    pre_node_identities: dict[str, dict[str, Any]] = {}
    post_node_targets: dict[str, str] = {}
    post_node_identities: dict[str, dict[str, Any]] = {}

    if hcfg.mode == "none":
        return result

    if hcfg.mode != "custom":
        # 1. Python hydration (NEVER share .venv!)
        py_strat = hcfg.python.strategy
        has_uv_lock = (work_dir / "uv.lock").exists() and (work_dir / "pyproject.toml").exists()
        if py_strat == "uv_sync" or (py_strat == "auto" and has_uv_lock):
            uv_bin = shutil.which("uv")
            if uv_bin:
                py_hydration_active = True
                if is_reparse_or_symlink(work_dir / ".venv"):
                    result.ok = False
                    result.error = (
                        "FALSE-GREEN GUARD TRIGGERED: worktree '.venv' is a symlink/junction before uv sync; "
                        "refusing to hydrate into a shared environment."
                    )
                    return result
                # Isolated env: an inherited UV_PROJECT_ENVIRONMENT / VIRTUAL_ENV would make uv sync into (and
                # re-point) a SHARED environment instead of `<work_dir>/.venv`.
                stamp_data = _read_hydrate_stamp(work_dir, contract)
                trust_data = (
                    _read_hydrate_trust(work_dir, stamp_data) if stamp_data is not None else None
                )
                # Warm hit needs BOTH the Hub-owned trust record (outside `work_dir`) and the stamp:
                # a forged `.venv` stamp alone must never skip `uv sync`.
                warm_hit = stamp_data is not None and trust_data is not None
                live_head = _read_worktree_head(work_dir)
                if warm_hit:
                    # Trust ONLY the Hub-owned record keyed by the live core digest; the worker-writable
                    # `.venv` stamp cannot forge security fields.
                    assert stamp_data is not None and trust_data is not None
                    result.steps_run.append("uv_sync:warm_hit")
                    if trust_data is not None:
                        raw_targets = trust_data.get("allowed_reparse_targets")
                        raw_identities = trust_data.get("allowed_reparse_target_identities")
                        # The core digest only covers `.venv/`; a Node/Cargo env symlink can have changed
                        # since the trust record was written, so cached link metadata is trusted only when no
                        # other hydrated env dir exists. Otherwise `_collect_env_reparse_info` runs fresh.
                        other_env_dir_exists = any(
                            os.path.lexists(work_dir / name) for name in _HYDRATED_ENV_DIRS if name != ".venv"
                        )
                        if (
                            isinstance(raw_targets, dict)
                            and isinstance(raw_identities, dict)
                            and not other_env_dir_exists
                            and _cached_env_links_valid(work_dir, raw_targets, raw_identities)
                        ):
                            stamp_env_info = (
                                {str(k): str(v) for k, v in raw_targets.items()},
                                {str(k): dict(v) for k, v in raw_identities.items() if isinstance(v, dict)},
                            )
                else:
                    pre_venv_targets, pre_venv_identities = _collect_env_reparse_info(
                        work_dir, env_dirs=(".venv",)
                    )
                    sync_env = build_isolated_env(work_dir=work_dir, project_root=project_root)
                    try:
                        args = [uv_bin, "sync", *hcfg.python.extra_args]
                        res = _run_cmd(args, cwd=work_dir, env=sync_env, timeout=180.0)
                        if res.returncode != 0:
                            # Retry without --frozen if lockfile is absent
                            if "--frozen" in hcfg.python.extra_args and not (work_dir / "uv.lock").exists():
                                fallback_args = [uv_bin, "sync"]
                                res = _run_cmd(fallback_args, cwd=work_dir, env=sync_env, timeout=180.0)
                    except subprocess.TimeoutExpired:
                        result.ok = False
                        result.error = "Python uv sync timed out after 180s."
                        return result
                    if res.returncode != 0:
                        result.ok = False
                        result.error = f"Python uv sync failed: {(res.stderr or res.stdout).strip()[:300]}"
                        return result
                    result.steps_run.append("python:uv_sync")
                    post_venv_targets, post_venv_identities = _collect_env_reparse_info(
                        work_dir, env_dirs=(".venv",)
                    )
                    stamp_dirty = True
                if hcfg.python.verify_editable_root:
                    if (
                        warm_hit
                        and not reused_worktree
                        and trust_data is not None
                        and trust_data.get("editable_root_verified") is True
                        and bool(live_head)
                        and trust_data.get("head") == live_head
                        and (IS_WINDOWS or os.access(worktree_venv_bin(work_dir) / "python", os.X_OK))
                        and not _has_executable_pth_files(work_dir)
                        and _editable_verified_sources_valid(work_dir, hcfg.python.package_import_name, trust_data)
                    ):
                        editable_root_verified = True
                        editable_packages = list(trust_data["editable_packages"])
                        editable_verified_sources = list(trust_data["editable_verified_sources"])
                        result.steps_run.append("python:editable_root_verified")
                    else:
                        _LAST_EDITABLE_PROBE_SOURCES.result = None
                        result.editable_probe_ran = True
                        ok_root, detail = verify_python_editable_root(
                            work_dir, hcfg.python.package_import_name, project_root=project_root
                        )
                        if not ok_root:
                            result.ok = False
                            result.error = detail
                            return result
                        editable_root_verified = True
                        probe_meta = getattr(_LAST_EDITABLE_PROBE_SOURCES, "result", None)
                        if isinstance(probe_meta, dict):
                            editable_packages = list(probe_meta["packages"])
                            editable_verified_sources = list(probe_meta["sources"])
                        elif not _detect_python_package_names(work_dir, hcfg.python.package_import_name):
                            editable_packages, editable_verified_sources = [], []
                        else:
                            editable_packages = editable_verified_sources = None
                        stamp_dirty = True
                        result.steps_run.append("python:editable_root_verified")

        # 2. Node hydration
        node_strat = hcfg.node.strategy
        has_pnpm = (work_dir / "pnpm-lock.yaml").exists()
        has_npm = (work_dir / "package-lock.json").exists()
        node_hydration_active = (
            node_strat in ("npm_ci", "pnpm_offline")
            or (node_strat == "auto" and (has_pnpm or has_npm))
        )
        main_nm = project_root / "node_modules"
        wt_nm = work_dir / "node_modules"
        node_env = build_isolated_env(work_dir=work_dir, project_root=project_root)

        try:
            if read_only and hcfg.node.readonly_junction and os.path.lexists(main_nm):
                main_nm_safe = False
                try:
                    main_nm_safe = (
                        not _has_reparse_component_inside(project_root, main_nm)
                        and main_nm.is_dir()
                    )
                except OSError:
                    main_nm_safe = False
                if main_nm_safe:
                    target_identity = _capture_reparse_target_identity(main_nm)
                    if target_identity is not None and target_identity.get("target_is_dir") is True:
                        resolved_nm = Path(os.path.realpath(main_nm))
                        expected_norm = _norm_link_target(str(resolved_nm))
                        if expected_norm and not is_reparse_or_symlink(resolved_nm):
                            if not os.path.lexists(wt_nm):
                                if _create_readonly_link(wt_nm, resolved_nm):
                                    try:
                                        norm_target = _norm_link_target(os.readlink(wt_nm))
                                        st_link = os.stat(wt_nm)
                                        link_matches = (
                                            bool(norm_target)
                                            and int(st_link.st_dev) == target_identity["target_dev"]
                                            and int(st_link.st_ino) == target_identity["target_ino"]
                                            and stat.S_ISDIR(st_link.st_mode)
                                        )
                                    except OSError:
                                        norm_target = ""
                                        link_matches = False
                                    if link_matches:
                                        result.allowed_reparse.add("node_modules")
                                        result.allowed_reparse_targets["node_modules"] = norm_target
                                        result.allowed_reparse_target_identities["node_modules"] = dict(
                                            target_identity
                                        )
                                        result.manifest_entries.append(
                                            {
                                                "rel_path": "node_modules",
                                                "resolved_target": str(resolved_nm),
                                                "normalized_target": norm_target,
                                                "purpose": "readonly_node_modules_cache",
                                                **target_identity,
                                            }
                                        )
                                        result.steps_run.append("node:readonly_junction")
                            elif is_reparse_or_symlink(wt_nm):
                                try:
                                    actual_norm = _norm_link_target(os.readlink(wt_nm))
                                    st_link = os.stat(wt_nm)
                                    existing_matches = (
                                        actual_norm == expected_norm
                                        and int(st_link.st_dev) == target_identity["target_dev"]
                                        and int(st_link.st_ino) == target_identity["target_ino"]
                                        and stat.S_ISDIR(st_link.st_mode)
                                    )
                                except OSError:
                                    actual_norm = ""
                                    existing_matches = False
                                if existing_matches:
                                    result.allowed_reparse.add("node_modules")
                                    result.allowed_reparse_targets["node_modules"] = actual_norm
                                    result.allowed_reparse_target_identities["node_modules"] = dict(
                                        target_identity
                                    )
                                    result.manifest_entries.append(
                                        {
                                            "rel_path": "node_modules",
                                            "resolved_target": str(resolved_nm),
                                            "normalized_target": actual_norm,
                                            "purpose": "readonly_node_modules_cache",
                                            **target_identity,
                                        }
                                    )
            elif not os.path.lexists(wt_nm):
                pre_node_targets, pre_node_identities = _collect_env_reparse_info(
                    work_dir, env_dirs=("node_modules",)
                )
                if node_strat == "pnpm_offline" or (node_strat == "auto" and has_pnpm):
                    pnpm = shutil.which("pnpm")
                    if pnpm:
                        res = _run_cmd(
                            [pnpm, "install", "--frozen-lockfile", "--prefer-offline"],
                            cwd=work_dir,
                            env=node_env,
                            timeout=180.0,
                        )
                        if res.returncode != 0:
                            result.ok = False
                            result.error = f"pnpm install failed: {(res.stderr or res.stdout).strip()[:300]}"
                            return result
                        result.steps_run.append("node:pnpm_offline")
                        post_node_targets, post_node_identities = _collect_env_reparse_info(
                            work_dir, env_dirs=("node_modules",)
                        )
                elif node_strat == "npm_ci" or (node_strat == "auto" and has_npm):
                    npm = shutil.which("npm")
                    if npm:
                        res = _run_cmd([npm, "ci", "--prefer-offline"], cwd=work_dir, env=node_env, timeout=180.0)
                        if res.returncode != 0:
                            result.ok = False
                            result.error = f"npm ci failed: {(res.stderr or res.stdout).strip()[:300]}"
                            return result
                        result.steps_run.append("node:npm_ci")
                        post_node_targets, post_node_identities = _collect_env_reparse_info(
                            work_dir, env_dirs=("node_modules",)
                        )
        except subprocess.TimeoutExpired:
            result.ok = False
            result.error = "Node dependency hydration timed out after 180s."
            return result
        if any(step.startswith("node:") for step in result.steps_run):
            # `npm ci` lifecycle scripts can create links and re-point the editable install: the
            # pre-Node verdict is stale, so the Hub trust record must never cache it as verified.
            editable_root_verified = False
            editable_packages = editable_verified_sources = None
            # A link may have been created/changed after the stamp's cached walk: recollect (fail-closed).
            stamp_env_info = None
            stamp_dirty = True

        # 3. Rust isolated CARGO_TARGET_DIR
        if hcfg.rust.isolated_target_dir and (work_dir / "Cargo.toml").exists():
            target_dir = work_dir / ".oh-bros-cargo-target"
            result.extra_env["CARGO_TARGET_DIR"] = str(target_dir)
            if shutil.which("sccache"):
                result.extra_env["RUSTC_WRAPPER"] = "sccache"
            result.steps_run.append("rust:isolated_target_dir")

    # 4. Custom commands from .oh-bros.yaml (quote-preserving shell + isolated env + hydration extras)
    pre_custom_targets, pre_custom_identities = (
        _collect_env_reparse_info(work_dir) if hcfg.custom_commands else ({}, {})
    )
    custom_env = build_isolated_env(work_dir=work_dir, project_root=project_root)
    custom_env.update(result.extra_env)
    for cmd in hcfg.custom_commands:
        try:
            res = _run_cmd(build_shell_invocation(cmd), cwd=work_dir, env=custom_env, timeout=180.0)
        except subprocess.TimeoutExpired:
            result.ok = False
            result.error = f"Custom hydration cmd `{cmd}` timed out after 180s."
            return result
        if res.returncode != 0:
            result.ok = False
            result.error = f"Custom hydration cmd `{cmd}` failed: {(res.stderr or res.stdout).strip()[:300]}"
            return result
        result.steps_run.append(f"custom:{cmd[:40]}")
    if hcfg.custom_commands:
        # Custom commands can create links and re-point the editable install/HEAD: never cache
        # a pre-command verdict or the stamp's cached link walk.
        editable_root_verified = False
        editable_packages = editable_verified_sources = None
        stamp_env_info = None
        stamp_dirty = True

    # 5. Explicitly allowlisted non-secret config files (NEVER copies `.env` by default!)
    if contract.env_files_copy_allowlist:
        is_git_wt = _is_git_worktree_root(work_dir)
        prior_copied = set() if is_git_wt else _prior_copied_env_files(attempt_dir)
        for rel in contract.env_files_copy_allowlist:
            clean_rel = rel.strip().replace("\\", "/").lstrip("/")
            if not clean_rel or _is_unsafe_rel(clean_rel):
                continue
            src = resolve_inside(project_root, clean_rel)
            dst = resolve_inside(work_dir, clean_rel)
            if src is None or dst is None or not (is_path_within(src, project_root) and is_path_within(dst, work_dir)):
                continue
            if not src.is_file() or is_reparse_or_symlink(src):
                continue
            if not os.path.lexists(dst):
                if is_git_wt and _is_git_tracked(work_dir, clean_rel):
                    continue
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dst)
                if clean_rel not in result.copied_env_files:
                    result.copied_env_files.append(clean_rel)
            elif dst.is_file() and not is_reparse_or_symlink(dst):
                try:
                    same_bytes = dst.read_bytes() == src.read_bytes()
                except OSError:
                    same_bytes = False
                if not same_bytes:
                    continue
                eligible = (not _is_git_tracked(work_dir, clean_rel)) if is_git_wt else (clean_rel in prior_copied)
                if eligible and clean_rel not in result.copied_env_files:
                    result.copied_env_files.append(clean_rel)

    # 6. Record all links inside real hydrated `.venv/`, `node_modules/`, `.oh-bros-cargo-target/`
    #    ONLY when full target identity capture succeeded. A warm hit reuses the walk cached in its stamp.
    hydration_active = (
        py_hydration_active
        or node_hydration_active
        or any(step.startswith("node:") for step in result.steps_run)
        or bool(hcfg.custom_commands)
    )
    if stamp_env_info is not None:
        env_targets, env_identities = stamp_env_info
    else:
        env_targets, env_identities = _collect_env_reparse_info(work_dir)
        if warm_hit and py_hydration_active:
            stamp_dirty = True  # old stamp without cached link metadata -> upgrade it
        # A link is self-proving only inside an env dir hydrated in THIS call. Untouched dirs can still
        # hold links left by a crashed borrower, so trust only recorded identities or work_dir-contained
        # targets; never promote an unverified external link into the result or the Hub trust record.
        # With NO hydration active (bare worktree), preserve the historical behavior of recording the
        # pre-spawn baseline links returned by `_collect_env_reparse_info` as-is.
        venv_installed = "python:uv_sync" in result.steps_run
        node_installed = any(step.startswith("node:") for step in result.steps_run)
        # Hub-owned approvals survive Python stamp drift (e.g. a lockfile change forces a cold uv sync but
        # must not revoke an external store link that still matches its exact target + inode identity).
        recorded_targets, recorded_identities = _read_hydrate_link_trust(work_dir)
        for rel in list(env_targets) if hydration_active else []:
            ident = env_identities.get(rel)
            if ident is None:
                continue
            in_venv = rel == ".venv" or rel.startswith(".venv/")
            in_node = rel == "node_modules" or rel.startswith("node_modules/")
            # An install step proves only links whose target/identity it actually changed. A pre-existing
            # external link left by a crashed borrower must not be laundered by an unrelated `uv sync`.
            fresh_install_link = (
                in_venv
                and venv_installed
                and (
                    pre_venv_targets.get(rel) != post_venv_targets.get(rel)
                    or pre_venv_identities.get(rel) != post_venv_identities.get(rel)
                )
                and env_targets[rel] == post_venv_targets.get(rel)
                and ident == post_venv_identities.get(rel)
            ) or (
                in_node
                and node_installed
                and (
                    pre_node_targets.get(rel) != post_node_targets.get(rel)
                    or pre_node_identities.get(rel) != post_node_identities.get(rel)
                )
                and env_targets[rel] == post_node_targets.get(rel)
                and ident == post_node_identities.get(rel)
            )
            if fresh_install_link:
                continue
            # Custom commands may authorize only links they created/changed; a read-only command
            # (e.g. `echo ok`) must never vouch for untouched pre-existing external links.
            if hcfg.custom_commands and (
                pre_custom_targets.get(rel) != env_targets[rel]
                or pre_custom_identities.get(rel) != ident
            ):
                continue
            recorded_ident = recorded_identities.get(rel)
            recorded_match = (
                recorded_targets.get(rel) == env_targets[rel]
                and isinstance(recorded_ident, dict)
                and recorded_ident == ident
            )
            try:
                target_real = os.path.realpath(work_dir / rel)
            except (OSError, ValueError):
                target_real = str(ident.get("target_realpath") or "")
            if recorded_match or (
                is_path_within(target_real, work_dir) and not is_path_within(work_dir, target_real)
            ):
                continue
            env_targets.pop(rel, None)
            env_identities.pop(rel, None)
    for rel, target_norm in env_targets.items():
        ident = env_identities.get(rel)
        if not target_norm or ident is None:
            continue
        if rel not in result.allowed_reparse_targets:
            result.allowed_reparse.add(rel)
            result.allowed_reparse_targets[rel] = target_norm
            result.allowed_reparse_target_identities[rel] = ident

    # The stamp is written only after every guard (including editable-root verification) succeeded;
    # reused worktrees may hold uncommitted layout edits and must never publish Hub trust metadata.
    if stamp_dirty and py_hydration_active and not reused_worktree and (work_dir / ".venv").is_dir() and not is_reparse_or_symlink(work_dir / ".venv"):
        _write_hydrate_stamp(
            work_dir,
            contract,
            editable_root_verified=editable_root_verified,
            editable_packages=editable_packages,
            editable_verified_sources=editable_verified_sources,
            env_reparse_info=(env_targets, env_identities),
        )
    elif hydration_active and not reused_worktree and (
        any(step.startswith("node:") for step in result.steps_run) or bool(hcfg.custom_commands)
    ):
        # Pure Node/custom slots have no Python stamp to piggyback on; persist their Hub-approved external
        # store links so a warm slot reuse does not silently drop them on the next filtering pass.
        _write_hydrate_link_trust(work_dir, env_targets, env_identities)

    # Persist manifest OUTSIDE worktree so it never pollutes git diff
    manifest_path = attempt_dir / "hydration_manifest.json"
    write_text_atomic(
        manifest_path,
        json.dumps(
            {
                "steps_run": result.steps_run,
                "allowed_reparse": result.manifest_entries,
                "allowed_reparse_targets": result.allowed_reparse_targets,
                "allowed_reparse_target_identities": result.allowed_reparse_target_identities,
                "copied_env_files": result.copied_env_files,
                "extra_env_keys": sorted(result.extra_env.keys()),
            },
            indent=2,
            ensure_ascii=False,
        ),
    )
    result.manifest_path = manifest_path
    return result


# ── `.env` least-privilege loader & redaction ───────────────────────────────

_DQ_ESCAPES = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"', "'": "'", "a": "\a", "b": "\b", "f": "\f", "v": "\v"}


def _find_closing_quote(body: str, quote: str) -> int:
    i = 0
    while i < len(body):
        ch = body[i]
        if quote == '"' and ch == "\\":
            i += 2
            continue
        if ch == quote:
            return i
        i += 1
    return -1


def _unescape_double_quoted(value: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value) and value[i + 1] in _DQ_ESCAPES:
            out.append(_DQ_ESCAPES[value[i + 1]])
            i += 2
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _strip_inline_comment(value: str) -> str:
    m = re.search(r"\s#", value)
    return value[: m.start()] if m else value


def parse_dotenv_text(text: str) -> dict[str, str]:
    """Parse dotenv content: `export` prefixes, inline `# comments` on unquoted values, single quotes
    (literal), double quotes (escapes) and multi-line quoted values such as PEM keys."""
    out: dict[str, str] = {}
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        m = _ENV_LINE_RE.match(line)
        if not m:
            continue
        key, rest = m.group(1), m.group(2).strip()
        if rest[:1] in ('"', "'"):
            quote = rest[0]
            body = rest[1:]
            closing = _find_closing_quote(body, quote)
            j = i
            while closing < 0 and j < len(lines):
                body += "\n" + lines[j]
                j += 1
                closing = _find_closing_quote(body, quote)
            if closing < 0:
                # Unterminated quote: keep the first line only (don't swallow the rest of the file)
                value = rest[1:].strip()
            else:
                value = body[:closing]
                i = j
            if quote == '"':
                value = _unescape_double_quoted(value)
        else:
            value = _strip_inline_comment(rest).strip()
        out[key] = value
    return out


def parse_dotenv_file(dotenv_path: Path) -> dict[str, str]:
    """Parse a standard `.env` file into key-value pairs (UTF-8 with or without BOM)."""
    if not dotenv_path.exists() or not dotenv_path.is_file():
        return {}
    return parse_dotenv_text(dotenv_path.read_text(encoding="utf-8-sig", errors="replace"))


def load_allowed_verification_env(project_root: Path, allowlist: list[str]) -> dict[str, str]:
    """Extract ONLY allowlisted env vars from `<project_root>/.env` for trusted Hub verification."""
    if not allowlist:
        return {}
    parsed = parse_dotenv_file(project_root / ".env")
    return {k: parsed[k] for k in allowlist if k in parsed}


def _secret_variants(val: str) -> set[str]:
    """Encodings in which a secret commonly re-appears in tool output."""
    variants = {
        val,
        json.dumps(val)[1:-1],  # JSON / JS string escaping
        repr(val)[1:-1],  # Python repr escaping
        urllib.parse.quote(val, safe=""),  # URL-encoded (DSNs, query strings)
        urllib.parse.quote_plus(val),
    }
    if "\n" in val or "\r" in val:
        variants.add(val.replace("\r\n", "\n").replace("\n", "\r\n"))
        variants.update(part.strip() for part in re.split(r"\r\n|\r|\n", val))
    return {v for v in variants if len(v) >= MIN_REDACT_LEN}


def redact_secret_values(text: str, injected_env: dict[str, str]) -> str:
    """Mask injected secret values (and their common encodings) in verification logs.

    Longest variants are replaced first so a secret that contains another secret is never left
    half-redacted. Values shorter than `MIN_REDACT_LEN` are not redacted (too noisy to mask safely).
    """
    if not text or not injected_env:
        return text
    variants: set[str] = set()
    for val in injected_env.values():
        if val and len(val) >= MIN_REDACT_LEN:
            variants |= _secret_variants(val)
    out = text
    for variant in sorted(variants, key=len, reverse=True):
        out = out.replace(variant, REDACTION_MARK)
    return out
