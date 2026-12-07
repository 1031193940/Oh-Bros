"""Cross-platform workspace isolation (Git worktrees + non-Git snapshots + scope/reparse guard)."""

from __future__ import annotations

import hashlib
import os
import platform
import shutil
import stat
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

from oh_bros.paths import OhBrosPaths, resolve_worktree_root
from oh_bros.workspace.scope_lock import path_matches_pattern

IS_WINDOWS = platform.system() == "Windows"
_CREATE_NO_WINDOW = 0x08000000 if IS_WINDOWS else 0


def _run_git(cwd: Path, args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
    if sys.platform == "win32":
        return subprocess.run(
            ["git", *args],
            cwd=str(cwd),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            creationflags=_CREATE_NO_WINDOW,
        )
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )


def detect_git_repo(project_root: Path) -> tuple[bool, Path | None, str | None]:
    """Return `(is_git, toplevel_path, head_commit_or_none)`."""
    if not project_root.exists():
        return False, None, None
    res = _run_git(project_root, ["rev-parse", "--show-toplevel"])
    if res.returncode != 0:
        return False, None, None
    top = Path(res.stdout.strip())
    head_res = _run_git(top, ["rev-parse", "HEAD"])
    head = head_res.stdout.strip() if head_res.returncode == 0 else None
    return True, top, head


def is_reparse_or_symlink(path: Path) -> bool:
    """Detect symlinks and Windows NTFS junctions/reparse points without following them."""
    try:
        st = os.lstat(path)
        if stat.S_ISLNK(st.st_mode):
            return True
        if IS_WINDOWS:
            attrs = getattr(st, "st_file_attributes", 0)
            FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
            if attrs & FILE_ATTRIBUTE_REPARSE_POINT:
                return True
    except OSError:
        return False
    return False


_ENV_MANAGED_DIRS = frozenset({".venv", "node_modules", ".oh-bros-cargo-target"})
_SNAPSHOT_SKIP_TOP = (".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__")
_SECRET_SUFFIXES = (".pem", ".key")


def _norm_link_target(target: str) -> str:
    """Normalize symlink/junction target strings across Windows prefixes, slashes, and case."""
    s = target
    low = s.lower()
    if low.startswith(("\\\\?\\unc\\", "\\??\\unc\\", "//?/unc/", "/??/unc/")):
        s = "//" + s[8:]
    elif s.startswith(("\\\\?\\", "\\??\\", "//?/", "/??/")):
        s = s[4:]
    s = s.replace("\\", "/")
    if s.endswith("/") and s not in ("/", "//") and not (len(s) == 3 and s[1:] == ":/"):
        s = s.rstrip("/")
    if IS_WINDOWS:
        s = s.casefold()
    return s


def _strip_extended_fs_prefix(target: str) -> str:
    """Convert Windows extended-length link target prefixes to an OS-resolvable path."""
    low = target.lower()
    if low.startswith(("\\\\?\\unc\\", "\\??\\unc\\")):
        return "\\\\" + target[8:]
    if low.startswith(("//?/unc/", "/??/unc/")):
        return "//" + target[8:]
    if target.startswith(("\\\\?\\", "\\??\\", "//?/", "/??/")):
        return target[4:]
    return target


def _strictly_inside_root(candidate: str, root_real: str) -> bool:
    try:
        resolved = os.path.realpath(candidate)
        c = os.path.normcase(resolved)
        r = os.path.normcase(root_real)
        return os.path.commonpath([c, r]) == r and c != r
    except (OSError, ValueError):
        return False


def _link_resolves_strictly_inside(full: Path, root_real: str) -> bool:
    """Return True iff the link target (even if dangling) resolves strictly inside `root_real`."""
    try:
        raw_target = os.readlink(full)
    except OSError:
        return False
    clean_target = _strip_extended_fs_prefix(raw_target)
    candidate = clean_target if os.path.isabs(clean_target) else os.path.join(str(full.parent), clean_target)
    if not _strictly_inside_root(candidate, root_real):
        return False
    return _strictly_inside_root(str(full), root_real)


def _is_link_allowed(
    full: Path,
    rel: str,
    *,
    root_real: str,
    allowed_rel: set[str],
    norm_targets: dict[str, str] | None,
    inside_real_env: bool,
) -> bool:
    # Strict precedence: if `rel` has an expected target, it MUST match (never fall back to `allowed_rel`).
    if norm_targets is not None and rel in norm_targets:
        try:
            actual = os.readlink(full)
        except OSError:
            return False
        return _norm_link_target(actual) == norm_targets[rel]
    # Links INSIDE a real env dir are allowed ONLY via matching `allowed_targets` (checked above)
    # OR (`allowed_targets is None` AND resolved realpath stays strictly inside `root`), never `allowed_rel`.
    if inside_real_env:
        return norm_targets is None and _link_resolves_strictly_inside(full, root_real)
    if rel in allowed_rel:
        return True
    return False


def scan_reparse_points(
    root: Path,
    allowed_rel_paths: set[str] | None = None,
    *,
    allowed_targets: dict[str, str] | None = None,
) -> list[str]:
    """Walk `root` without following links and report any unauthorized symlinks/junctions."""
    allowed_rel = {p.replace("\\", "/").lstrip("/") for p in (allowed_rel_paths or set())}
    norm_targets: dict[str, str] | None = (
        {k.replace("\\", "/").lstrip("/"): _norm_link_target(v) for k, v in allowed_targets.items()}
        if allowed_targets is not None
        else None
    )
    violations: list[str] = []
    if not root.exists():
        return violations
    root_real = os.path.realpath(root)
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        # Skip .git internal dir
        if ".git" in dirnames:
            dirnames.remove(".git")
        rel_dp_parts = () if dp == root else dp.relative_to(root).parts
        inside_real_env = any(part in _ENV_MANAGED_DIRS for part in rel_dp_parts)
        # Check directories before descending into any reparse point
        for d in list(dirnames):
            full = dp / d
            if is_reparse_or_symlink(full):
                rel = full.relative_to(root).as_posix()
                if not _is_link_allowed(
                    full,
                    rel,
                    root_real=root_real,
                    allowed_rel=allowed_rel,
                    norm_targets=norm_targets,
                    inside_real_env=inside_real_env,
                ):
                    violations.append(rel)
                dirnames.remove(d)
        for f in filenames:
            full = dp / f
            if is_reparse_or_symlink(full):
                rel = full.relative_to(root).as_posix()
                if not _is_link_allowed(
                    full,
                    rel,
                    root_real=root_real,
                    allowed_rel=allowed_rel,
                    norm_targets=norm_targets,
                    inside_real_env=inside_real_env,
                ):
                    violations.append(rel)
    return sorted(violations)


def snapshot_directory_hashes(root: Path) -> dict[str, str]:
    """Capture SHA-256 hashes of all regular files in `root` (ignoring env/VCS dirs, not following links)."""
    hashes: dict[str, str] = {}
    if not root.exists():
        return hashes
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dp = Path(dirpath)
        for d in list(dirnames):
            if d in _SNAPSHOT_SKIP_TOP or is_reparse_or_symlink(dp / d):
                dirnames.remove(d)
        for f in filenames:
            full = dp / f
            if is_reparse_or_symlink(full):
                continue
            rel = full.relative_to(root).as_posix()
            try:
                hashes[rel] = hashlib.sha256(full.read_bytes()).hexdigest()
            except OSError:
                hashes[rel] = "<unreadable>"
    return hashes


@dataclass
class PreparedWorkspace:
    mode: str  # git_worktree | dir_snapshot | direct
    work_dir: Path
    project_root: Path
    base_commit: str | None = None
    disposable: bool = False
    baseline_hashes: dict[str, str] = field(default_factory=dict)
    allowed_reparse: set[str] = field(default_factory=set)
    allowed_reparse_targets: dict[str, str] = field(default_factory=dict)


@dataclass
class WorkspaceObservation:
    diff_files: list[str] = field(default_factory=list)
    untracked_files: list[str] = field(default_factory=list)
    added_lines: int = 0
    removed_lines: int = 0
    diff_text: str = ""
    head_moved: bool = False
    reparse_violations: list[str] = field(default_factory=list)
    scope_violations: list[str] = field(default_factory=list)


def prepare_isolated_workspace(
    *,
    project_root: Path,
    run_id: str,
    task_id: str,
    attempt: int,
    disposable: bool,
    reuse_dir: Path | None = None,
    paths: OhBrosPaths | None = None,
    snapshot_source: Path | None = None,
) -> PreparedWorkspace:
    """Create an isolated Git worktree (or non-Git directory snapshot) outside the target repo.

    For non-Git projects, `snapshot_source` (the run's frozen `baseline_snapshot`) is copied instead of the live
    `project_root`, so every worker of a run starts from the exact same immutable baseline.
    """
    if reuse_dir and reuse_dir.exists():
        is_git, _, head = detect_git_repo(reuse_dir)
        return PreparedWorkspace(
            mode="git_worktree" if is_git else "dir_snapshot",
            work_dir=reuse_dir,
            project_root=project_root,
            base_commit=head,
            disposable=disposable,
            baseline_hashes={} if is_git else snapshot_directory_hashes(reuse_dir),
        )

    wt_root = resolve_worktree_root(project_root, paths=paths)
    wt_root.mkdir(parents=True, exist_ok=True)
    short_name = f"{run_id[:8]}-{task_id}-a{attempt}"
    work_dir = wt_root / short_name

    if work_dir.exists():
        shutil.rmtree(work_dir, ignore_errors=True)

    is_git, toplevel, head = detect_git_repo(project_root)
    if is_git and toplevel and head:
        wt_args = ["worktree", "add", "--detach", str(work_dir), head]
        if IS_WINDOWS:
            wt_args = ["-c", "core.longpaths=true", *wt_args]
        res = _run_git(toplevel, wt_args)
        if res.returncode == 0 and work_dir.exists():
            return PreparedWorkspace(
                mode="git_worktree",
                work_dir=work_dir,
                project_root=toplevel,
                base_commit=head,
                disposable=disposable,
            )

    # Non-Git or unborn-HEAD repository fallback: clean directory snapshot
    source = snapshot_source if (snapshot_source is not None and snapshot_source.is_dir()) else project_root
    copy_tree_without_links(source, work_dir)

    baseline = snapshot_directory_hashes(work_dir)
    return PreparedWorkspace(
        mode="dir_snapshot",
        work_dir=work_dir,
        project_root=project_root,
        base_commit=None,
        disposable=disposable,
        baseline_hashes=baseline,
    )


def is_secret_filename(name: str) -> bool:
    """Project secret files that must NEVER enter a non-Git snapshot (`.env`, `.env.*`, `.envrc`, `*.pem`, `*.key`).

    Explicitly allowlisted env files are still copied later by `hydrate.py` (`env_files_copy_allowlist`).
    """
    low = name.lower()
    return low in (".env", ".envrc") or low.startswith(".env.") or low.endswith(_SECRET_SUFFIXES)


def _ignore_links(directory: str, names: list[str]) -> set[str]:
    base = Path(directory)
    return {
        n for n in names
        if n == "__pycache__" or is_secret_filename(n) or is_reparse_or_symlink(base / n)
    }


def copy_tree_without_links(source: Path, dest: Path) -> None:
    """Copy a project tree (skipping `.git`/`.venv`/`node_modules`/`__pycache__`, ALL symlinks/junctions and
    secret files such as `.env*` / `.envrc` / `*.pem` / `*.key`)."""
    dest.mkdir(parents=True, exist_ok=True)
    if not source.exists():
        return
    for entry in source.iterdir():
        if entry.name in _SNAPSHOT_SKIP_TOP:
            continue
        if is_reparse_or_symlink(entry):
            continue
        if is_secret_filename(entry.name):
            continue
        dst = dest / entry.name
        try:
            if entry.is_dir():
                shutil.copytree(entry, dst, symlinks=True, ignore=_ignore_links, ignore_dangling_symlinks=True)
            elif entry.is_file():
                shutil.copy2(entry, dst)
        except OSError:
            continue


def _matches_scope(rel_path: str, write_scope: list[str]) -> bool:
    """Runtime write-scope guard sharing the exact `scope_lock.path_matches_pattern` semantics."""
    if not write_scope:
        return True
    return any(path_matches_pattern(rel_path, pattern) for pattern in write_scope)


_QUOTE_OFF = ["-c", "core.quotePath=false"]


def _parse_porcelain_z(raw: str) -> list[tuple[str, str]]:
    """Parse `git status --porcelain=v1 -z` into `(XY, path)` records (rename/copy sources included)."""
    out: list[tuple[str, str]] = []
    fields = raw.split("\0")
    i = 0
    while i < len(fields):
        rec = fields[i]
        i += 1
        if len(rec) < 4:
            continue
        xy, path = rec[:2], rec[3:]
        out.append((xy, path))
        if xy[0] in ("R", "C") or xy[1] in ("R", "C"):
            if i < len(fields) and fields[i]:
                out.append((xy, fields[i]))  # original path of a rename/copy
            i += 1
    return out


def _parse_numstat_z(raw: str) -> list[tuple[str, str, str]]:
    """Parse `git diff --numstat -z --no-renames` into `(added, removed, path)` records."""
    out: list[tuple[str, str, str]] = []
    for rec in raw.split("\0"):
        if not rec:
            continue
        parts = rec.split("\t", 2)
        if len(parts) == 3 and parts[2]:
            out.append((parts[0], parts[1], parts[2]))
    return out


def _git_committed_symlinks(work_dir: Path, base_commit: str) -> dict[str, str]:
    """Return `{rel_path: committed_target}` for all `120000` symlinks recorded in `base_commit`."""
    res = _run_git(work_dir, [*_QUOTE_OFF, "ls-tree", "-r", "-z", base_commit])
    if res.returncode != 0 or not res.stdout:
        return {}
    symlinks: dict[str, str] = {}
    for entry in res.stdout.split("\0"):
        if not entry or "\t" not in entry:
            continue
        meta, rel = entry.split("\t", 1)
        parts = meta.split(" ", 2)
        if len(parts) < 3 or parts[0] != "120000":
            continue
        target_res = _run_git(work_dir, ["cat-file", "-p", f"{base_commit}:{rel}"])
        if target_res.returncode == 0:
            symlinks[rel] = target_res.stdout
    return symlinks


def observe_workspace_changes(
    ws: PreparedWorkspace,
    *,
    read_only: bool,
    write_scope: list[str],
) -> WorkspaceObservation:
    """Compute observed diff, untracked files, HEAD tampering, reparse escapes, and scope violations."""
    obs = WorkspaceObservation()
    merged_targets: dict[str, str] = dict(ws.allowed_reparse_targets)
    if ws.mode == "git_worktree" and ws.base_commit:
        # Git-tracked committed symlinks take authoritative target identity from `base_commit` (never index).
        merged_targets.update(_git_committed_symlinks(ws.work_dir, ws.base_commit))
    obs.reparse_violations = scan_reparse_points(
        ws.work_dir,
        ws.allowed_reparse,
        allowed_targets=merged_targets,
    )

    if ws.mode == "git_worktree" and ws.base_commit:
        head_res = _run_git(ws.work_dir, ["rev-parse", "HEAD"])
        if head_res.returncode == 0 and head_res.stdout.strip() != ws.base_commit:
            obs.head_moved = True

        # Tracked diff normalized for Windows CRLF; unquoted UTF-8 paths, no rename folding
        diff_res = _run_git(ws.work_dir, [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--no-renames", ws.base_commit])
        obs.diff_text = diff_res.stdout or ""
        numstat = _run_git(
            ws.work_dir,
            [*_QUOTE_OFF, "diff", "--ignore-cr-at-eol", "--numstat", "-z", "--no-renames", ws.base_commit],
        )
        seen: set[str] = set()
        for a, r, fname in _parse_numstat_z(numstat.stdout or ""):
            if fname not in seen:
                seen.add(fname)
                obs.diff_files.append(fname)
            if a.isdigit():
                obs.added_lines += int(a)
            if r.isdigit():
                obs.removed_lines += int(r)

        # Explicitly capture untracked files (git diff alone misses them!) — NUL-delimited, never stripped
        status_res = _run_git(ws.work_dir, [*_QUOTE_OFF, "status", "--porcelain=v1", "-z", "-uall"])
        for xy, path in _parse_porcelain_z(status_res.stdout or ""):
            if xy == "??" and path:
                norm_path = path.replace("\\", "/")
                if norm_path == ".oh-bros-cargo-target" or norm_path.startswith(".oh-bros-cargo-target/"):
                    continue
                obs.untracked_files.append(path)
    else:
        after = snapshot_directory_hashes(ws.work_dir)
        before = ws.baseline_hashes
        for rel, h in after.items():
            if rel not in before:
                obs.untracked_files.append(rel)
            elif before[rel] != h:
                obs.diff_files.append(rel)
        for rel in before:
            if rel not in after:
                obs.diff_files.append(rel)

    all_touched = sorted(set(obs.diff_files) | set(obs.untracked_files))
    if read_only:
        obs.scope_violations = all_touched
    elif write_scope:
        obs.scope_violations = [p for p in all_touched if not _matches_scope(p, write_scope)]

    return obs


def cleanup_workspace(ws: PreparedWorkspace) -> None:
    """Safely remove disposable worktrees or snapshots."""
    if not ws.work_dir.exists():
        return
    if ws.mode == "git_worktree":
        _run_git(ws.project_root, ["worktree", "remove", "--force", str(ws.work_dir)])
    if ws.work_dir.exists():
        shutil.rmtree(ws.work_dir, ignore_errors=True)
