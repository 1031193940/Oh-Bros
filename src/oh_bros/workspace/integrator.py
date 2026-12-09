"""Topological integration worktree merger, conflict task generator, and safe apply/rollback."""

from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import TIMEOUT_MAX, Thread
from typing import Any

from oh_bros.contracts import AccessMode, AcceptanceCriterion, RiskLevel, TaskBrief, TaskRole, TaskState
from oh_bros.paths import OhBrosPaths, resolve_paths, resolve_worktree_root
from oh_bros.quality.baseline import (
    baseline_cache_key,
    baseline_identity,
    compute_frozen_dir_digest,
    effective_allowlist_env,
    tree_fingerprint,
)
from oh_bros.quality.blind_review import compute_spec_digest
from oh_bros.quality.verifier import (
    freeze_test_paths,
    merge_effective_checks,
    resolve_check_mode,
    resolve_freeze_dir,
    verify_with_frozen_overlay,
)
from oh_bros.routing.ratchet import check_delivery_gate
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import _create_readonly_link, hydrate_workspace
from oh_bros.workspace.isolation import (
    _matches_scope,
    _norm_link_target,
    _strip_extended_fs_prefix,
    detect_git_repo,
    is_reparse_or_symlink,
    is_secret_filename,
    snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from oh_bros.workspace.scope_lock import path_matches_any, path_matches_pattern

if sys.platform == "win32":
    _CREATE_NO_WINDOW = subprocess.CREATE_NO_WINDOW
else:
    _CREATE_NO_WINDOW = 0


@dataclass
class IntegrationOutcome:
    merged_tasks: list[str] = field(default_factory=list)
    pending_deps_tasks: list[str] = field(default_factory=list)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    integration_branch: str | None = None
    integration_worktree: str | None = None
    verification_passed: bool = True
    verification_detail: str = ""
    verification_deferred: bool = False
    verification_runs_count: int = 0
    batch_mode: bool = False


def _lock_root(run: dict[str, Any]) -> Path:
    """Canonical lock key for a run's target workspace.

    Git runs lock on the repository TOPLEVEL, so a run targeting the repo root and another targeting a repo
    subdirectory serialize on the exact same apply/rollback/integration lock (they share one HEAD and index).
    """
    project = Path(run["project_root"])
    if run.get("base_commit"):
        is_git, toplevel, _ = detect_git_repo(project)
        if is_git and toplevel is not None:
            return toplevel
    return project


@contextmanager
def _locked_run(run_id: str, ledger: Ledger, paths: OhBrosPaths) -> Iterator[dict[str, Any]]:
    """Serialize workspace mutations across CLI/MCP processes without locking ledger readers."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    if Path(run_id).name != run_id or run_id in ("", ".", ".."):
        raise ValueError(f"Invalid run directory name: {run_id!r}")
    project = os.path.normcase(str(_lock_root(run).resolve()))
    lock_name = hashlib.sha256(os.fsencode(project)).hexdigest()
    lock_dir = paths.data_dir / "workspace_locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(lock_dir / f"{lock_name}.sqlite", timeout=300)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        yield ledger.get_run(run_id) or run


def _git(
    cwd: Path, *args: str, index: Path | None = None, stdin: bytes | None = None
) -> bytes:
    """Keep patch payloads and NUL-delimited filenames out of text-mode pipes."""
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    if index is not None:
        environment["GIT_INDEX_FILE"] = str(index)
    result = subprocess.run(
        ["git", "-c", "core.longpaths=true", *args],
        cwd=cwd, input=stdin, capture_output=True, timeout=120,
        env=environment,
        creationflags=_CREATE_NO_WINDOW,
    )
    if result.returncode:
        detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"git {args[0]} failed ({result.returncode}): {detail}")
    return result.stdout


def _git_revision(worktree: Path, ref: str = "HEAD") -> str:
    return _git(worktree, "rev-parse", "--verify", ref).decode("ascii").strip()


def _checked_worktree(worktree: Path, project: Path) -> None:
    def git_path(root: Path, option: str) -> Path:
        return Path(os.fsdecode(_git(root, "rev-parse", "--path-format=absolute", option).removesuffix(b"\n")))

    if (git_path(worktree, "--show-toplevel").resolve() != worktree.resolve()
            or git_path(worktree, "--git-common-dir").resolve() != git_path(project, "--git-common-dir").resolve()
            or worktree.resolve() == git_path(project, "--show-toplevel").resolve()):
        raise ValueError(f"Expected an isolated worktree of {project}: {worktree}")


def _branch_ref(worktree: Path) -> str:
    return os.fsdecode(_git(worktree, "rev-parse", "--symbolic-full-name", "HEAD").removesuffix(b"\n"))


def _ensure_git_integration_env(
    run: dict[str, Any],
    *,
    ledger: Ledger,
    paths: OhBrosPaths,
    recovered_tasks: list[str] | None = None,
) -> tuple[str, Path]:
    run_id = run["run_id"]
    project = Path(run["project_root"])
    # Full run and repository identities distinguish runs sharing a human-readable prefix.
    token = hashlib.sha256(os.fsencode(str(project.resolve())) + b"\0" + run_id.encode()).hexdigest()[:16]
    branch = run.get("integration_branch") or f"oh-bros/{token}/integration"
    worktree = (Path(run["integration_worktree"]) if run.get("integration_worktree") else
                resolve_worktree_root(project, paths=paths) / f"{token}-int")
    if not (worktree / ".git").exists():
        worktree.parent.mkdir(parents=True, exist_ok=True)
        existing = _git(project, "branch", "--list", branch)
        if existing:
            _git(project, "worktree", "add", str(worktree), branch)
        else:
            _git(project, "worktree", "add", "-b", branch, str(worktree), run["base_commit"])
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}: {worktree}")
    _git(worktree, "merge-base", "--is-ancestor", run["base_commit"], "HEAD")
    merged_commits = [
        str(row["commit_sha"])
        for row in ledger.list_integrations(run_id)
        if row.get("status") == "merged" and row.get("commit_sha")
    ]
    for commit_sha in merged_commits:
        # A reset/rollback of the integration branch must never silently drop merged task commits:
        # the proof would then vouch for a tree that is missing accepted work.
        try:
            _git(worktree, "merge-base", "--is-ancestor", commit_sha, "HEAD")
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            raise ValueError(
                f"Integration worktree HEAD lost merged commit {commit_sha[:12]} ({worktree}); "
                "refusing to verify or hydrate a rolled-back integration tree."
            ) from exc
    # Ancestry alone tolerates arbitrary extra commits on top of the recorded integration head.  A
    # zero-new-task verification must only ever vouch for the exact tree the ledger recorded.
    expected_head = merged_commits[-1] if merged_commits else str(run["base_commit"])
    actual_head = _git_revision(worktree)
    expected_head, recovered_task_id = _reconcile_pending_git_merge(
        run_id=run_id,
        run_dir=paths.runs_dir / run_id,
        worktree=worktree,
        expected_head=expected_head,
        actual_head=actual_head,
        ledger=ledger,
    )
    if recovered_task_id is not None and recovered_tasks is not None:
        recovered_tasks.append(recovered_task_id)
    if actual_head != expected_head:
        raise ValueError(
            f"Integration worktree HEAD {actual_head[:12]} is not the last recorded integration "
            f"commit {expected_head[:12]} ({worktree}); unlogged commits must be removed first."
        )
    if not run.get("integration_worktree") or not run.get("integration_branch"):
        ledger.set_run_integration_info(run_id, branch=branch, worktree=str(worktree))
    return branch, worktree


_PENDING_GIT_MERGE_JOURNAL = "pending_git_merge.json"
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")
_GIT_CQUOTE_ESCAPES: dict[str, int] = {
    "a": 0x07,
    "b": 0x08,
    "f": 0x0C,
    "n": 0x0A,
    "r": 0x0D,
    "t": 0x09,
    "v": 0x0B,
    "\\": ord("\\"),
    '"': ord('"'),
}


def _is_valid_git_hex_sha(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) in (40, 64)
        and all(ch in _HEX_DIGITS for ch in value)
    )


def _unquote_git_path(raw: str) -> str:
    """Decode a Git C-quoted path (e.g. `rename from "..."`) to a POSIX repository path."""
    text = raw.rstrip("\r\n")
    if len(text) >= 2 and text.startswith('"') and text.endswith('"'):
        inner = text[1:-1]
        buf = bytearray()
        i = 0
        n = len(inner)
        while i < n:
            ch = inner[i]
            if ch == "\\" and i + 1 < n:
                nxt = inner[i + 1]
                if nxt in _GIT_CQUOTE_ESCAPES:
                    buf.append(_GIT_CQUOTE_ESCAPES[nxt])
                    i += 2
                    continue
                if i + 3 < n and all(c in "01234567" for c in inner[i + 1 : i + 4]):
                    buf.append(int(inner[i + 1 : i + 4], 8) & 0xFF)
                    i += 4
                    continue
            buf.extend(ch.encode("utf-8", "surrogateescape"))
            i += 1
        text = os.fsdecode(bytes(buf))
    return text.replace("\\", "/")


def _extract_patch_paths(worktree: Path, patch: Path) -> list[str]:
    """Extract every repository-relative path touched by a Git patch (including rename sources)."""
    paths: set[str] = set()
    numstat = _git(worktree, "apply", "--numstat", "-z", str(patch))
    for entry in numstat.split(b"\0"):
        if not entry:
            continue
        parts = entry.split(b"\t", 2)
        if len(parts) == 3 and parts[2]:
            rel = os.fsdecode(parts[2]).replace("\\", "/")
            if rel:
                paths.add(rel)
    # `git apply --numstat -z` emits only the destination path for renames; capture source/dest
    # paths from extended diff headers (`rename from`/`rename to`/`copy from`/`copy to`) as well.
    try:
        raw_bytes = patch.read_bytes()
    except OSError:
        raw_bytes = b""
    in_header = False
    for raw_line in raw_bytes.splitlines():
        if raw_line.startswith(b"diff --git "):
            in_header = True
            continue
        if not in_header:
            continue
        if raw_line.startswith((b"@@ ", b"GIT binary patch")):
            in_header = False
            continue
        for prefix in (b"rename from ", b"rename to ", b"copy from ", b"copy to "):
            if raw_line.startswith(prefix):
                rel = _unquote_git_path(os.fsdecode(raw_line[len(prefix) :]))
                if rel:
                    paths.add(rel)
                break
    return sorted(paths)


def _parse_porcelain_z_records(raw_status: bytes) -> list[tuple[str, str, str]] | None:
    """Parse `(x, y, rel)` tuples from `git status --porcelain=v1 --no-renames -z`.

    Preserves exact spaces and literal quotes in raw `-z` paths. Returns `None` if any record is
    malformed or unexpectedly contains a two-path rename/copy entry.
    """
    records: list[tuple[str, str, str]] = []
    for entry in raw_status.split(b"\0"):
        if not entry:
            continue
        if len(entry) < 4 or entry[2:3] != b" ":
            return None
        if entry[0:1] in (b"R", b"C") or entry[1:2] in (b"R", b"C"):
            return None
        x = chr(entry[0])
        y = chr(entry[1])
        rel = os.fsdecode(entry[3:]).replace("\\", "/")
        if not rel:
            return None
        records.append((x, y, rel))
    return records


def _parse_porcelain_z_paths(raw_status: bytes) -> set[str] | None:
    """Parse paths from `git status --porcelain=v1 --untracked-files=no --no-renames -z`.

    Returns `None` if any record is malformed or unexpectedly contains a two-path rename/copy entry.
    """
    records = _parse_porcelain_z_records(raw_status)
    if records is None:
        return None
    return {rel for _x, _y, rel in records}


def _is_safe_repo_rel(rel: str) -> bool:
    if not rel or "\0" in rel or rel.startswith("/"):
        return False
    parts = rel.replace("\\", "/").split("/")
    return all(part not in ("", ".", "..") for part in parts)


def _paths_collide(a: str, b: str) -> bool:
    """True when normalized repo-relative paths `a` and `b` are equal or ancestor/descendant."""
    a_norm = a.replace("\\", "/").rstrip("/")
    b_norm = b.replace("\\", "/").rstrip("/")
    if not a_norm or not b_norm:
        return False
    if sys.platform == "win32":
        a_cmp = a_norm.casefold()
        b_cmp = b_norm.casefold()
    else:
        a_cmp = a_norm
        b_cmp = b_norm
    return (
        a_cmp == b_cmp
        or a_cmp.startswith(f"{b_cmp}/")
        or b_cmp.startswith(f"{a_cmp}/")
    )


def _chunked(items: list[str], size: int = 50) -> Iterator[list[str]]:
    for idx in range(0, len(items), size):
        yield items[idx : idx + size]


def _tree_blobs_for_paths(
    worktree: Path, commit_ref: str, paths: list[str]
) -> dict[str, str | None]:
    result: dict[str, str | None] = {p: None for p in paths}
    if not paths:
        return result
    for chunk in _chunked(paths):
        raw = _git(worktree, "--literal-pathspecs", "ls-tree", "-r", "-z", commit_ref, "--", *chunk)
        for entry in raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3 or parts[1] != "blob":
                continue
            rel = os.fsdecode(rel_b).replace("\\", "/")
            if rel in result and _is_valid_git_hex_sha(parts[2]):
                result[rel] = parts[2].lower()
    return result


def _index_entries_for_paths(
    worktree: Path,
    paths: list[str],
    *,
    index: Path | None = None,
) -> tuple[dict[str, str], dict[str, dict[str, str]]]:
    """Return `(stage0_blobs, unmerged_stages)` for `paths` from the specified (or live) Git index."""
    stage0: dict[str, str] = {}
    unmerged: dict[str, dict[str, str]] = {}
    if not paths:
        return stage0, unmerged
    wanted = set(paths)
    for chunk in _chunked(paths):
        raw = _git(
            worktree,
            "--literal-pathspecs",
            "ls-files",
            "-s",
            "-z",
            "--",
            *chunk,
            index=index,
        )
        for entry in raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3:
                continue
            sha = parts[1].lower()
            stage = parts[2]
            rel = os.fsdecode(rel_b).replace("\\", "/")
            if rel not in wanted or not _is_valid_git_hex_sha(sha):
                continue
            if stage == "0":
                stage0[rel] = sha
            elif stage in ("1", "2", "3"):
                unmerged.setdefault(rel, {})[stage] = sha
    return stage0, unmerged


def _worktree_blob_sha(worktree: Path, rel: str) -> tuple[bool, str | None]:
    """Return `(exists, git_blob_sha_or_none)` for `rel` inside `worktree` without following links."""
    if not _is_safe_repo_rel(rel):
        return True, None
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return False, None
    except OSError:
        return True, None
    if stat.S_ISLNK(st.st_mode):
        try:
            target_bytes = os.fsencode(os.readlink(full))
            sha = _git(worktree, "hash-object", "--stdin", stdin=target_bytes).decode("ascii").strip().lower()
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return True, None
        return True, sha if _is_valid_git_hex_sha(sha) else None
    if is_reparse_or_symlink(full) or stat.S_ISDIR(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return True, None
    try:
        sha = _git(worktree, "hash-object", "--", rel).decode("ascii").strip().lower()
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return True, None
    return True, sha if _is_valid_git_hex_sha(sha) else None


def _worktree_has_conflict_markers(worktree: Path, rel: str) -> bool:
    """True when `rel` is a regular non-reparse file containing Git 3-way conflict markers."""
    if not _is_safe_repo_rel(rel):
        return False
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
        if is_reparse_or_symlink(full) or not stat.S_ISREG(st.st_mode):
            return False
        raw = full.read_bytes()
    except OSError:
        return False
    has_start = any(line.startswith(b"<<<<<<<") for line in raw.splitlines())
    has_mid = any(line.startswith(b"=======") for line in raw.splitlines())
    has_end = any(line.startswith(b">>>>>>>") for line in raw.splitlines())
    return has_start and has_mid and has_end


@dataclass(frozen=True)
class _PatchAttribution:
    patch_paths: list[str]
    preimage_blobs: dict[str, str | None]
    expected_blobs: dict[str, str | None]
    expected_tree_sha: str | None
    partial_expected_blobs: dict[str, str | None] = field(default_factory=dict)
    expected_unmerged: dict[str, dict[str, str]] = field(default_factory=dict)


def _compute_patch_attribution(
    worktree: Path,
    base_head: str,
    patch: Path,
    patch_paths: list[str],
) -> _PatchAttribution:
    """Precompute exact preimage/postimage blob SHAs for `patch` using an isolated temp index."""
    if not patch_paths:
        return _PatchAttribution(
            patch_paths=[],
            preimage_blobs={},
            expected_blobs={},
            expected_tree_sha=None,
            partial_expected_blobs={},
            expected_unmerged={},
        )
    preimage_blobs = _tree_blobs_for_paths(worktree, base_head, patch_paths)
    expected_blobs: dict[str, str | None] = {}
    expected_tree_sha: str | None = None
    partial_expected_blobs: dict[str, str | None] = {}
    expected_unmerged: dict[str, dict[str, str]] = {}
    with TemporaryDirectory() as scratch:
        temp_index = Path(scratch).resolve() / "index"
        _git(worktree, "read-tree", base_head, index=temp_index)
        try:
            _git(worktree, "apply", "--3way", "--cached", "--whitespace=nowarn", str(patch), index=temp_index)
            cached_ok = True
        except (RuntimeError, subprocess.TimeoutExpired):
            cached_ok = False
        try:
            stage0, unmerged = _index_entries_for_paths(worktree, patch_paths, index=temp_index)
        except (RuntimeError, subprocess.TimeoutExpired):
            stage0, unmerged = {}, {}
        if cached_ok:
            expected_blobs = {p: stage0.get(p) for p in patch_paths}
            partial_expected_blobs = dict(expected_blobs)
            try:
                raw_tree = _git(worktree, "write-tree", index=temp_index).decode("ascii").strip().lower()
                if _is_valid_git_hex_sha(raw_tree):
                    expected_tree_sha = raw_tree
            except (RuntimeError, subprocess.TimeoutExpired):
                expected_tree_sha = None
        else:
            expected_unmerged = {p: stages for p, stages in unmerged.items() if p in preimage_blobs}
            for p in patch_paths:
                if p in expected_unmerged:
                    continue
                post_sha = stage0.get(p)
                if post_sha != preimage_blobs.get(p):
                    partial_expected_blobs[p] = post_sha
    return _PatchAttribution(
        patch_paths=list(patch_paths),
        preimage_blobs=preimage_blobs,
        expected_blobs=expected_blobs,
        expected_tree_sha=expected_tree_sha,
        partial_expected_blobs=partial_expected_blobs,
        expected_unmerged=expected_unmerged,
    )


def _parse_blob_map(raw: object) -> dict[str, str | None] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, str | None] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key or "\0" in key:
            return None
        clean_key = key.replace("\\", "/")
        if val is None:
            out[clean_key] = None
        elif isinstance(val, str) and _is_valid_git_hex_sha(val):
            out[clean_key] = val.lower()
        else:
            return None
    return out


def _parse_unmerged_map(raw: object) -> dict[str, dict[str, str]] | None:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        return None
    out: dict[str, dict[str, str]] = {}
    for key, stages in raw.items():
        if not isinstance(key, str) or not key or "\0" in key or not isinstance(stages, dict) or not stages:
            return None
        parsed_stages: dict[str, str] = {}
        for st_key, st_sha in stages.items():
            if st_key not in ("1", "2", "3") or not isinstance(st_sha, str) or not _is_valid_git_hex_sha(st_sha):
                return None
            parsed_stages[st_key] = st_sha.lower()
        out[key.replace("\\", "/")] = parsed_stages
    return out


def _is_dirty_path_attributable(
    worktree: Path,
    *,
    x: str,
    y: str,
    rel: str,
    stage0: Mapping[str, str],
    unmerged: Mapping[str, dict[str, str]],
    preimage_blobs: Mapping[str, str | None],
    expected_blobs: Mapping[str, str | None],
    partial_expected_blobs: Mapping[str, str | None],
    expected_unmerged: Mapping[str, dict[str, str]],
) -> bool:
    """Prove BOTH index state and working-tree bytes for dirty path `rel` came from this patch."""
    actual_unmerged = unmerged.get(rel)
    actual_stage0 = stage0.get(rel)
    pre_blob = preimage_blobs.get(rel)
    wt_exists, wt_blob = _worktree_blob_sha(worktree, rel)

    if actual_unmerged or x == "U" or y == "U" or (x, y) in {("A", "A"), ("D", "D")}:
        if not actual_unmerged:
            return False
        exp_stages = expected_unmerged.get(rel)
        if exp_stages is None or actual_unmerged != exp_stages:
            return False
        if not wt_exists:
            return actual_unmerged.get("2") is None or actual_unmerged.get("3") is None
        allowed_blobs = {
            sha for sha in (pre_blob, actual_unmerged.get("2"), actual_unmerged.get("3")) if sha is not None
        }
        return (wt_blob is not None and wt_blob in allowed_blobs) or _worktree_has_conflict_markers(worktree, rel)

    if rel in expected_blobs:
        has_expected = True
        exp_blob = expected_blobs[rel]
    elif rel in partial_expected_blobs:
        has_expected = True
        exp_blob = partial_expected_blobs[rel]
    else:
        has_expected = False
        exp_blob = None

    if not has_expected:
        return False

    # Pure worktree-only modification (` M`, ` D`): `git apply --3way --index` only produces this if
    # killed between writing the working tree and writing the index; fail closed unless the exact
    # post-image bytes match `expected_blobs[rel]` (and differ from `preimage_blobs[rel]`).
    if x == " " and y != " ":
        if actual_stage0 != pre_blob or exp_blob == pre_blob:
            return False
        if exp_blob is None:
            return not wt_exists and y == "D"
        return wt_exists and wt_blob == exp_blob

    # Staged entry (`x != " "`): index MUST strictly match `exp_blob`, and worktree MUST match
    # `exp_blob` (or exact `pre_blob` if killed between updating index and updating worktree).
    if exp_blob is None:
        if actual_stage0 is not None:
            return False
        if not wt_exists:
            return True
        return pre_blob is not None and wt_blob == pre_blob

    if actual_stage0 != exp_blob:
        return False
    if wt_exists and wt_blob == exp_blob:
        return True
    if pre_blob is None:
        return not wt_exists
    return wt_exists and wt_blob == pre_blob


def _has_untracked_or_ignored_collision(
    worktree: Path,
    *,
    untracked_or_ignored: list[str],
    restore_paths: set[str],
    allow_added_expected: bool,
    preimage_blobs: Mapping[str, str | None],
    expected_blobs: Mapping[str, str | None],
    partial_expected_blobs: Mapping[str, str | None],
) -> bool:
    """True if any untracked (`??`) or ignored (`!!`) entry collides with a path reset would restore."""
    if not untracked_or_ignored or not restore_paths:
        return False
    for u in untracked_or_ignored:
        if not any(_paths_collide(u, r) for r in restore_paths):
            continue
        if allow_added_expected and not u.endswith("/"):
            exp_blob = expected_blobs.get(u) if u in expected_blobs else partial_expected_blobs.get(u)
            if (
                (u in expected_blobs or u in partial_expected_blobs)
                and preimage_blobs.get(u) is None
                and exp_blob is not None
            ):
                wt_exists, wt_blob = _worktree_blob_sha(worktree, u)
                if wt_exists and wt_blob == exp_blob:
                    continue
        return True
    return False


def _remove_empty_parents_up_to(root: Path, leaf: Path) -> None:
    parent = leaf.parent
    while parent != root:
        try:
            if is_reparse_or_symlink(parent) or not parent.is_dir():
                break
            if any(parent.iterdir()):
                break
            parent.rmdir()
        except OSError:
            break
        parent = parent.parent


def _rollback_git_merge_safely(
    worktree: Path,
    base_head: str,
    attribution: _PatchAttribution,
) -> None:
    """Undo ONLY changes provably attributable to `attribution`, preserving unrelated operator edits."""
    raw_all = _git(
        worktree,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    records = _parse_porcelain_z_records(raw_all)
    if records is None:
        return
    tracked_records = [(x, y, rel) for x, y, rel in records if (x, y) not in {("?", "?"), ("!", "!")}]
    untracked_or_ignored = [rel for x, y, rel in records if (x, y) in {("?", "?"), ("!", "!")}]
    if not tracked_records:
        return

    allowed_paths = set(attribution.patch_paths)
    dirty_paths = sorted({rel for _x, _y, rel in tracked_records})
    stage0, unmerged = _index_entries_for_paths(worktree, dirty_paths)

    attributable: list[tuple[str, str, str]] = []
    unattributable: list[tuple[str, str, str]] = []
    for x, y, rel in tracked_records:
        if rel in allowed_paths and _is_dirty_path_attributable(
            worktree,
            x=x,
            y=y,
            rel=rel,
            stage0=stage0,
            unmerged=unmerged,
            preimage_blobs=attribution.preimage_blobs,
            expected_blobs=attribution.expected_blobs,
            partial_expected_blobs=attribution.partial_expected_blobs,
            expected_unmerged=attribution.expected_unmerged,
        ):
            attributable.append((x, y, rel))
        else:
            unattributable.append((x, y, rel))

    # Separate attributable paths that collide with a non-attributable untracked/ignored file.
    safe_attributable: list[str] = []
    colliding: list[str] = []
    for _x, _y, rel in attributable:
        if _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_or_ignored,
            restore_paths={rel},
            allow_added_expected=True,
            preimage_blobs=attribution.preimage_blobs,
            expected_blobs=attribution.expected_blobs,
            partial_expected_blobs=attribution.partial_expected_blobs,
        ):
            colliding.append(rel)
        else:
            safe_attributable.append(rel)

    if not unattributable and not colliding:
        restore_paths = set(dirty_paths) | allowed_paths
        if not _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_or_ignored,
            restore_paths=restore_paths,
            allow_added_expected=True,
            preimage_blobs=attribution.preimage_blobs,
            expected_blobs=attribution.expected_blobs,
            partial_expected_blobs=attribution.partial_expected_blobs,
        ):
            _git(worktree, "reset", "--hard", base_head)
            return

    safe_paths = sorted(set(safe_attributable))
    if not safe_paths:
        return
    # Selective rollback: reset ONLY attributable non-colliding paths in the index and working tree.
    for chunk in _chunked(safe_paths):
        _git(worktree, "--literal-pathspecs", "reset", "-q", base_head, "--", *chunk)
    in_base = [p for p in safe_paths if attribution.preimage_blobs.get(p) is not None]
    added_only = [p for p in safe_paths if attribution.preimage_blobs.get(p) is None]
    for chunk in _chunked(in_base):
        _git(worktree, "--literal-pathspecs", "checkout", base_head, "--", *chunk)
    for rel in added_only:
        if not _is_safe_repo_rel(rel):
            continue
        full = worktree.joinpath(*rel.split("/"))
        try:
            full.unlink(missing_ok=True)
        except OSError:
            pass
        _remove_empty_parents_up_to(worktree, full)


class _PostCommitLedgerError(Exception):
    """Raised when ledger persistence fails AFTER a Git integration commit succeeded."""

    def __init__(self, original: Exception) -> None:
        self.original = original
        super().__init__(str(original))


def _reconcile_pending_git_merge(
    *,
    run_id: str,
    run_dir: Path,
    worktree: Path,
    expected_head: str,
    actual_head: str,
    ledger: Ledger,
) -> tuple[str, str | None]:
    """Reconcile an interrupted Git merge commit from its write-ahead journal.

    Never accepts unjournaled or mismatched commits: if any invariant fails while
    `actual_head != expected_head`, returns `(expected_head, None)` so the caller rejects HEAD.
    When `actual_head == expected_head`, refuses destructive `git reset --hard` unless dirty
    tracked/staged changes strictly match the journaled tree (`stage="committing"`) or exact
    content attribution (`stage="applying"`) AND zero untracked/ignored collisions exist.
    """
    if _integration_dir_reparse_error(run_dir) is not None:
        return expected_head, None
    journal_path = run_dir / "integration" / _PENDING_GIT_MERGE_JOURNAL
    try:
        if is_reparse_or_symlink(journal_path) or not journal_path.is_file():
            return expected_head, None
    except OSError:
        return expected_head, None

    try:
        doc = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        doc = None

    if actual_head == expected_head:
        # Crashed during `git apply --3way --index` / before `git commit` completed (or after
        # `mark_task_integrated` before cleanup). Reset an interrupted staging area ONLY after
        # proving every dirty tracked/staged change belongs to the journaled merge and no
        # untracked/ignored file collides with reset; refuse to discard independent operator edits.
        reset_ok = True
        if isinstance(doc, dict):
            stage = doc.get("stage")
            journal_task_id = doc.get("task_id")
            parent_sha = doc.get("parent_sha")
            valid_stage = stage in ("applying", "committing", None)
            if (
                doc.get("run_id") == run_id
                and isinstance(parent_sha, str)
                and _is_valid_git_hex_sha(parent_sha)
                and parent_sha.lower() == expected_head.lower()
                and isinstance(journal_task_id, str)
                and bool(journal_task_id)
                and valid_stage
            ):
                try:
                    raw_all_status = _git(
                        worktree,
                        "status",
                        "--porcelain=v1",
                        "--untracked-files=all",
                        "--ignored=matching",
                        "--no-renames",
                        "-z",
                    )
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    return expected_head, None
                all_records = _parse_porcelain_z_records(raw_all_status)
                if all_records is None:
                    raise ValueError(
                        "Integration worktree status is malformed or contains unexpected renames; "
                        "refusing reset."
                    )
                tracked_records = [
                    (x, y, rel)
                    for x, y, rel in all_records
                    if (x, y) not in {("?", "?"), ("!", "!")}
                ]
                untracked_or_ignored = [
                    rel for x, y, rel in all_records if (x, y) in {("?", "?"), ("!", "!")}
                ]
                if tracked_records:
                    dirty_paths = {rel for _x, _y, rel in tracked_records}
                    try:
                        cached_raw = _git(
                            worktree, "diff", "--cached", "--name-only", "--no-renames", "-z", expected_head
                        )
                    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                        raise ValueError(
                            "Unable to inspect staged paths before pending merge reset; refusing reset."
                        ) from exc
                    cached_paths = {
                        os.fsdecode(item).replace("\\", "/")
                        for item in cached_raw.split(b"\0")
                        if item
                    }
                    restore_paths = dirty_paths | cached_paths
                    raw_patch_paths = doc.get("patch_paths")
                    if (
                        isinstance(raw_patch_paths, list)
                        and all(isinstance(p, str) and bool(p) and "\0" not in p for p in raw_patch_paths)
                    ):
                        restore_paths |= {p.replace("\\", "/") for p in raw_patch_paths}

                    if stage == "applying":
                        if (
                            not isinstance(raw_patch_paths, list)
                            or not raw_patch_paths
                            or not all(
                                isinstance(p, str) and bool(p) and "\0" not in p
                                for p in raw_patch_paths
                            )
                        ):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge patch paths; refusing reset."
                            )
                        allowed_paths = {p.replace("\\", "/") for p in raw_patch_paths}
                        if not dirty_paths.issubset(allowed_paths):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge patch paths; refusing reset."
                            )
                        expected_blobs = _parse_blob_map(doc.get("expected_blobs"))
                        raw_preimage = doc.get("preimage_blobs")
                        preimage_blobs = (
                            _parse_blob_map(raw_preimage)
                            if raw_preimage is not None
                            else _tree_blobs_for_paths(worktree, expected_head, sorted(allowed_paths))
                        )
                        raw_partial = doc.get("partial_expected_blobs")
                        partial_expected_blobs = (
                            _parse_blob_map(raw_partial) if raw_partial is not None else {}
                        )
                        expected_unmerged = _parse_unmerged_map(doc.get("expected_unmerged"))
                        if (
                            expected_blobs is None
                            or preimage_blobs is None
                            or partial_expected_blobs is None
                            or expected_unmerged is None
                        ):
                            raise ValueError(
                                "Pending merge journal lacks valid blob attribution; refusing reset."
                            )
                        try:
                            stage0, unmerged = _index_entries_for_paths(worktree, sorted(dirty_paths))
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to verify index blob attribution for pending merge; refusing reset."
                            ) from exc
                        for x, y, rel in tracked_records:
                            if not _is_dirty_path_attributable(
                                worktree,
                                x=x,
                                y=y,
                                rel=rel,
                                stage0=stage0,
                                unmerged=unmerged,
                                preimage_blobs=preimage_blobs,
                                expected_blobs=expected_blobs,
                                partial_expected_blobs=partial_expected_blobs,
                                expected_unmerged=expected_unmerged,
                            ):
                                raise ValueError(
                                    "Integration worktree has unjournaled local edits differing from "
                                    "pending merge patch attribution; refusing reset."
                                )
                        if _has_untracked_or_ignored_collision(
                            worktree,
                            untracked_or_ignored=untracked_or_ignored,
                            restore_paths=restore_paths,
                            allow_added_expected=True,
                            preimage_blobs=preimage_blobs,
                            expected_blobs=expected_blobs,
                            partial_expected_blobs=partial_expected_blobs,
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                    else:
                        expected_tree = doc.get("tree_sha")
                        if not isinstance(expected_tree, str) or not _is_valid_git_hex_sha(expected_tree):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            )
                        try:
                            actual_tree = _git(worktree, "write-tree").decode("ascii").strip().lower()
                            unstaged = _git(worktree, "diff", "--name-only", "-z")
                        except RuntimeError as exc:
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            ) from exc
                        except (OSError, subprocess.TimeoutExpired):
                            return expected_head, None
                        if (
                            not _is_valid_git_hex_sha(actual_tree)
                            or actual_tree != expected_tree.lower()
                            or bool(unstaged)
                        ):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge tree; refusing reset."
                            )
                        if _has_untracked_or_ignored_collision(
                            worktree,
                            untracked_or_ignored=untracked_or_ignored,
                            restore_paths=restore_paths,
                            allow_added_expected=False,
                            preimage_blobs={},
                            expected_blobs={},
                            partial_expected_blobs={},
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                    try:
                        _git(worktree, "reset", "--hard", expected_head)
                    except (OSError, RuntimeError, subprocess.TimeoutExpired):
                        reset_ok = False
        if reset_ok:
            try:
                journal_path.unlink(missing_ok=True)
            except OSError:
                pass
        return expected_head, None

    if not isinstance(doc, dict):
        return expected_head, None
    stage = doc.get("stage")
    if stage is not None and stage != "committing":
        return expected_head, None
    parent_sha = doc.get("parent_sha")
    if (
        doc.get("run_id") != run_id
        or not isinstance(parent_sha, str)
        or not _is_valid_git_hex_sha(parent_sha)
        or parent_sha.lower() != expected_head.lower()
    ):
        return expected_head, None
    journal_task_id = doc.get("task_id")
    expected_subject = doc.get("commit_subject")
    expected_tree = doc.get("tree_sha")
    if (
        not isinstance(journal_task_id, str)
        or not journal_task_id
        or not isinstance(expected_subject, str)
        or not expected_subject
        or not isinstance(expected_tree, str)
        or not _is_valid_git_hex_sha(expected_tree)
    ):
        return expected_head, None

    try:
        parents = (
            _git(worktree, "log", "-1", "--format=%P", "HEAD")
            .decode("ascii", errors="replace")
            .strip()
            .split()
        )
        actual_subject = (
            _git(worktree, "log", "-1", "--format=%s", "HEAD")
            .decode("utf-8", errors="replace")
            .strip()
        )
        actual_tree = _git(worktree, "rev-parse", "--verify", "HEAD^{tree}").decode("ascii").strip()
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return expected_head, None

    if parents != [expected_head]:
        return expected_head, None
    if actual_subject != expected_subject:
        return expected_head, None
    if not _is_valid_git_hex_sha(actual_tree) or actual_tree.lower() != expected_tree.lower():
        return expected_head, None

    task_row = ledger.get_task(journal_task_id)
    if (
        task_row is None
        or task_row.get("run_id") != run_id
        or task_row.get("state") != TaskState.ACCEPTED.value
        or bool(task_row.get("integrated"))
    ):
        return expected_head, None
    try:
        brief = TaskBrief.model_validate_json(task_row["brief_json"])
    except Exception:
        return expected_head, None
    if brief.access != AccessMode.WRITE:
        return expected_head, None

    ledger.mark_task_integrated(
        run_id=run_id,
        task_id=journal_task_id,
        status="merged",
        commit_sha=actual_head,
        detail="Recovered interrupted Git merge commit.",
    )
    try:
        journal_path.unlink(missing_ok=True)
    except OSError:
        pass
    return actual_head, journal_task_id


_DIFF_OPTIONS = ("--binary", "--full-index", "--no-ext-diff", "--no-textconv", "--no-color",
                 "--src-prefix=a/", "--dst-prefix=b/")
_HYDRATION_DIRS = (".venv", "node_modules", ".oh-bros-cargo-target")
_HYDRATION_MANAGED_NAMES = frozenset({".oh-bros-hydrate.stamp", ".oh-bros-pool-busy"})
# Directories the non-Git baseline snapshot never copies (`isolation._SNAPSHOT_SKIP_TOP`).
_NON_GIT_BASELINE_SKIP_DIRS = frozenset({".git", ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__"})
_DEFERRED_MARKER = ".oh-bros-verify-deferred.json"
_HOOK_JOIN_TIMEOUT_S = 300.0
# Hydration / harness scratch entries are expected inside a verification worktree.  Anything else
# reported by `git status` means the tested tree may differ from a clean checkout of HEAD.
_GIT_STATUS_IGNORED_DIRS = frozenset(
    {
        ".venv", "node_modules", ".oh-bros-cargo-target", "__pycache__",
        ".pytest_cache", ".mypy_cache", ".ruff_cache", ".hypothesis",
    }
)
_GIT_STATUS_IGNORED_NAMES = frozenset(
    {
        ".oh-bros-hydrate.stamp", ".oh-bros-verify-deferred.json",
        ".oh-bros-proof.json", ".oh-bros-failed.json",
    }
)


def _bounded_hook_timeout(value: float) -> float:
    """Clamp a join timeout so `Thread.join` can never raise `OverflowError`."""
    return min(float(value), TIMEOUT_MAX - 1.0)


def _hook_join_timeout() -> float:
    """Bounded wait for `parallel_hook` so a stuck hook can never deadlock the workspace lock."""
    fallback = _bounded_hook_timeout(_HOOK_JOIN_TIMEOUT_S)
    raw = os.environ.get("OH_BROS_INTEGRATION_HOOK_TIMEOUT_S", "").strip()
    if not raw:
        return fallback
    try:
        value = float(raw)
    except ValueError:
        return fallback
    if not math.isfinite(value) or value <= 0:
        return fallback
    return _bounded_hook_timeout(value)


def _path_relative_to(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _integration_dir_reparse_error(run_dir: Path) -> str | None:
    """Fail-closed check before writing or removing any artifact under `run_dir / "integration"`."""
    for label, path in (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
    ):
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to touch "
                "artifacts in a redirected integration directory."
            )
    return None


def _non_git_worktree_error(project_root: Path, run_dir: Path, integration_worktree: Path) -> str | None:
    """Fail-closed isolation check for the non-Git integration snapshot.

    Verification may hydrate and execute shell checks inside this directory, so it must never be the
    live project root nor a path outside `runs/<run_id>/integration/`.  It must also be EXACTLY the
    snapshot directory `apply_run_to_main` reads (`integration/snapshot`): verifying any other
    directory would sign a proof for a tree that is never applied.
    """
    # Inspect the UNRESOLVED paths first: `Path.resolve()` (and `Path.is_dir()`) silently follow a
    # symlink/junction, so a redirected `integration`/`snapshot`/worktree would otherwise pass every
    # containment check while hydration and checks execute in the wrong tree.
    unresolved = (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
        ("integration snapshot", run_dir / "integration" / "snapshot"),
        ("integration worktree", integration_worktree),
        ("integration worktree parent", integration_worktree.parent),
    )
    for label, path in unresolved:
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to hydrate or run "
                "checks in a redirected integration worktree."
            )
    try:
        project = project_root.resolve()
        worktree = integration_worktree.resolve()
        integration_dir = (run_dir / "integration").resolve()
        snapshot_dir = (run_dir / "integration" / "snapshot").resolve()
    except OSError as exc:
        return f"Unable to resolve the integration worktree: {exc}"
    if worktree == project or _path_relative_to(worktree, project):
        return (
            f"Integration worktree {worktree} is not isolated from project root {project}; "
            "refusing to hydrate or run checks in the live workspace."
        )
    if worktree != snapshot_dir:
        if not _path_relative_to(worktree, integration_dir):
            return (
                f"Integration worktree {worktree} is outside the isolated run integration directory "
                f"{integration_dir}; refusing to hydrate or run checks."
            )
        return (
            f"Integration worktree {worktree} is not the exact integration snapshot "
            f"{snapshot_dir}; refusing to verify a tree that apply_run_to_main will never read."
        )
    return None


def _is_hydration_managed(rel: str) -> bool:
    """True for paths hydration is allowed to create without changing the verified candidate."""
    parts = [part for part in rel.replace("\\", "/").split("/") if part]
    if not parts:
        return True
    return any(part in _HYDRATION_DIRS for part in parts) or parts[-1] in _HYDRATION_MANAGED_NAMES


def _clean_relative_path(rel: str) -> str:
    clean = rel.replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _hydration_manifest_copied_files(run_dir: Path) -> set[str]:
    """Files recorded by the integration hydration manifest (`copied_env_files` / `copied_files`).

    Hydration copies allowlisted config files (and `.oh-bros-hydrate.stamp` artifacts) into the
    snapshot AFTER the pre-dispatch baseline was captured.  On a second batch those files are
    present in the snapshot but absent from the baseline, so they must never be reported as
    unlisted drift.
    """
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return set()
    if not isinstance(data, dict):
        return set()
    copied: set[str] = set()
    for key in ("copied_env_files", "copied_files"):
        entries = data.get(key)
        if not isinstance(entries, list):
            continue
        for item in entries:
            if isinstance(item, str) and item.strip():
                clean = _clean_relative_path(item.strip())
                if clean:
                    copied.add(clean)
    return copied


def _is_hydration_generated(rel: str, managed_files: set[str]) -> bool:
    return _is_hydration_managed(rel) or _clean_relative_path(rel) in managed_files


def _baseline_excluded(rel: str, snapshot_exclude: list[str]) -> bool:
    """True for paths the non-Git baseline snapshot intentionally never copied (`.env*`, excludes).

    `runner._ensure_run_baseline_snapshot` / `isolation.copy_tree_without_links` skip secret files,
    `snapshot_exclude` patterns, `.ohbros.tmp` and the standard ignored top-level directories, so an
    untouched pre-existing `.env` (or excluded cache dir) must never be reported as apply drift.
    Like `isolation._is_excluded`, every ancestor prefix is considered so an excluded DIRECTORY
    (e.g. `snapshot_exclude: ["cache"]`) also excludes the files beneath it.
    """
    parts = [part for part in _clean_relative_path(rel).split("/") if part not in ("", ".")]
    if not parts:
        return True
    for i in range(1, len(parts) + 1):
        prefix = "/".join(parts[:i])
        seg = parts[i - 1]
        if (
            seg in _NON_GIT_BASELINE_SKIP_DIRS
            or seg == "__pycache__"
            or is_secret_filename(seg)
            or seg.endswith(".ohbros.tmp")
        ):
            return True
        if path_matches_any(prefix, snapshot_exclude, basename_fallback=True):
            return True
    return False


def _readlink_or_marker(path: Path) -> str | None:
    """Link target for `path`, or `"<reparse>"` for a non-symlink reparse point (Windows junction)."""
    try:
        return os.readlink(path)
    except (OSError, NotImplementedError):
        pass
    return "<reparse>" if is_reparse_or_symlink(path) else None


def capture_project_symlinks(
    project_root: Path, snapshot_exclude: list[str] | None = None
) -> dict[str, str]:
    """Map POSIX-relative symlink/junction paths in `project_root` to their target (or `"<reparse>"`).

    `snapshot_directory_hashes` deliberately ignores links, so this snapshot is what lets apply-time
    drift detection distinguish an untouched pre-existing link from a newly introduced/retargeted one.
    """
    links: dict[str, str] = {}
    if not project_root.is_dir():
        return links
    excludes = list(snapshot_exclude or [])
    for dirpath, dirnames, filenames in os.walk(project_root, followlinks=False):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            if name in _NON_GIT_BASELINE_SKIP_DIRS:
                dirnames.remove(name)
                continue
            if not is_reparse_or_symlink(full):
                continue
            dirnames.remove(name)  # never descend into a redirected directory
            rel = full.relative_to(project_root).as_posix()
            if not _baseline_excluded(rel, excludes):
                links[rel] = _readlink_or_marker(full) or "<reparse>"
        for name in filenames:
            full = directory / name
            if not is_reparse_or_symlink(full):
                continue
            rel = full.relative_to(project_root).as_posix()
            if not _baseline_excluded(rel, excludes):
                links[rel] = _readlink_or_marker(full) or "<reparse>"
    return links


def _load_baseline_symlinks(run_dir: Path) -> dict[str, str] | None:
    path = run_dir / "baseline_symlinks.json"
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    links: dict[str, str] = {}
    for rel, target in data.items():
        if isinstance(rel, str) and isinstance(target, str):
            links[rel.replace("\\", "/")] = target
    return links


def _symlink_is_listed_or_ancestor(rel: str, listed: set[str]) -> bool:
    return any(rel == item or item.startswith(f"{rel}/") for item in listed)


def _new_unlisted_symlinks(
    project_root: Path,
    baseline_hashes: dict[str, str],
    listed: set[str],
    snapshot_exclude: list[str],
    *,
    run_dir: Path | None = None,
    baseline_symlinks: dict[str, str] | None = None,
) -> list[str]:
    """New symlinks/junctions in the live project that the hash maps cannot see.

    `snapshot_directory_hashes` deliberately ignores links, so a symlink created after verification
    would otherwise be invisible to apply-time drift detection and could redirect a listed write.
    A pre-existing link captured in `baseline_symlinks.json` (or, as a fallback, one present with the
    identical target in `run_dir/baseline_snapshot`) is baseline state, not drift.
    """
    found: list[str] = []
    if not project_root.is_dir():
        return found
    if baseline_symlinks is None and run_dir is not None:
        baseline_symlinks = _load_baseline_symlinks(run_dir)
    baseline_root = (run_dir / "baseline_snapshot") if run_dir is not None else None

    def _is_new(rel: str, full: Path) -> bool:
        if rel in listed:
            return True
        if _symlink_is_listed_or_ancestor(rel, listed):
            # A link that matches or is ancestral to a listed write must always be inspected, even
            # when it existed before: it can redirect where the verified content is written.
            return True
        current = _readlink_or_marker(full)
        if baseline_symlinks is not None:
            stored = baseline_symlinks.get(rel)
            if stored is not None and stored == current:
                return False
        elif baseline_root is not None:
            baseline_link = baseline_root.joinpath(*rel.split("/"))
            if (
                is_reparse_or_symlink(baseline_link)
                and _readlink_or_marker(baseline_link) == current
            ):
                return False
        return True

    for dirpath, dirnames, filenames in os.walk(project_root, followlinks=False):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            if name in _NON_GIT_BASELINE_SKIP_DIRS:
                dirnames.remove(name)
                continue
            if is_reparse_or_symlink(full):
                dirnames.remove(name)  # never descend into a redirected directory
                rel = full.relative_to(project_root).as_posix()
                if rel not in baseline_hashes and not _baseline_excluded(rel, snapshot_exclude) and _is_new(rel, full):
                    found.append(rel)
        for name in filenames:
            full = directory / name
            if not is_reparse_or_symlink(full):
                continue
            rel = full.relative_to(project_root).as_posix()
            if rel not in baseline_hashes and not _baseline_excluded(rel, snapshot_exclude) and _is_new(rel, full):
                found.append(rel)
    return found



def _is_dot_git_segment(seg: str) -> bool:
    """True for `.git` in any case or with Windows trailing dots/spaces (`.GIT`, `.git.`, `.git `)."""
    return seg.rstrip(". ").casefold() == ".git"


def _has_dot_git_segment(rel: str) -> bool:
    return any(_is_dot_git_segment(part) for part in rel.replace("\\", "/").split("/"))


def _is_approved_reparse_link(
    worktree: Path,
    rel_path: str,
    approved_targets: Mapping[str, str],
) -> bool:
    """True iff `rel_path` in `worktree` is STILL an actual reparse/symlink matching its approved target and type."""
    clean_rel = _clean_relative_path(rel_path).rstrip("/")
    if not clean_rel or _has_dot_git_segment(clean_rel) or not _is_safe_repo_rel(clean_rel):
        return False
    expected_raw = approved_targets.get(clean_rel)
    if not isinstance(expected_raw, str) or not expected_raw.strip():
        return False
    expected_norm = _norm_link_target(expected_raw.strip())
    if not expected_norm:
        return False
    full = worktree.joinpath(*clean_rel.split("/"))
    try:
        if not is_reparse_or_symlink(full):
            return False
        raw_target = os.readlink(full)
    except (OSError, NotImplementedError):
        return False
    direct_norm = _norm_link_target(raw_target)
    clean_target = _strip_extended_fs_prefix(raw_target)
    is_abs = os.path.isabs(clean_target)
    target_path = Path(clean_target) if is_abs else (full.parent / clean_target)
    try:
        resolved_norm = _norm_link_target(str(target_path.resolve()))
    except OSError:
        return False
    if direct_norm != expected_norm and resolved_norm != expected_norm:
        return False
    try:
        if not target_path.exists():
            return False
        target_is_dir = target_path.is_dir()
        link_is_dir = full.is_dir()
        if link_is_dir != target_is_dir:
            return False
        if sys.platform == "win32":
            lstat_attrs = int(getattr(os.lstat(full), "st_file_attributes", 0))
            if bool(lstat_attrs & 0x10) != target_is_dir:
                return False
        if not os.path.samestat(os.stat(full), os.stat(target_path)):
            return False
    except OSError:
        return False
    return True


def _git_status_path_is_scratch(path: str) -> bool:
    rel = path.replace("\\", "/")
    parts = [part for part in rel.split("/") if part not in ("", ".")]
    if not parts:
        return True
    if any(part in _GIT_STATUS_IGNORED_DIRS for part in parts):
        return True
    return parts[-1] in _GIT_STATUS_IGNORED_NAMES


def _scratch_dir_reparse_issues(
    worktree: Path,
    dir_rel: str,
    status_code: str,
    approved_targets: Mapping[str, str],
) -> list[str]:
    """Scan a real ignored/untracked scratch directory for unapproved links or replaced approved links."""
    dir_clean = _clean_relative_path(dir_rel).rstrip("/")
    if not dir_clean or not _is_safe_repo_rel(dir_clean):
        return [f"{status_code} {dir_rel}"]
    root_dir = worktree.joinpath(*dir_clean.split("/"))
    try:
        if is_reparse_or_symlink(root_dir):
            if _is_approved_reparse_link(worktree, dir_clean, approved_targets):
                return []
            return [f"{status_code} {dir_rel}"]
        if not root_dir.is_dir():
            return []
    except OSError:
        return [f"{status_code} {dir_rel}"]
    if dir_clean in approved_targets:
        return [f"{status_code} {dir_rel}"]

    issues: list[str] = []

    def _on_error(_exc: OSError) -> None:
        issues.append(f"{status_code} {dir_rel}")

    for dirpath, dirnames, filenames in os.walk(root_dir, followlinks=False, onerror=_on_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_relative_path(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                issues.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets):
                    issues.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}/")
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_relative_path(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                issues.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets):
                    issues.append(f"{status_code} {rel}")
            elif clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}")
    return issues


def _scratch_entry_reparse_issues(
    worktree: Path,
    path: str,
    status_code: str,
    approved_targets: Mapping[str, str],
) -> list[str]:
    """Verify a scratch-classified `??`/`!!` entry has no unapproved or tampered reparse links."""
    clean_no_slash = _clean_relative_path(path).rstrip("/")
    if not clean_no_slash or not _is_safe_repo_rel(clean_no_slash):
        return []
    parts = clean_no_slash.split("/")
    for idx in range(1, len(parts) + 1):
        prefix_rel = "/".join(parts[:idx])
        full = worktree.joinpath(*parts[:idx])
        try:
            is_link = is_reparse_or_symlink(full)
        except OSError:
            return [f"{status_code} {path}"]
        if is_link:
            if _is_approved_reparse_link(worktree, prefix_rel, approved_targets):
                return []
            return [f"{status_code} {path}"]
        if prefix_rel in approved_targets:
            # An approved reparse point was replaced by a regular directory or regular file.
            return [f"{status_code} {path}"]
    if path.endswith("/"):
        return _scratch_dir_reparse_issues(worktree, path, status_code, approved_targets)
    return []


def _managed_ignored_dir_unexpected(
    worktree: Path,
    dir_rel: str,
    status_code: str,
    managed: set[str],
    approved_targets: Mapping[str, str] | None = None,
) -> list[str]:
    """Verify an ignored directory reported by `--ignored=matching` holds ONLY scratch/managed files."""
    approved = approved_targets or {}
    dir_clean = dir_rel.rstrip("/")
    root_dir = worktree.joinpath(*dir_clean.split("/"))
    try:
        if is_reparse_or_symlink(root_dir) or not root_dir.is_dir():
            return [f"{status_code} {dir_rel}"]
    except OSError:
        return [f"{status_code} {dir_rel}"]
    if _clean_relative_path(dir_clean) in approved:
        return [f"{status_code} {dir_rel}"]
    unexpected: list[str] = []
    saw_managed = False

    def _on_error(_exc: OSError) -> None:
        unexpected.append(f"{status_code} {dir_rel}")

    for dirpath, dirnames, filenames in os.walk(root_dir, followlinks=False, onerror=_on_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_relative_path(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                unexpected.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved):
                    unexpected.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved:
                unexpected.append(f"{status_code} {rel}/")
                continue
            if _git_status_path_is_scratch(rel):
                dirnames.remove(name)
                unexpected.extend(
                    _scratch_dir_reparse_issues(worktree, f"{rel}/", status_code, approved)
                )
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean = _clean_relative_path(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                unexpected.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean, approved):
                    unexpected.append(f"{status_code} {rel}")
                continue
            if clean in approved:
                unexpected.append(f"{status_code} {rel}")
                continue
            if _git_status_path_is_scratch(rel):
                continue
            if clean in managed:
                saw_managed = True
                continue
            unexpected.append(f"{status_code} {rel}")
    if not unexpected and not saw_managed:
        return [f"{status_code} {dir_rel}"]
    return unexpected


def _unexpected_git_status(
    worktree: Path,
    *,
    managed_files: set[str] | None = None,
    allowed_reparse_targets: Mapping[str, str] | None = None,
) -> list[str]:
    """Unexpected dirty/untracked/ignored entries, so a proof never vouches for a tree differing from HEAD.

    Scratch/hydration ignores apply ONLY to untracked (`??`) and gitignored (`!!`) entries.  A
    tracked file whose path happens to live under `src/node_modules/` (or another scratch-named
    directory) is still code the proof would vouch for, so its modification/add/delete/rename must
    always be rejected.  Arbitrary gitignored files (e.g. a leftover `generated/version.py`) are
    reported unless they are genuine scratch paths or explicitly recorded in `managed_files`
    (hydration-copied config/env files from `hydration_manifest.json`).  Reparse points/symlinks
    inside scratch/ignored paths are never exempted unless they strictly match `allowed_reparse_targets`.
    """
    raw = _git(
        worktree,
        "status",
        "--porcelain=v1",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "-z",
    )
    managed = {
        clean
        for item in (managed_files or set())
        if (clean := _clean_relative_path(item))
    }
    approved_targets: dict[str, str] = {
        clean: _norm_link_target(target.strip())
        for raw_rel, target in (allowed_reparse_targets or {}).items()
        if (clean := _clean_relative_path(raw_rel).rstrip("/"))
        and not _has_dot_git_segment(clean)
        and isinstance(target, str)
        and target.strip()
    }
    unexpected: list[str] = []
    for entry in raw.split(b"\0"):
        if not entry:
            continue
        line = os.fsdecode(entry)
        if len(line) < 4 or line[2] != " ":
            if line:
                unexpected.append(line)
            continue
        status_code = line[:2]
        path = line[3:].replace("\\", "/")
        if status_code in ("??", "!!"):
            if _git_status_path_is_scratch(path):
                issues = _scratch_entry_reparse_issues(worktree, path, status_code, approved_targets)
                if issues:
                    unexpected.extend(issues)
                continue
            clean = _clean_relative_path(path)
            if managed:
                if clean in managed:
                    target = worktree.joinpath(*clean.split("/"))
                    try:
                        if not is_reparse_or_symlink(target):
                            continue
                    except OSError:
                        pass
                elif clean.endswith("/") and any(m.startswith(clean) for m in managed):
                    unexpected.extend(
                        _managed_ignored_dir_unexpected(
                            worktree, clean, status_code, managed, approved_targets
                        )
                    )
                    continue
        unexpected.append(f"{status_code} {path}")
    # Also verify every approved reparse target that exists on disk still matches its approved link
    # target and type (catches an approved junction replaced by an empty regular directory, which
    # `git status` does not list).
    for rel in sorted(approved_targets):
        if not _is_safe_repo_rel(rel):
            continue
        full = worktree.joinpath(*rel.split("/"))
        if os.path.lexists(full) and not _is_approved_reparse_link(worktree, rel, approved_targets):
            if not any(
                entry.endswith(f" {rel}") or entry.endswith(f" {rel}/") or f" {rel}/" in entry
                for entry in unexpected
            ):
                unexpected.append(f"!! {rel} (reparse mismatch)")
    return unexpected


def _deferred_marker_path(run_dir: Path) -> Path:
    return run_dir / "integration" / _DEFERRED_MARKER


def _mark_verification_deferred(run_dir: Path, run_id: str, state_id: str | None) -> None:
    marker = _deferred_marker_path(run_dir)
    marker.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(
        marker,
        json.dumps({"run_id": run_id, "state_id": state_id, "deferred": True}, ensure_ascii=False),
    )


def _clear_verification_deferred(run_dir: Path) -> None:
    try:
        _deferred_marker_path(run_dir).unlink(missing_ok=True)
    except OSError:
        pass


def _verification_deferred(run_dir: Path) -> bool:
    return _deferred_marker_path(run_dir).is_file()


def _write_git_diff(worktree: Path, patch_path: Path, *refs: str, index: Path | None = None) -> bool:
    patch_path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=patch_path.parent) as scratch:
        output = Path(scratch).resolve() / "diff"
        _git(worktree, "diff", *_DIFF_OPTIONS, f"--output={output}", *refs, "--", index=index)
        output.replace(patch_path)
    return patch_path.stat().st_size > 0


def export_task_patch_git(
    task_wt: Path, base_commit: str, patch_path: Path, *, write_scope: list[str] | None = None,
    exclude_paths: tuple[str, ...] = (),
) -> bool:
    """Atomically export a byte-exact patch, including new/deleted files. Return whether it is nonempty."""
    if _git_revision(task_wt) != base_commit:
        raise ValueError(f"Task worktree HEAD differs from run base {base_commit}: {task_wt}")
    def in_scope(name: bytes) -> bool:
        path = os.fsdecode(name)
        return path not in exclude_paths and _matches_scope(path, write_scope or [])

    # Preserve staged modes and explicitly added ignored files. All staging below uses the copy.
    with TemporaryDirectory() as scratch:
        index = Path(scratch).resolve() / "index"
        source = _git(task_wt, "rev-parse", "--path-format=absolute", "--git-path", "index").removesuffix(b"\n")
        shutil.copy2(os.fsdecode(source), index)
        pathspec = ("--pathspec-from-file=-", "--pathspec-file-nul")
        if write_scope or exclude_paths:
            staged = _git(task_wt, "diff", "--cached", "--name-only", "--no-renames", "-z", base_commit, index=index)
            outside = [name for name in staged.split(b"\0") if name and not in_scope(name)]
            if outside:
                _git(task_wt, "--literal-pathspecs", "restore", "--staged", f"--source={base_commit}", *pathspec,
                     index=index, stdin=b"\0".join(outside) + b"\0")
        excludes = [f"--exclude=/{name}" for name in _HYDRATION_DIRS]
        candidates = _git(task_wt, "ls-files", "-z", "--modified", "--others", "--exclude-standard", *excludes, index=index)
        selected = [name for name in candidates.split(b"\0") if name and in_scope(name)]
        if selected:
            _git(task_wt, "--literal-pathspecs", "add", "-A", *pathspec,
                 index=index, stdin=b"\0".join(selected) + b"\0")
        return _write_git_diff(task_wt, patch_path, "--cached", base_commit, index=index)


def _record_conflict(
    run_dir: Path, task: dict[str, Any], ledger: Ledger, error: str, details: str = ""
) -> dict[str, Any]:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    integration_dir = run_dir / "integration"
    conflicts_dir = integration_dir / "conflicts"
    # Never write conflict artifacts into a redirected `run_dir`, `integration/`, or `conflicts/` dir.
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is None:
        try:
            if is_reparse_or_symlink(conflicts_dir):
                dir_error = f"The conflicts directory {conflicts_dir} is a symlink or reparse point."
        except OSError as exc:
            dir_error = f"Unable to inspect conflicts directory {conflicts_dir}: {exc}"
    if dir_error is not None:
        already_recorded = any(
            row["task_id"] == task_id
            and row["status"] == "conflict"
            and row.get("detail") == error[:240]
            for row in ledger.list_integrations(task["run_id"])
        )
        if not already_recorded:
            ledger.mark_task_integrated(
                run_id=task["run_id"],
                task_id=task_id,
                status="conflict",
                conflict_pack_ref=None,
                detail=error[:240],
            )
        return {
            "task_id": task_id,
            "error": error[:240],
            "conflict_pack_ref": None,
            "suggested_conflict_brief": {
                "role": "implement",
                "risk": "high",
                "access": "write",
                "goal": f"Resolve integration merge conflict for task {task_id}: {brief.goal}",
                "upstream_refs": [],
                "write_scope": brief.write_scope,
            },
        }
    pack = conflicts_dir / f"{task_id}.md"
    diagnostic = (
        f"# Integration Conflict Diagnostic: {task_id}\n\n"
        f"- Run: {task['run_id']}\n- Goal: {brief.goal}\n- Write scope: {brief.write_scope}\n\n"
        f"## Integration error\n\n{error}\n\n{details}\n"
    ).replace("\r\n", "\n").replace("\r", "\n")
    already_recorded = False
    if pack.is_file() and not is_reparse_or_symlink(pack) and pack.read_text("utf-8") == diagnostic:
        already_recorded = any(
            row["task_id"] == task_id and row["status"] == "conflict" for row in ledger.list_integrations(task["run_id"])
        )
    if not already_recorded:
        write_text_atomic(pack, diagnostic)
        write_text_atomic(pack.with_suffix(".json"), json.dumps({
            "task_id": task_id, "run_id": task["run_id"], "goal": brief.goal, "write_scope": brief.write_scope,
            "error": error, "details": details,
        }, ensure_ascii=False, indent=2))
        ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="conflict",
                                    conflict_pack_ref=str(pack), detail=error[:240])
    return {
        "task_id": task_id, "error": error[:240], "conflict_pack_ref": str(pack),
        "suggested_conflict_brief": {
            "role": "implement", "risk": "high", "access": "write",
            "goal": f"Resolve integration merge conflict for task {task_id}: {brief.goal}",
            "upstream_refs": [str(pack)], "write_scope": brief.write_scope,
        },
    }


def _worker_artifacts(task: dict[str, Any], run_dir: Path) -> tuple[str, ...]:
    manifest = run_dir / "tasks" / task["task_id"] / f"a{task['attempt']}" / "hydration_manifest.json"
    copied = json.loads(manifest.read_text("utf-8")).get("copied_env_files", []) if manifest.is_file() else []
    return (".oh-bros-pool-busy", *copied)


def _integrate_single_git_task(
    task: dict[str, Any], task_wt: Path, base_commit: str, int_wt: Path, run_dir: Path, ledger: Ledger
) -> dict[str, Any] | None:
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is not None:
        raise ValueError(dir_error)
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    patch = run_dir / "integration" / f"{task_id}.patch"
    excluded = _worker_artifacts(task, run_dir)
    changed = export_task_patch_git(task_wt, base_commit, patch, write_scope=brief.write_scope, exclude_paths=excluded)
    head = _git_revision(int_wt)
    journal_path = run_dir / "integration" / _PENDING_GIT_MERGE_JOURNAL
    committed = False
    if changed:
        if _git(int_wt, "status", "--porcelain=v1", "--untracked-files=no"):
            raise ValueError(f"Integration index or tracked files have local changes: {int_wt}")
        if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(journal_path):
            raise ValueError(
                f"Refusing to write pending Git merge journal into redirected path: {journal_path}"
            )
        patch_paths = _extract_patch_paths(int_wt, patch)
        attribution = _compute_patch_attribution(int_wt, head, patch, patch_paths)
        write_text_atomic(
            journal_path,
            json.dumps(
                {
                    "stage": "applying",
                    "run_id": task["run_id"],
                    "task_id": task_id,
                    "parent_sha": head,
                    "patch_paths": patch_paths,
                    "preimage_blobs": attribution.preimage_blobs,
                    "expected_blobs": attribution.expected_blobs,
                    "expected_tree_sha": attribution.expected_tree_sha,
                    "partial_expected_blobs": attribution.partial_expected_blobs,
                    "expected_unmerged": attribution.expected_unmerged,
                },
                ensure_ascii=False,
                indent=2,
            ),
        )
        try:
            _git(int_wt, "apply", "--3way", "--index", "--whitespace=nowarn", str(patch))
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            unmerged = _git(int_wt, "ls-files", "--unmerged").decode("utf-8", errors="replace")
            # Roll back only changes provably attributable to this patch, preserving operator edits.
            _rollback_git_merge_safely(int_wt, head, attribution)
            journal_path.unlink(missing_ok=True)
            try:
                _git(int_wt, "apply", "--reverse", "--check", "--cached", str(patch))
            except RuntimeError:
                with patch.open("rb") as stream:
                    incoming = stream.read(6000).decode("utf-8", errors="replace")
                with TemporaryDirectory(dir=patch.parent) as scratch:
                    current_patch = Path(scratch) / "current.patch"
                    _write_git_diff(int_wt, current_patch, base_commit, head)
                    with current_patch.open("rb") as stream:
                        current = stream.read(6000).decode("utf-8", errors="replace")
                return _record_conflict(run_dir, task, ledger, f"git apply --3way --index: {exc}",
                                        f"## Unmerged index entries\n~~~text\n{unmerged}\n~~~\n"
                                        f"## Incoming task patch\n~~~diff\n{incoming}\n~~~\n"
                                        f"## Current integration diff\n~~~diff\n{current}\n~~~")
        try:
            has_staged = bool(_git(int_wt, "diff", "--cached", "--name-only", "-z"))
        except (RuntimeError, subprocess.TimeoutExpired):
            _rollback_git_merge_safely(int_wt, head, attribution)
            journal_path.unlink(missing_ok=True)
            raise
        if has_staged:
            goal_summary = " ".join(brief.goal[:72].splitlines()).strip()
            commit_subject = f"oh-bros({task_id}): {goal_summary}".strip()
            try:
                staged_tree = _git(int_wt, "write-tree").decode("ascii").strip()
            except (RuntimeError, subprocess.TimeoutExpired):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise
            if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(journal_path):
                _rollback_git_merge_safely(int_wt, head, attribution)
                raise ValueError(
                    f"Refusing to write pending Git merge journal into redirected path: {journal_path}"
                )
            try:
                write_text_atomic(
                    journal_path,
                    json.dumps(
                        {
                            "stage": "committing",
                            "run_id": task["run_id"],
                            "task_id": task_id,
                            "parent_sha": head,
                            "tree_sha": staged_tree,
                            "commit_subject": commit_subject,
                            "patch_paths": patch_paths,
                        },
                        ensure_ascii=False,
                        indent=2,
                    ),
                )
            except Exception:
                _rollback_git_merge_safely(int_wt, head, attribution)
                try:
                    if not is_reparse_or_symlink(journal_path):
                        journal_path.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            try:
                _git(
                    int_wt,
                    "-c",
                    "user.name=Oh-Bros Hub",
                    "-c",
                    "user.email=oh-bros@local",
                    "commit",
                    "-m",
                    commit_subject,
                )
            except (RuntimeError, subprocess.TimeoutExpired):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise
            head = _git_revision(int_wt)
            committed = True
        else:
            journal_path.unlink(missing_ok=True)
    try:
        ledger.mark_task_integrated(
            run_id=task["run_id"],
            task_id=task_id,
            status="merged",
            commit_sha=head,
            detail="" if changed else "Empty diff (no-op).",
        )
    except Exception as exc:
        if committed:
            raise _PostCommitLedgerError(exc) from exc
        raise
    if committed:
        try:
            journal_path.unlink(missing_ok=True)
        except OSError:
            pass
    return None


class _FileConflict(ValueError):
    def __init__(self, conflicts: list[str]) -> None:
        self.conflicts = conflicts
        super().__init__("SHA-256 preflight or file conflict: " + "; ".join(conflicts))


def _file_path(root: Path, rel: str, *, directory: bool = False) -> Path:
    relative = Path(rel)
    if relative.anchor or not relative.parts or ".." in relative.parts:
        raise ValueError(f"Invalid snapshot path: {rel!r}")
    path = root
    for component in relative.parts:
        if is_reparse_or_symlink(path) or (path.exists() and not path.is_dir()):
            raise ValueError(f"{rel}: expected a regular parent directory at {path}")
        path = path / component
    if is_reparse_or_symlink(path) or (path.exists() and not (path.is_dir() if directory else path.is_file())):
        raise ValueError(f"{rel}: unexpected type of snapshot path at {path}")
    return path


def _sha256(path: Path) -> str | None:
    try:
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()
    except FileNotFoundError:
        return None


_UNCHECKED = object()


def _install_file(
    source: Path, target: Path, digest: str | None, *, expected: str | None | object = _UNCHECKED
) -> None:
    def check_destination() -> None:
        if expected is not _UNCHECKED and _sha256(target) != expected:
            raise _FileConflict([f"{target} changed during copy"])

    if digest is None:
        check_destination()
        target.unlink(missing_ok=True)
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        shutil.copy2(source, staged)
        if _sha256(staged) != digest:
            raise _FileConflict([f"{source} changed during copy"])
        check_destination()
        staged.replace(target)
    finally:
        staged.unlink(missing_ok=True)


def _remove_empty_dirs(root: Path, directories: set[str]) -> None:
    for rel in sorted(directories, key=lambda item: len(Path(item).parts), reverse=True):
        directory = _file_path(root, rel, directory=True)
        if directory.is_dir() and not any(directory.iterdir()):
            directory.rmdir()


@contextmanager
def _file_transaction(
    target: Path, source: Path, changes: dict[str, tuple[str | None, str | None]], backup: Path, *,
    on_prepared: Callable[[set[str]], None] | None = None,
    on_restored: Callable[[], None] | None = None,
) -> Iterator[set[str]]:
    """Check every preimage and postimage before writing. Undo completed replacements on an I/O failure."""
    if not target.is_dir() or is_reparse_or_symlink(target):
        raise _FileConflict([f"Missing or redirected target directory: {target}"])
    conflicts: list[str] = []
    for rel, (before, after) in changes.items():
        try:
            if _sha256(_file_path(target, rel)) != before:
                conflicts.append(f"{rel} (destination differs from expected SHA-256)")
            if _sha256(_file_path(source, rel)) != after:
                conflicts.append(f"{rel} (source differs from expected SHA-256)")
        except (OSError, ValueError) as exc:
            conflicts.append(str(exc))
    if conflicts:
        raise _FileConflict(conflicts)

    completed: list[str] = []
    created_dirs: set[str] = set()
    for rel, (before, _) in changes.items():
        destination = _file_path(target, rel)
        if before is not None:
            _install_file(destination, _file_path(backup, rel), before)
        parent = destination.parent
        while parent != target and not parent.exists():
            created_dirs.add(parent.relative_to(target).as_posix())
            parent = parent.parent
    if on_prepared:
        on_prepared(created_dirs)
    try:
        for rel, (before, after) in changes.items():
            destination = _file_path(target, rel)
            _install_file(_file_path(source, rel), destination, after, expected=before)
            completed.append(rel)
        yield created_dirs
    except Exception:
        for rel in reversed(completed):
            before, after = changes[rel]
            destination = _file_path(target, rel)
            if _sha256(destination) != after:
                raise RuntimeError(f"{rel} changed during recovery; originals are in {backup}")
            _install_file(_file_path(backup, rel), destination, before, expected=after)
        _remove_empty_dirs(target, created_dirs)
        if on_restored:
            on_restored()
        raise


def _task_starting_baseline(
    task_dir: Path, *, run_dir: Path | None = None, task_id: str | None = None
) -> Path | None:
    """The snapshot captured for THIS task when it started.

    `runner.py` moves a hydrated non-Git baseline into
    `run_dir/tasks/<task_id>/baselines/<worktree-name>` and removes the old sibling `.baseline`;
    check that location FIRST (rejecting any symlink/reparse redirection), then fall back to the
    legacy sibling `.baseline` / `.baseline-*` names.  A dependant non-Git task starts from the
    already-integrated snapshot, so its baseline includes upstream tasks' edits.  Comparing it
    against the run's original baseline would misread a revert (or a second edit) of upstream work
    as a conflict.
    """
    if run_dir is not None and task_id:
        moved = run_dir / "tasks" / task_id / "baselines" / task_dir.name
        if moved.is_dir() and not is_reparse_or_symlink(moved):
            return moved
    direct = task_dir.parent / f"{task_dir.name}.baseline"
    if direct.is_dir() and not is_reparse_or_symlink(direct):
        return direct
    candidates = sorted(
        path
        for path in task_dir.parent.glob(f"{task_dir.name}.baseline-*")
        if path.is_dir() and not is_reparse_or_symlink(path)
    )
    return candidates[0] if len(candidates) == 1 else None


def _non_git_integration_target_error(run_dir: Path) -> str | None:
    """Fail-closed check of every directory a non-Git merge will create/write under `run_dir`.

    This must run BEFORE `_integrate_non_git_task` creates `integration/`, materializes the snapshot,
    or writes `manifest.json`: a symlinked/junction `integration` directory would otherwise redirect
    the whole merge into an attacker-controlled tree even when verification is deferred.
    """
    targets = (
        ("run directory", run_dir),
        ("integration directory", run_dir / "integration"),
        ("integration snapshot", run_dir / "integration" / "snapshot"),
        ("baseline snapshot", run_dir / "baseline_snapshot"),
    )
    for label, path in targets:
        try:
            redirected = is_reparse_or_symlink(path)
        except OSError as exc:
            return f"Unable to inspect the {label} for symlink/reparse points: {exc}"
        if redirected:
            return (
                f"The {label} {path} is a symlink or reparse point; refusing to merge into a "
                "redirected integration directory."
            )
    try:
        root = run_dir.resolve()
    except OSError as exc:
        return f"Unable to resolve the run directory: {exc}"
    for label, path in targets[1:]:
        try:
            resolved = path.resolve()
        except OSError as exc:
            return f"Unable to resolve the {label}: {exc}"
        if resolved != root and not _path_relative_to(resolved, root):
            return (
                f"The {label} {resolved} is outside the run directory {root}; refusing to merge."
            )
    return None


def _integrate_non_git_task(task: dict[str, Any], task_dir: Path, run_dir: Path, ledger: Ledger) -> None:
    task_id = task["task_id"]
    brief = TaskBrief.model_validate_json(task["brief_json"])
    directory = run_dir / "integration"
    snapshot = directory / "snapshot"
    manifest_path = directory / "manifest.json"
    baseline = run_dir / "baseline_snapshot"
    # Validate the destination tree BEFORE creating `integration/` or writing any manifest/snapshot.
    # `defer_verification=True` must never bypass this: the merge itself writes the redirected target.
    target_error = _non_git_integration_target_error(run_dir)
    if target_error is not None:
        raise ValueError(target_error)
    if not baseline.is_dir():
        raise ValueError("Missing pre-dispatch baseline snapshot; cannot infer it from the live project.")
    task_baseline = _task_starting_baseline(task_dir, run_dir=run_dir, task_id=task_id)
    if task_baseline is None:
        # Legacy/synthetic workspaces may not have a recorded task baseline; the run baseline is the
        # only safe fallback (real dependant tasks always get a `.baseline` sibling on prepare).
        task_baseline = baseline
    directory.mkdir(parents=True, exist_ok=True)
    if not snapshot.exists():
        if manifest_path.exists():
            raise ValueError(f"Snapshot missing for existing integration manifest: {snapshot}")
        with TemporaryDirectory(dir=directory) as scratch:
            copy = Path(scratch) / "snapshot"
            shutil.copytree(baseline, copy, symlinks=True)
            copy.replace(snapshot)

    run_original = snapshot_directory_hashes(baseline)
    original = snapshot_directory_hashes(task_baseline)
    candidate = snapshot_directory_hashes(task_dir)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {"files": {}}
    files = manifest["files"]
    changes: dict[str, tuple[str | None, str | None]] = {}
    conflicts: list[str] = []
    excluded = _worker_artifacts(task, run_dir)
    for rel in sorted(original.keys() | candidate.keys()):
        before, after = original.get(rel), candidate.get(rel)
        if before == after or rel in excluded or not _matches_scope(rel, brief.write_scope):
            continue
        if before is None and rel.split("/", 1)[0] in _HYDRATION_DIRS:
            continue
        prior = files.get(rel)
        if prior:
            if before == prior["new_sha256"]:
                # This task started AFTER the prior task was integrated: its delta applies to the
                # snapshot cleanly (including reverting or further editing the prior task's work).
                pass
            elif prior["new_sha256"] == after:
                # Same final content the previous task already integrated: nothing new to write.
                continue
            else:
                conflicts.append(f"{rel} (already changed by {prior['task_id']})")
                continue
        changes[rel] = (before, after)
        run_before = run_original.get(rel)
        files[rel] = {
            "task_id": task_id,
            "op": "delete" if after is None else "add" if run_before is None else "modify",
            # The manifest's baseline is the LIVE project pre-apply state (the run baseline), not
            # this dependant task's upstream-inclusive starting snapshot.
            "baseline_sha256": run_before, "new_sha256": after,
        }
    if conflicts:
        raise _FileConflict(conflicts)
    with TemporaryDirectory(dir=directory) as scratch:
        with _file_transaction(snapshot, task_dir, changes, Path(scratch)):
            write_text_atomic(manifest_path, json.dumps(manifest, indent=2, ensure_ascii=False))
    ledger.set_run_integration_info(task["run_id"], worktree=str(snapshot))
    ledger.mark_task_integrated(run_id=task["run_id"], task_id=task_id, status="merged", detail=f"{len(changes)} file(s)")


def integrate_accepted_tasks(
    run_id: str,
    *,
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    defer_verification: bool = False,
    max_parallel_checks: int = 4,
) -> IntegrationOutcome:
    """Drain every newly ready accepted write task, including dependants unlocked in this call.

    `defer_verification=True` merges the whole ready frontier without running checks so a
    `integrate_batch(...)` pass can verify the final tree exactly once (fail-closed: no passing
    `integration_verifications` row is written until that authoritative verification runs).
    """
    paths = paths or resolve_paths()
    with _locked_run(run_id, ledger, paths) as run:
        return _drain(
            run, ledger, paths, defer_verification=defer_verification, max_parallel_checks=max_parallel_checks
        )


def integrate_batch(
    run_id: str,
    *,
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
) -> IntegrationOutcome:
    """Merge the ready frontier in one pass, then verify the final tree exactly once.

    When `parallel_hook` is given (e.g. cross-family blind review), it runs concurrently with the
    full integration verification and is joined before returning. Hook exceptions propagate only
    after the authoritative `integration_verifications` row and read-only `proof.json` are durable.
    """
    paths = paths or resolve_paths()
    with _locked_run(run_id, ledger, paths) as run:
        outcome = _drain(
            run,
            ledger,
            paths,
            max_parallel_checks=max_parallel_checks,
            verify_without_new_merges=True,
            parallel_hook=parallel_hook,
            batch_mode=True,
        )
        outcome.batch_mode = True
        outcome.verification_deferred = False
        return outcome


def _drain(
    run: dict[str, Any],
    ledger: Ledger,
    paths: OhBrosPaths,
    *,
    defer_verification: bool = False,
    max_parallel_checks: int = 4,
    verify_without_new_merges: bool = False,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    batch_mode: bool = False,
) -> IntegrationOutcome:
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    run_dir = paths.runs_dir / run_id
    base = run.get("base_commit")
    outcome = IntegrationOutcome(integration_branch=run.get("integration_branch"),
                                 integration_worktree=run.get("integration_worktree"))
    attempted: set[str] = set()
    skipped = {row["task_id"] for row in ledger.list_integrations(run_id) if row["status"] == "skipped"}
    int_wt: Path | None = None
    if base:
        integration_log = ledger.list_integrations(run_id)
        prior_integration = bool(
            run.get("integration_worktree")
            or run.get("integration_branch")
            or any(row.get("status") == "merged" for row in integration_log)
        )
        if prior_integration:
            # Validate the integration worktree/branch/HEAD ancestry BEFORE hydration or signing a
            # proof, even when this batch has no pending merges.
            recovered_tasks: list[str] = []
            try:
                outcome.integration_branch, int_wt = _ensure_git_integration_env(
                    run, ledger=ledger, paths=paths, recovered_tasks=recovered_tasks
                )
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                raise ValueError(
                    f"Integration environment validation failed before verification: {exc}"
                ) from exc
            outcome.integration_worktree = str(int_wt)
            for recovered_id in recovered_tasks:
                if recovered_id not in outcome.merged_tasks:
                    outcome.merged_tasks.append(recovered_id)
    while True:
        tasks = ledger.list_tasks(run_id)
        candidates = []
        satisfied = set()
        outcome.pending_deps_tasks = []
        for task in tasks:
            if task["state"] != TaskState.ACCEPTED.value:
                continue
            task_id = task["task_id"]
            if task["integrated"]:
                satisfied.add(task_id)
            elif TaskBrief.model_validate_json(task["brief_json"]).access == AccessMode.READ_ONLY:
                satisfied.add(task_id)
                if task_id not in skipped:
                    ledger.mark_task_integrated(run_id=run_id, task_id=task_id, status="skipped", detail="read_only")
                    skipped.add(task_id)
            elif task_id not in attempted:
                candidates.append(task)

        ready = []
        for task in candidates:
            task_id = task["task_id"]
            # Unknown / cancelled / unaccepted / unintegrated dependencies never satisfy the gate.
            if satisfied.issuperset(json.loads(task["depends_on_json"] or "[]")):
                ready.append(task)
            else:
                outcome.pending_deps_tasks.append(task_id)
        if not ready:
            break
        for task in ready:
            task_id = task["task_id"]
            attempted.add(task_id)
            try:
                if task["attempt"] and json.loads(task.get("result_json") or "{}").get("attempt") != task["attempt"]:
                    raise ValueError("Worker has no completed result for its current attempt.")
                if not task.get("worktree_path") or not Path(task["worktree_path"]).is_dir():
                    raise ValueError("Accepted write task has no worker workspace.")
                worker = Path(task["worktree_path"])
                if base:
                    _checked_worktree(worker, project_root)
                    if int_wt is None:
                        newly_recovered: list[str] = []
                        outcome.integration_branch, int_wt = _ensure_git_integration_env(
                            run, ledger=ledger, paths=paths, recovered_tasks=newly_recovered
                        )
                        outcome.integration_worktree = str(int_wt)
                        for recovered_id in newly_recovered:
                            if recovered_id not in outcome.merged_tasks:
                                outcome.merged_tasks.append(recovered_id)
                        if task_id in newly_recovered:
                            continue
                    task_base = task.get("base_commit_used") or base
                    conflict = _integrate_single_git_task(task, worker, task_base, int_wt, run_dir, ledger)
                    if conflict:
                        outcome.conflicts.append(conflict)
                        continue
                else:
                    _integrate_non_git_task(task, worker, run_dir, ledger)
                    outcome.integration_worktree = str(run_dir / "integration" / "snapshot")
                outcome.merged_tasks.append(task_id)
            except _PostCommitLedgerError as exc:
                raise exc.original from exc
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                conflict = _record_conflict(run_dir, task, ledger, str(exc))
                if isinstance(exc, _FileConflict):
                    conflict["conflicts"] = exc.conflicts
                outcome.conflicts.append(conflict)

    if defer_verification:
        # Fail-closed batch finalization: merge everything now, verify the final tree exactly once later.
        outcome.verification_deferred = True
        outcome.verification_runs_count = 0
        outcome.verification_passed = False
        outcome.verification_detail = "Verification deferred for batch finalization."
        if outcome.integration_worktree:
            dir_error = _integration_dir_reparse_error(run_dir)
            if dir_error is not None:
                outcome.verification_detail = dir_error
            else:
                state_id = _integration_state_id(run_dir, Path(outcome.integration_worktree), git=bool(base))
                _mark_verification_deferred(run_dir, run_id, state_id)
        return outcome

    # Retrying accept without a new tree must retain its last frozen verification result.
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    blocked_by_conflicts = verify_without_new_merges and bool(outcome.conflicts)
    should_verify = (
        bool(outcome.integration_worktree)
        and not blocked_by_conflicts
        and (bool(outcome.merged_tasks) or verify_without_new_merges)
    )
    if should_verify and outcome.integration_worktree:
        _verify_integration(
            run,
            ledger,
            outcome,
            run_dir,
            max_parallel_checks=max_parallel_checks,
            parallel_hook=parallel_hook,
            batch_mode=batch_mode,
        )
    elif outcome.integration_worktree:
        dir_error = _integration_dir_reparse_error(run_dir)
        if dir_error is not None:
            outcome.verification_passed = False
            outcome.verification_detail = dir_error
        else:
            int_wt_path = Path(outcome.integration_worktree)
            current_state = _integration_state_id(run_dir, int_wt_path, git=bool(base))
            if _verification_deferred(run_dir):
                outcome.verification_passed = False
                outcome.verification_detail = "Verification deferred for batch finalization."
            marker_info = _read_verification_failure_marker(run_dir)
            if marker_info is not None and (marker_info[1] is None or marker_info[1] == current_state):
                outcome.verification_passed, outcome.verification_detail = False, marker_info[0]
            if outcome.verification_passed:
                spec_digest = compute_spec_digest([b for _, b in _integrated_write_tasks(ledger.list_tasks(run_id))])
                proof_row = ledger.get_integration_verification(run_id, integration_state_id=current_state, spec_digest=spec_digest)
                if proof_row is not None and not bool(proof_row["passed"]):
                    outcome.verification_passed = False
                    outcome.verification_detail = str(proof_row.get("detail") or "Integration verification failed")
    elif (dir_error := _integration_dir_reparse_error(run_dir)) is not None:
        outcome.verification_passed = False
        outcome.verification_detail = dir_error
    elif verification_failure.is_file():
        marker_info = _read_verification_failure_marker(run_dir)
        if marker_info is not None:
            outcome.verification_passed, outcome.verification_detail = False, marker_info[0]
    return outcome


def _remove_proof_file(proof_path: Path) -> None:
    try:
        if not is_reparse_or_symlink(proof_path) and proof_path.exists():
            os.chmod(proof_path, 0o644)
        proof_path.unlink(missing_ok=True)
    except OSError:
        pass


def _hydration_manifest_allowed_reparse_targets(run_dir: Path) -> dict[str, str]:
    """Approved reparse-point relative paths mapped to normalized targets from `hydration_manifest.json`."""
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        if is_reparse_or_symlink(manifest) or not manifest.is_file():
            return {}
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    allowed: dict[str, str] = {}
    targets = data.get("allowed_reparse_targets")
    if isinstance(targets, dict):
        for raw_rel, raw_target in targets.items():
            if (
                isinstance(raw_rel, str)
                and raw_rel.strip()
                and isinstance(raw_target, str)
                and raw_target.strip()
            ):
                clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
                norm_target = _norm_link_target(raw_target.strip())
                if clean and norm_target and not _has_dot_git_segment(clean):
                    allowed[clean] = norm_target
    entries = data.get("allowed_reparse")
    if isinstance(entries, list):
        for item in entries:
            if not isinstance(item, dict):
                continue
            raw_rel = item.get("rel_path")
            raw_target = item.get("normalized_target") or item.get("resolved_target")
            if (
                isinstance(raw_rel, str)
                and raw_rel.strip()
                and isinstance(raw_target, str)
                and raw_target.strip()
            ):
                clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
                norm_target = _norm_link_target(raw_target.strip())
                if clean and norm_target and not _has_dot_git_segment(clean):
                    allowed.setdefault(clean, norm_target)
    return allowed


def _hydration_manifest_allowed_reparse(run_dir: Path) -> set[str]:
    """Reparse-point relative paths explicitly recorded in `hydration_manifest.json`."""
    return set(_hydration_manifest_allowed_reparse_targets(run_dir).keys())


def _non_git_snapshot_symlinks(
    int_wt: Path,
    allowed_reparse: Mapping[str, str] | set[str],
    *,
    listed: set[str] | None = None,
) -> list[str]:
    """Find symlinks/junctions (and unlisted `.git` dirs) inside a non-Git integration snapshot.

    `snapshot_directory_hashes` and `tree_fingerprint` ignore links and `.git` directories, so a
    symlink/junction (including one named `.git`, `.GIT`, `.venv`, or nested inside a real
    `node_modules/` / `.venv/`) or an unlisted `.git` directory inside `integration/snapshot`
    would otherwise be invisible to drift/state checks while letting verification read files that
    `apply_run_to_main` will never deliver.
    """
    found: list[str] = []
    if not int_wt.is_dir():
        return found
    approved_targets: dict[str, str] | None = None
    if isinstance(allowed_reparse, Mapping):
        approved_targets = {
            clean: _norm_link_target(target.strip())
            for raw, target in allowed_reparse.items()
            if (clean := _clean_relative_path(raw).rstrip("/"))
            and not _has_dot_git_segment(clean)
            and isinstance(target, str)
            and target.strip()
        }
        allowed: set[str] = set(approved_targets.keys())
    else:
        allowed = {
            clean
            for raw in allowed_reparse
            if (clean := _clean_relative_path(raw).rstrip("/")) and not _has_dot_git_segment(clean)
        }
    listed_clean = (
        {clean for raw in listed if (clean := _clean_relative_path(raw))}
        if listed is not None
        else None
    )

    def _is_link_exempt(clean_rel: str) -> bool:
        if approved_targets is not None:
            return _is_approved_reparse_link(int_wt, clean_rel, approved_targets)
        return clean_rel in allowed

    def _link_issue_label(rel: str, clean_rel: str) -> str:
        if approved_targets is not None and clean_rel in approved_targets:
            return f"{rel} (symlink target mismatch)"
        return f"{rel} (symlink)"

    def _on_walk_error(exc: OSError) -> None:
        raw = exc.filename
        if isinstance(raw, (str, bytes)):
            try:
                rel_err = Path(os.fsdecode(raw)).relative_to(int_wt).as_posix()
            except ValueError:
                rel_err = os.fsdecode(raw)
        else:
            rel_err = "<walk-error>"
        clean_err = _clean_relative_path(rel_err)
        if clean_err not in allowed and not _is_hydration_managed(rel_err):
            found.append(f"{rel_err} (unreadable)")

    for dirpath, dirnames, filenames in os.walk(int_wt, followlinks=False, onerror=_on_walk_error):
        directory = Path(dirpath)
        for name in list(dirnames):
            full = directory / name
            rel = full.relative_to(int_wt).as_posix()
            clean_rel = _clean_relative_path(rel).rstrip("/")
            # Check reparse/symlink FIRST — before `.git` and without pruning real `node_modules`/`.venv`
            # so nested unauthorized symlinks/junctions inside hydrated directories are always caught.
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                if not _is_link_exempt(clean_rel):
                    found.append(f"{rel} (symlink)")
                continue
            if is_link:
                dirnames.remove(name)  # never descend into a redirected directory
                if not _is_link_exempt(clean_rel):
                    found.append(_link_issue_label(rel, clean_rel))
                continue
            if approved_targets is not None and clean_rel in approved_targets:
                # An approved reparse link was replaced by a regular directory.
                found.append(f"{rel} (symlink replaced)")
            if _is_dot_git_segment(name):
                dirnames.remove(name)
                if listed_clean is None or not any(
                    item == clean_rel or item.startswith(f"{clean_rel}/")
                    for item in listed_clean
                ):
                    found.append(f"{rel} (unlisted .git)")
                continue
        for name in filenames:
            full = directory / name
            rel = full.relative_to(int_wt).as_posix()
            clean_rel = _clean_relative_path(rel).rstrip("/")
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                if not _is_link_exempt(clean_rel):
                    found.append(f"{rel} (symlink)")
                continue
            if is_link:
                if not _is_link_exempt(clean_rel):
                    found.append(_link_issue_label(rel, clean_rel))
            elif approved_targets is not None and clean_rel in approved_targets:
                found.append(f"{rel} (symlink replaced)")
    return sorted(found)


def _non_git_manifest_postimage_drift(
    run_dir: Path, int_wt: Path, *, require_manifest: bool = False
) -> list[str]:
    """Verify every file listed in `integration/manifest.json` matches its recorded `new_sha256`."""
    manifest_path = run_dir / "integration" / "manifest.json"
    try:
        if is_reparse_or_symlink(manifest_path):
            return ["<manifest-symlink>"]
    except OSError:
        return ["<manifest-unreadable>"]
    if not manifest_path.is_file():
        return ["<manifest-missing>"] if require_manifest else []
    try:
        data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ["<manifest-unreadable>"]
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        return ["<manifest-corrupt>"]
    drift: list[str] = []
    for rel, info in data["files"].items():
        if not isinstance(rel, str) or not isinstance(info, dict) or "new_sha256" not in info:
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        expected_sha = info.get("new_sha256")
        if expected_sha is not None and not isinstance(expected_sha, str):
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        try:
            actual_sha = _sha256(_file_path(int_wt, rel))
        except (OSError, ValueError):
            drift.append(f"{rel} (manifest postimage mismatch)")
            continue
        if actual_sha != expected_sha:
            drift.append(f"{rel} (manifest postimage mismatch)")
    return sorted(drift)


def _non_git_unlisted_drift(run_dir: Path, int_wt: Path) -> list[str]:
    """Files the manifest does not list that drifted between the baseline and integration snapshot.

    Non-Git proofs must never vouch for a tree whose unlisted (dependency/baseline) files silently
    differ from the pre-dispatch baseline the tasks were built on.
    """
    baseline = run_dir / "baseline_snapshot"
    manifest_path = run_dir / "integration" / "manifest.json"
    if not baseline.is_dir():
        # Without the pre-dispatch baseline we cannot tell whether unlisted files drifted; never
        # report "no drift" for an unverifiable tree.
        return ["<baseline-snapshot-missing>"]
    listed: set[str] = set()
    if manifest_path.is_file():
        try:
            data = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return ["<manifest-unreadable>"]
        if isinstance(data, dict) and isinstance(data.get("files"), dict):
            listed = {str(rel) for rel in data["files"]}
        else:
            return ["<manifest-corrupt>"]
    baseline_hashes = snapshot_directory_hashes(baseline)
    snapshot_hashes = snapshot_directory_hashes(int_wt)
    # Hydration output is not candidate evidence: the stamp and `copied_env_files` only exist after
    # the pre-dispatch baseline was captured, so a second batch must still treat them as managed.
    hydration_managed = _hydration_manifest_copied_files(run_dir)
    allowed_reparse = _hydration_manifest_allowed_reparse_targets(run_dir)
    drift: list[str] = []
    for rel, digest in baseline_hashes.items():
        if (
            rel not in listed
            and snapshot_hashes.get(rel) != digest
            and not _is_hydration_generated(rel, hydration_managed)
        ):
            drift.append(rel)
    for rel in snapshot_hashes:
        if (
            rel not in listed
            and rel not in baseline_hashes
            and not _is_hydration_generated(rel, hydration_managed)
        ):
            drift.append(rel)
    # `snapshot_directory_hashes` ignores symlinks/junctions and `.git` dirs; fail closed on any
    # unapproved link or unlisted `.git` directory.
    drift.extend(_non_git_snapshot_symlinks(int_wt, allowed_reparse, listed=listed))
    return sorted(drift)


def _non_git_apply_unlisted_drift(run_dir: Path, project_root: Path, listed: set[str]) -> list[str]:
    """Unlisted dependency/baseline files that changed in the live project since the baseline.

    Applying the manifest would otherwise bless a main workspace whose dependency/baseline files no
    longer match what the integration snapshot was verified against.
    """
    baseline = run_dir / "baseline_snapshot"
    if not baseline.is_dir():
        raise ValueError(
            "Missing pre-dispatch baseline snapshot; cannot verify unlisted dependency drift before apply."
        )
    snapshot_exclude = list(load_project_contract(project_root).snapshot_exclude)
    baseline_hashes = snapshot_directory_hashes(baseline)
    project_hashes = snapshot_directory_hashes(project_root)
    drift = [
        rel for rel, digest in baseline_hashes.items()
        if (
            rel not in listed
            and project_hashes.get(rel) != digest
            and not _baseline_excluded(rel, snapshot_exclude)
        )
    ]
    # A brand-new unlisted file (e.g. `settings_local.py` created after verification) is drift too:
    # it is not in the manifest and not in the baseline, so applying the snapshot would silently
    # bless a live workspace that differs from the verified tree.  Pre-existing untouched secret /
    # `snapshot_exclude` files were never in the baseline and are not drift.
    drift.extend(
        rel
        for rel in project_hashes
        if (
            rel not in listed
            and rel not in baseline_hashes
            and not _baseline_excluded(rel, snapshot_exclude)
        )
    )
    # `snapshot_directory_hashes` ignores links, so walk for newly added symlinks/junctions too.
    drift.extend(
        _new_unlisted_symlinks(
            project_root, baseline_hashes, listed, snapshot_exclude, run_dir=run_dir
        )
    )
    return sorted(set(drift))


def _unlink_reparse_dir(link_path: Path) -> None:
    try:
        link_path.unlink()
    except OSError:
        try:
            os.rmdir(link_path)
        except OSError:
            pass


@contextmanager
def _isolated_verify_worktree(
    *,
    int_wt_path: Path,
    project_root: Path,
    base_commit: str | None,
    expected_head: str | None,
    copied_env_files: set[str],
    allowed_reparse_targets: Mapping[str, str],
    contract: ProjectContract,
) -> Iterator[Path]:
    """Snapshot `int_wt_path` into an isolated verification directory before `parallel_hook` starts.

    Prevents a concurrent `parallel_hook` from mutating source files in `int_wt_path` while checks
    run and restoring them before join (TOCTOU poisoning of verification reads).
    """
    created_dir_links: list[Path] = []
    with TemporaryDirectory(prefix="oh-bros-verify-", ignore_cleanup_errors=True) as scratch:
        scratch_dir = Path(scratch).resolve()
        verify_wt = scratch_dir / "wt"
        git_worktree_added = False
        try:
            if base_commit and expected_head:
                _git(int_wt_path, "worktree", "add", "--detach", str(verify_wt), expected_head)
                git_worktree_added = True
                for rel in sorted(copied_env_files):
                    clean = _clean_relative_path(rel).rstrip("/")
                    if not clean or not _is_safe_repo_rel(clean):
                        continue
                    src = int_wt_path.joinpath(*clean.split("/"))
                    dst = verify_wt.joinpath(*clean.split("/"))
                    if src.is_file() and not is_reparse_or_symlink(src) and not os.path.lexists(dst):
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(src, dst)
                for env_name in _HYDRATION_DIRS:
                    src_env = int_wt_path / env_name
                    dst_env = verify_wt / env_name
                    if not os.path.lexists(src_env) or os.path.lexists(dst_env):
                        continue
                    if is_reparse_or_symlink(src_env):
                        if _is_approved_reparse_link(int_wt_path, env_name, allowed_reparse_targets):
                            try:
                                raw_target = os.readlink(src_env)
                                clean_t = _strip_extended_fs_prefix(raw_target)
                                t_path = Path(clean_t) if os.path.isabs(clean_t) else (src_env.parent / clean_t)
                                if _create_readonly_link(dst_env, t_path.resolve()):
                                    created_dir_links.append(dst_env)
                            except OSError:
                                pass
                    elif env_name == ".venv":
                        if (src_env / ".oh-bros-hydrate.stamp").is_file():
                            hy = hydrate_workspace(
                                project_root=project_root,
                                work_dir=verify_wt,
                                read_only=False,
                                attempt_dir=scratch_dir / "hydration",
                                contract=contract,
                            )
                            if not hy.ok:
                                raise RuntimeError(
                                    f"Isolated verification worktree hydration failed: {hy.error}"
                                )
                    elif src_env.is_dir():
                        shutil.copytree(src_env, dst_env, symlinks=True)
            else:
                verify_wt.mkdir(parents=True, exist_ok=True)
                hydrate_venv = (
                    (int_wt_path / ".venv" / ".oh-bros-hydrate.stamp").is_file()
                    and not is_reparse_or_symlink(int_wt_path / ".venv")
                )
                for dirpath, dirnames, filenames in os.walk(int_wt_path, followlinks=False):
                    directory = Path(dirpath)
                    for name in list(dirnames):
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        dst = verify_wt.joinpath(*rel.split("/"))
                        if hydrate_venv and rel == ".venv":
                            dirnames.remove(name)
                            continue
                        if is_reparse_or_symlink(src):
                            dirnames.remove(name)
                            try:
                                raw_target = os.readlink(src)
                                clean_t = _strip_extended_fs_prefix(raw_target)
                                t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
                                dst.parent.mkdir(parents=True, exist_ok=True)
                                if _create_readonly_link(dst, t_path.resolve()):
                                    created_dir_links.append(dst)
                            except OSError:
                                pass
                            continue
                        dst.mkdir(parents=True, exist_ok=True)
                    for name in filenames:
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        dst = verify_wt.joinpath(*rel.split("/"))
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        if is_reparse_or_symlink(src):
                            try:
                                os.symlink(os.readlink(src), dst)
                            except OSError:
                                try:
                                    if src.is_file():
                                        shutil.copy2(src, dst)
                                except OSError:
                                    pass
                        else:
                            shutil.copy2(src, dst)
                if hydrate_venv:
                    hy = hydrate_workspace(
                        project_root=project_root,
                        work_dir=verify_wt,
                        read_only=False,
                        attempt_dir=scratch_dir / "hydration",
                        contract=contract,
                    )
                    if not hy.ok:
                        raise RuntimeError(
                            f"Isolated verification snapshot hydration failed: {hy.error}"
                        )
            yield verify_wt
        finally:
            for link_path in reversed(created_dir_links):
                _unlink_reparse_dir(link_path)
            if git_worktree_added:
                try:
                    _git(int_wt_path, "worktree", "remove", "--force", str(verify_wt))
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass
                try:
                    _git(int_wt_path, "worktree", "prune")
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass


def _verify_integration(
    run: dict[str, Any],
    ledger: Ledger,
    outcome: IntegrationOutcome,
    run_dir: Path,
    *,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    batch_mode: bool = False,
) -> None:
    """Run ONE authoritative integration verification pass (optionally overlapped with a review hook).

    The passing ledger row / `proof.json` / failure-marker cleanup happen only after BOTH verification
    and the optional `parallel_hook` completed without raising.  A failing hook or verification never
    leaves a passing proof behind, and a failed `proof.json` write rolls the ledger row back.
    """
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    base = run.get("base_commit")
    assert outcome.integration_worktree is not None
    int_wt_path = Path(outcome.integration_worktree)
    contract = load_project_contract(project_root)
    tasks = ledger.list_tasks(run_id)
    integrated_writers = _integrated_write_tasks(tasks)
    spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
    state_id = _integration_state_id(run_dir, int_wt_path, git=bool(base))
    outcome.verification_runs_count = 0
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    proof_path = run_dir / "integration" / "proof.json"

    # Reject a redirected or non-isolated integration directory BEFORE touching ANY file inside
    # `run_dir / "integration"`: a symlink/junction target must never receive deferred/failure
    # markers or have an existing file unlinked as `proof.json`.
    isolation_error = (
        _integration_dir_reparse_error(run_dir)
        if base
        else _non_git_worktree_error(project_root, run_dir, int_wt_path)
    )
    if isolation_error is not None:
        outcome.verification_passed = False
        outcome.verification_detail = isolation_error
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail=isolation_error,
        )
        return

    changed_files_error: str | None = None
    try:
        changed_files = _integrated_changed_files(
            run_dir, int_wt_path, base_commit=base, strict=bool(base)
        )
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
        # Never degrade an unreadable Git diff to `scope_paths=None`: that would silently skip every
        # path-triggered project check while still signing a passing proof.
        changed_files = []
        changed_files_error = "Unable to determine integrated changed files for path gates"
        if str(exc):
            changed_files_error = f"{changed_files_error}: {exc}"

    # Fail-closed prologue: a crash during checks or inside `parallel_hook` must never leave the
    # previous green proof (file or ledger row) usable for this integration state.  A failure to
    # persist EITHER invalidation marker is fatal: continuing would let a stale green proof survive.
    invalidation_errors: list[str] = []
    try:
        _mark_verification_deferred(run_dir, run_id, state_id)
    except OSError as exc:
        invalidation_errors.append(f"deferred marker: {exc}")
    _remove_proof_file(proof_path)
    try:
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail="Integration verification in progress.",
        )
    except (sqlite3.Error, KeyError, OSError, ValueError) as exc:
        invalidation_errors.append(f"ledger proof invalidation: {exc}")
    if invalidation_errors:
        detail = (
            "Unable to invalidate the previous integration verification proof before checks: "
            + "; ".join(invalidation_errors)
        )
        try:
            write_text_atomic(verification_failure, f"{detail}\nintegration_state: {state_id}\n")
        except OSError:
            pass
        outcome.verification_passed = False
        outcome.verification_detail = detail
        raise RuntimeError(detail)

    # Preflight runs BEFORE the review hook: `parallel_hook` must never receive an unvalidated
    # integration worktree (e.g. the live project root or integration/other).  Hydration also runs
    # here so the verified non-Git `state_id` reflects the hydrated tree that checks actually see.
    preflight_error: str | None = changed_files_error
    hydration_extra_env: dict[str, str] | None = None
    git_managed_files: set[str] = _hydration_manifest_copied_files(run_dir) if base else set()
    git_allowed_reparse_targets: dict[str, str] = (
        _hydration_manifest_allowed_reparse_targets(run_dir) if base else {}
    )

    def _check_git_dirty(target_wt: Path = int_wt_path) -> list[str]:
        kwargs: dict[str, Any] = {}
        if git_managed_files:
            kwargs["managed_files"] = git_managed_files
        if git_allowed_reparse_targets:
            kwargs["allowed_reparse_targets"] = git_allowed_reparse_targets
        if kwargs:
            return _unexpected_git_status(target_wt, **kwargs)
        return _unexpected_git_status(target_wt)

    if preflight_error is None:
        if not base:
            drift = _non_git_unlisted_drift(run_dir, int_wt_path)
            postimage_drift = _non_git_manifest_postimage_drift(
                run_dir, int_wt_path, require_manifest=bool(integrated_writers)
            )
            if drift or postimage_drift:
                combined = [*drift, *postimage_drift]
                label = (
                    "Integration snapshot unlisted file drift vs baseline"
                    if drift and not postimage_drift
                    else "Integration snapshot manifest postimage drift"
                    if postimage_drift and not drift
                    else "Integration snapshot unlisted and manifest postimage drift"
                )
                preflight_error = (
                    f"{label}: "
                    + ", ".join(combined[:10])
                    + (" ..." if len(combined) > 10 else "")
                )
        else:
            dirty = _check_git_dirty()
            if dirty:
                preflight_error = (
                    "Integration worktree is dirty or contains unexpected untracked files before "
                    "verification: " + "; ".join(dirty[:10]) + (" ..." if len(dirty) > 10 else "")
                )

    if preflight_error is None:
        pre_hydrate = None if base else snapshot_directory_hashes(int_wt_path)
        hydration = hydrate_workspace(
            project_root=project_root,
            work_dir=int_wt_path,
            read_only=False,
            attempt_dir=run_dir / "integration" / "hydration",
            contract=contract,
        )
        if not hydration.ok:
            preflight_error = f"Integration hydration failed: {hydration.error}"
        elif base:
            git_managed_files = _hydration_manifest_copied_files(run_dir) | {
                clean
                for item in hydration.copied_env_files
                if (clean := _clean_relative_path(item))
            }
            git_allowed_reparse_targets = {
                **_hydration_manifest_allowed_reparse_targets(run_dir),
                **{
                    clean: _norm_link_target(target.strip())
                    for raw_rel, target in hydration.allowed_reparse_targets.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                },
            }
            # Hydration must never move HEAD: checks would then run against a different commit than
            # the `state_id` this proof is keyed to.
            try:
                hydrated_head = _git_revision(int_wt_path)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                preflight_error = f"Unable to verify integration worktree HEAD after hydration: {exc}"
            else:
                expected_head = state_id.removeprefix("git:")
                if state_id != f"git:{hydrated_head}":
                    preflight_error = (
                        "Hydration moved the integration worktree HEAD "
                        f"({expected_head[:12]} -> {hydrated_head[:12]}); refusing to vouch for a "
                        "tree that differs from the verified commit."
                    )
                elif (dirty := _check_git_dirty()):
                    preflight_error = (
                        "Hydration modified tracked files or created unexpected untracked files in the "
                        "integration worktree; refusing to vouch for a tree that differs from HEAD: "
                        + "; ".join(dirty[:10]) + (" ..." if len(dirty) > 10 else "")
                    )
        elif pre_hydrate is not None:
            post_hydrate = snapshot_directory_hashes(int_wt_path)
            hydration_managed = (
                _hydration_manifest_copied_files(run_dir) | set(hydration.copied_env_files)
            )
            mutated = sorted(
                rel
                for rel, digest in pre_hydrate.items()
                if post_hydrate.get(rel) != digest
                and not _is_hydration_generated(rel, hydration_managed)
            )
            created = sorted(
                rel
                for rel in post_hydrate
                if rel not in pre_hydrate
                and not _is_hydration_generated(rel, hydration_managed)
            )
            allowed_reparse: dict[str, str] = {
                **_hydration_manifest_allowed_reparse_targets(run_dir),
                **{
                    clean: _norm_link_target(target.strip())
                    for raw_rel, target in hydration.allowed_reparse_targets.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                },
            }
            created_symlinks = _non_git_snapshot_symlinks(int_wt_path, allowed_reparse)
            if mutated or created or created_symlinks:
                unexpected = [*mutated, *created, *created_symlinks]
                post_state = _integration_state_id(run_dir, int_wt_path, git=False)
                if post_state != "unknown":
                    state_id = post_state
                preflight_error = (
                    "Hydration modified existing snapshot files or created non-hydration files in "
                    "the integration worktree; refusing to vouch for a tree that differs from the "
                    "verified snapshot: " + "; ".join(unexpected[:10]) + (" ..." if len(unexpected) > 10 else "")
                )
            else:
                verified_state = _integration_state_id(run_dir, int_wt_path, git=False)
                if verified_state == "unknown":
                    preflight_error = "Unable to compute the verified integration state after hydration."
                else:
                    state_id = verified_state
                    dir_error = _integration_dir_reparse_error(run_dir)
                    if dir_error is not None:
                        preflight_error = dir_error
                    else:
                        try:
                            # Keep the deferred marker keyed to the exact post-hydration state too.
                            _mark_verification_deferred(run_dir, run_id, state_id)
                        except OSError as exc:
                            _remove_proof_file(proof_path)
                            preflight_error = f"Unable to persist the deferred verification marker: {exc}"
        if preflight_error is None:
            hydration_extra_env = hydration.extra_env or None

    # Effective checks/frozen paths actually verified, captured for the proof's effective spec digest.
    proof_effective_checks: list[AcceptanceCriterion] = []
    proof_frozen_paths: list[str] = []

    def _attempt_verification(
        extra_env: dict[str, str] | None, *, verify_wt: Path = int_wt_path
    ) -> list[dict[str, Any]]:
        nonlocal proof_effective_checks, proof_frozen_paths
        checks_dicts: list[dict[str, Any]] = []
        try:
            effective_checks, merged_frozen = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files)
        except ValueError as exc:
            outcome.verification_passed, outcome.verification_detail = False, f"Integration check conflict: {exc}"
            return checks_dicts
        proof_effective_checks = list(effective_checks)
        proof_frozen_paths = list(merged_frozen)
        if not effective_checks:
            if batch_mode:
                # Batch verification (with or without write tasks) with zero executable checks proves
                # nothing; never persist a passing row with `checks=[]`.
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "No executable verification checks configured for batch verification"
                )
            else:
                # Legacy per-accept path: a checkless LOW-risk write may still be accepted, but it
                # never claims a verification run actually happened.
                outcome.verification_detail = (
                    "No executable verification checks configured; legacy checkless verification."
                )
            return checks_dicts
        try:
            freeze_dir = _resolve_integration_freeze_dir(
                run_dir, project_root=project_root, int_wt=int_wt_path, base_commit=base, frozen_paths=merged_frozen
            )
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            outcome.verification_passed = False
            outcome.verification_detail = f"Frozen test overlay materialization failed: {exc}"
            return checks_dicts
        baseline_map: dict[str, dict[str, object]] = {}
        if contract.verification.baseline_required and (base or (run_dir / "baseline_snapshot").is_dir()):
            repo_hash = hashlib.sha256(str(project_root.resolve()).encode("utf-8")).hexdigest()[:12]
            commit_key = base or baseline_identity(run_dir / "baseline_snapshot", None)[0]
            eff_env = effective_allowlist_env(
                project_root,
                contract.verification.env_allowlist,
                extra_env=extra_env,
            )
            frozen_digest = compute_frozen_dir_digest(freeze_dir)
            for check in effective_checks:
                cached = ledger.get_baseline(
                    repo_hash=repo_hash,
                    base_commit=commit_key,
                    check_id=baseline_cache_key(
                        check, contract, project_root=project_root, effective_env=eff_env, frozen_digest=frozen_digest
                    ),
                )
                if cached is not None:
                    baseline_map[check.id] = cached
        outcome.verification_runs_count = 1
        ver = verify_with_frozen_overlay(
            work_dir=verify_wt, project_root=project_root, checks=effective_checks,
            contract=contract, freeze_dir=freeze_dir, baseline_map=baseline_map,
            extra_env=extra_env, max_parallel_checks=max_parallel_checks,
        )
        checks_dicts = [c.model_dump(mode="json") for c in ver.checks]
        outcome.verification_passed = ver.all_passed
        if not ver.all_passed:
            details = [
                f"newly_failed={ver.newly_failed_cases}",
                f"tampering={ver.test_tampering_detected}",
            ]
            if ver.unrestored_artifacts:
                details.append(f"unrestored_artifacts={ver.unrestored_artifacts}")
            outcome.verification_detail = "Integration verification failed (" + ", ".join(details) + ")"
        if outcome.verification_passed and base:
            dirty_after = _check_git_dirty(verify_wt)
            if dirty_after:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Integration checks left the worktree dirty or created unexpected untracked "
                    "files; refusing to sign a proof that differs from HEAD: "
                    + "; ".join(dirty_after[:10]) + (" ..." if len(dirty_after) > 10 else "")
                )
        return checks_dicts

    hook_thread: Thread | None = None
    hook_error: BaseException | None = None
    verification_error: BaseException | None = None
    checks_dicts: list[dict[str, Any]] = []
    # NEVER wait forever while verifying/holding the workspace lock.  Normal hooks finish well within
    # the bound; a stuck hook is recorded as a failure but never masks a verification exception.
    timeout = _hook_join_timeout()
    if preflight_error is not None:
        outcome.verification_passed = False
        outcome.verification_detail = preflight_error
    else:
        outcome.verification_passed = True
        verify_cm = (
            _isolated_verify_worktree(
                int_wt_path=int_wt_path,
                project_root=project_root,
                base_commit=base,
                expected_head=state_id.removeprefix("git:") if base else None,
                copied_env_files=git_managed_files if base else _hydration_manifest_copied_files(run_dir),
                allowed_reparse_targets=(
                    git_allowed_reparse_targets
                    if base
                    else _hydration_manifest_allowed_reparse_targets(run_dir)
                ),
                contract=contract,
            )
            if parallel_hook is not None
            else nullcontext(int_wt_path)
        )
        try:
            with verify_cm as verify_wt:
                if parallel_hook is not None:
                    def _run_hook() -> None:
                        nonlocal hook_error
                        try:
                            parallel_hook(int_wt_path, state_id, spec_digest)
                        except BaseException as exc:
                            hook_error = exc

                    hook_thread = Thread(target=_run_hook, name="oh-bros-integration-hook", daemon=True)
                    hook_thread.start()
                try:
                    checks_dicts = _attempt_verification(hydration_extra_env, verify_wt=verify_wt)
                finally:
                    if hook_thread is not None:
                        hook_thread.join(timeout=timeout)
                        if hook_thread.is_alive() and hook_error is None:
                            hook_error = TimeoutError(f"parallel_hook did not finish within {timeout:.1f}s")
        except BaseException as exc:  # verification must still persist a fail-closed marker, then re-raise
            verification_error = exc
            outcome.verification_passed = False
            outcome.verification_detail = f"Integration verification raised: {exc}"

    if verification_error is not None or hook_error is not None:
        detail = outcome.verification_detail or "Integration verification failed"
        if verification_error is not None:
            detail = f"Integration verification raised: {verification_error}"
        elif hook_error is not None:
            detail = f"Integration parallel hook failed: {hook_error}"
        outcome.verification_passed = False
        outcome.verification_detail = detail
        try:
            ledger.record_integration_verification(
                run_id, integration_state_id=state_id, spec_digest=spec_digest,
                passed=False, checks=checks_dicts, detail=detail,
            )
        except (sqlite3.Error, KeyError, OSError, ValueError):
            pass
        if _integration_dir_reparse_error(run_dir) is None:
            try:
                write_text_atomic(verification_failure, f"{detail}\nintegration_state: {state_id}\n")
            except OSError:
                pass
            _remove_proof_file(proof_path)
        if verification_error is not None:
            raise verification_error
        assert hook_error is not None
        raise hook_error

    # The parallel hook ran concurrently with checks: re-validate the EXACT tree after it joins and
    # BEFORE signing the proof, so a hook that dirtied the worktree or moved HEAD cannot be vouched for.
    if outcome.verification_passed:
        post_dir_error = _integration_dir_reparse_error(run_dir)
        if post_dir_error is not None:
            outcome.verification_passed = False
            outcome.verification_detail = post_dir_error
        elif base:
            try:
                final_head = _git_revision(int_wt_path)
                final_dirty = _check_git_dirty()
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to re-verify the integration worktree after the parallel hook: " + str(exc)
                )
            else:
                expected_head = state_id.removeprefix("git:")
                if final_head != expected_head:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook moved HEAD (or rewrote the worktree commit) after "
                        f"checks: {expected_head[:12]} -> {final_head[:12]}; refusing to sign the proof."
                    )
                elif final_dirty:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook modified the worktree or created unexpected untracked "
                        "files after checks; refusing to sign a proof that differs from HEAD: "
                        + "; ".join(final_dirty[:10]) + (" ..." if len(final_dirty) > 10 else "")
                    )
        else:
            # Non-Git runs have no HEAD to compare: recompute the isolation check, manifest
            # postimage integrity, unauthorized symlinks, and the snapshot state id (`manifest` +
            # full tree fingerprint).  A parallel hook that edits a normal source file inside
            # `integration/snapshot` after checks must never be signed green.
            try:
                final_isolation_error = _non_git_worktree_error(project_root, run_dir, int_wt_path)
                final_state_id = _integration_state_id(run_dir, int_wt_path, git=False)
                final_symlinks = _non_git_snapshot_symlinks(
                    int_wt_path,
                    _hydration_manifest_allowed_reparse_targets(run_dir),
                )
                final_postimage_drift = _non_git_manifest_postimage_drift(
                    run_dir, int_wt_path, require_manifest=bool(integrated_writers)
                )
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to re-verify the non-Git integration snapshot after the parallel hook: "
                    + str(exc)
                )
            else:
                if final_isolation_error:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook redirected or invalidated the non-Git integration "
                        "snapshot after checks; refusing to sign the proof: " + final_isolation_error
                    )
                elif final_symlinks:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks or parallel hook added symlinks/reparse points to the "
                        "non-Git integration snapshot; refusing to sign the proof: "
                        + ", ".join(final_symlinks[:10])
                        + (" ..." if len(final_symlinks) > 10 else "")
                    )
                elif final_postimage_drift:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks or parallel hook mutated manifest-listed files in the "
                        "non-Git integration snapshot; refusing to sign the proof: "
                        + ", ".join(final_postimage_drift[:10])
                        + (" ..." if len(final_postimage_drift) > 10 else "")
                    )
                elif final_state_id == "unknown" or final_state_id != state_id:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration parallel hook modified the non-Git integration snapshot after "
                        f"checks ({state_id} -> {final_state_id}); refusing to sign the proof."
                    )

    if outcome.verification_passed:
        # Write `proof.json` first, then the ledger row; roll the proof back if the ledger write fails
        # so neither artifact can exist without the other.  The effective spec digest binds the proof
        # to the merged checks/frozen paths (including project-contract additions not in any brief).
        effective_spec_digest = compute_effective_spec_digest(
            proof_effective_checks, proof_frozen_paths
        )
        _write_readonly_proof(proof_path, {
            "run_id": run_id, "integration_state_id": state_id, "spec_digest": spec_digest,
            "effective_spec_digest": effective_spec_digest,
            "frozen_paths": list(proof_frozen_paths),
            "passed": True, "checks": checks_dicts, "detail": outcome.verification_detail,
        })
        try:
            ledger.record_integration_verification(
                run_id, integration_state_id=state_id, spec_digest=spec_digest,
                passed=True, checks=checks_dicts, detail=outcome.verification_detail,
            )
        except BaseException:
            _remove_proof_file(proof_path)
            raise
        verification_failure.unlink(missing_ok=True)
        _clear_verification_deferred(run_dir)
    else:
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=checks_dicts, detail=outcome.verification_detail,
        )
        if _integration_dir_reparse_error(run_dir) is None:
            write_text_atomic(verification_failure, f"{outcome.verification_detail}\nintegration_state: {state_id}\n")
            _remove_proof_file(proof_path)



def _integrated_write_tasks(tasks: list[dict[str, Any]]) -> list[tuple[dict[str, Any], TaskBrief]]:
    out: list[tuple[dict[str, Any], TaskBrief]] = []
    for task in tasks:
        if not task.get("integrated"):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception:
            continue
        if brief.access == AccessMode.WRITE:
            out.append((task, brief))
    return out


def _integrated_changed_files(
    run_dir: Path, int_wt: Path, *, base_commit: str | None, strict: bool = False
) -> list[str]:
    if base_commit:
        try:
            raw = _git(int_wt, "diff", "--name-only", "--no-renames", "-z", base_commit, "HEAD", "--")
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            if strict:
                # Verification must never treat an unreadable diff as "no changed files" and skip
                # every path-triggered project check.
                raise RuntimeError(
                    "Unable to determine integrated changed files for path gates"
                ) from exc
            return []
        return sorted({os.fsdecode(name).replace("\\", "/") for name in raw.split(b"\0") if name})
    manifest = run_dir / "integration" / "manifest.json"
    if manifest.is_file():
        try:
            parsed = json.loads(manifest.read_text(encoding="utf-8"))
            files = parsed.get("files") if isinstance(parsed, dict) else None
            if not isinstance(files, dict):
                raise ValueError("integration manifest has no 'files' map")
            return sorted(str(k).replace("\\", "/") for k in files)
        except (OSError, ValueError) as exc:
            if strict:
                # Fail closed on a corrupt/unreadable manifest: treating it as "no changed files"
                # would skip every path-gated check while still reporting a passing proof.
                raise RuntimeError(
                    "Unable to determine integrated changed files from the integration manifest"
                ) from exc
            return []
    return []


def compute_effective_spec_digest(
    effective_checks: list[AcceptanceCriterion],
    frozen_paths: list[str],
) -> str:
    """Spec digest for the EFFECTIVE integration surface (merged checks + merged frozen paths).

    `compute_spec_digest` only sees the accepted task briefs.  The project contract can add frozen
    checks / frozen paths (and path gates can add checks) without changing any brief, so a proof
    must additionally bind the effective checks and frozen paths that were actually verified.
    """
    return compute_spec_digest(
        [
            TaskBrief(
                goal="effective_integration_spec",
                acceptance_criteria=list(effective_checks),
                frozen_paths=list(frozen_paths),
            )
        ]
    )


def _collect_integration_checks(
    integrated_writers: list[tuple[dict[str, Any], TaskBrief]], contract: ProjectContract, *, changed_files: list[str],
) -> tuple[list[AcceptanceCriterion], list[str]]:
    project_ids = {fc.id for fc in contract.verification.frozen_checks} | {g.id for g in contract.verification.path_gates}
    task_checks: list[AcceptanceCriterion] = []
    seen: dict[str, tuple[str, str]] = {}
    brief_frozen: list[str] = []
    for task, brief in integrated_writers:
        brief_frozen.extend(p for p in brief.frozen_paths if p and p not in brief_frozen)
        for ac in brief.acceptance_criteria:
            cmd = (ac.check or "").strip()
            eff_mode = resolve_check_mode(ac.id, ac.mode)
            if not cmd or eff_mode == "expect_red":
                continue
            int_ac = ac
            prev = seen.get(int_ac.id)
            if prev is not None:
                if prev == (cmd, eff_mode):
                    continue
                if int_ac.id not in project_ids:
                    int_ac = int_ac.model_copy(update={"id": f"{task['task_id']}:{int_ac.id}"})
            seen[int_ac.id] = (cmd, eff_mode)
            task_checks.append(int_ac)
    merged, contract_frozen = merge_effective_checks(
        task_checks, contract, scope_paths=changed_files if changed_files else None, include_project_checks=True,
    )
    effective = [
        ac.model_copy(update={"mode": "must_pass"}) if resolve_check_mode(ac.id, ac.mode) == "red_to_green" else ac
        for ac in merged if (ac.check or "").strip() and resolve_check_mode(ac.id, ac.mode) != "expect_red"
    ]
    return effective, list(dict.fromkeys([*contract_frozen, *brief_frozen]))


def _clean_freeze_pattern(pat: str) -> str:
    clean = pat.replace("\\", "/").strip()
    while clean.startswith("./") or clean.startswith("/"):
        clean = clean[2:] if clean.startswith("./") else clean[1:]
    if clean.endswith("/"):
        stripped = clean.rstrip("/")
        clean = (stripped + "/") if stripped else ""
    return clean


def _materialize_git_freeze_dir(
    run_dir: Path, int_wt: Path, *, base_commit: str, frozen_paths: list[str],
) -> Path | None:
    cleaned = [c for p in frozen_paths if (c := _clean_freeze_pattern(p))]
    if not cleaned:
        return None
    tree_raw = _git(int_wt, "ls-tree", "-r", "-z", base_commit)
    run_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=run_dir) as scratch:
        staging = Path(scratch) / "base"
        staging.mkdir()
        extracted = 0
        for entry in tree_raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3 or parts[0] not in ("100644", "100755"):
                continue
            rel = os.fsdecode(rel_b).replace("\\", "/")
            if not any(path_matches_pattern(rel, pat) for pat in cleaned):
                continue
            dst = staging.joinpath(*rel.split("/"))
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(_git(int_wt, "cat-file", "blob", parts[2]))
            extracted += 1
        if not extracted:
            return None
        return freeze_test_paths(source_root=staging, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=base_commit)


def _resolve_integration_freeze_dir(
    run_dir: Path, *, project_root: Path, int_wt: Path, base_commit: str | None, frozen_paths: list[str],
) -> Path | None:
    if not base_commit:
        int_manifest = run_dir / "integration" / "manifest.json"
        if int_manifest.is_file():
            try:
                manifest_data = json.loads(int_manifest.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise ValueError(f"Malformed integration manifest {int_manifest}: {exc}") from exc
            if not isinstance(manifest_data, dict) or not isinstance(manifest_data.get("files"), dict):
                raise ValueError(
                    f"Corrupt integration manifest {int_manifest}: expected JSON object with 'files' map"
                )
    legacy = run_dir / "frozen_tests"
    if not frozen_paths:
        return legacy if (legacy / "manifest.json").is_file() else None
    candidate = resolve_freeze_dir(run_dir, base_commit=base_commit, frozen_paths=frozen_paths)
    assert candidate is not None  # `frozen_paths` is non-empty here
    candidate_manifest = candidate / "manifest.json"
    if candidate_manifest.is_file():
        # A non-Git run reuses ONE `frozen_tests` directory, so a manifest frozen by an earlier task
        # may cover only a subset of the integrated task's `merged_frozen` paths.  Expand it first:
        # returning the stale manifest would leave newly merged frozen tests unprotected.
        try:
            manifest_data = json.loads(candidate_manifest.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # Corrupt manifest: let verification fail closed on it instead of silently rebuilding.
            return candidate
        known_patterns: set[str] | None = None
        if isinstance(manifest_data, dict) and isinstance(manifest_data.get("patterns", []), list):
            known_patterns = {str(pattern) for pattern in manifest_data.get("patterns", [])}
        if known_patterns is not None and all(p in known_patterns for p in frozen_paths):
            return candidate
        if known_patterns is not None:
            if base_commit:
                expanded = _materialize_git_freeze_dir(
                    run_dir, int_wt, base_commit=base_commit, frozen_paths=frozen_paths
                )
            else:
                source = (
                    (run_dir / "baseline_snapshot")
                    if (run_dir / "baseline_snapshot").is_dir()
                    else project_root
                )
                expanded = freeze_test_paths(
                    source_root=source, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=None
                )
            if expanded is not None and (expanded / "manifest.json").is_file():
                return expanded
        return candidate
    if base_commit:
        materialized = _materialize_git_freeze_dir(run_dir, int_wt, base_commit=base_commit, frozen_paths=frozen_paths)
    else:
        source = (run_dir / "baseline_snapshot") if (run_dir / "baseline_snapshot").is_dir() else project_root
        materialized = freeze_test_paths(source_root=source, run_dir=run_dir, frozen_paths=frozen_paths, base_commit=None)
    if materialized is not None and (materialized / "manifest.json").is_file():
        return materialized
    if (legacy / "manifest.json").is_file():
        return legacy
    raise RuntimeError(f"Unable to materialize frozen test manifest for frozen_paths={frozen_paths!r}")


def _write_readonly_proof(proof_path: Path, payload: dict[str, Any]) -> None:
    if proof_path.exists():
        try:
            os.chmod(proof_path, 0o644)
        except OSError:
            pass
    write_text_atomic(proof_path, json.dumps(payload, indent=2, ensure_ascii=False))
    try:
        os.chmod(proof_path, 0o444)
    except OSError:
        pass


def _read_verification_failure_marker(run_dir: Path) -> tuple[str, str | None] | None:
    marker = run_dir / "integration" / "verification-failure.txt"
    if not marker.is_file():
        return None
    try:
        raw = marker.read_text("utf-8", errors="replace").strip()
    except OSError as exc:
        return f"verification-failure marker unreadable: {exc}", None
    marker_state, detail_lines = None, []
    for line in raw.splitlines():
        if line.startswith("integration_state:"):
            marker_state = line.split(":", 1)[1].strip() or None
        else:
            detail_lines.append(line)
    return ("\n".join(detail_lines).strip() or raw), marker_state


def _integration_state_id(run_dir: Path, integration_worktree: Path, *, git: bool) -> str:
    """Identify the verified integration tree: Git HEAD of the integration worktree, else manifest +
    full snapshot content hash (so unlisted/baseline drift changes the proof identity)."""
    try:
        if git:
            return f"git:{_git_revision(integration_worktree)}"
        manifest = run_dir / "integration" / "manifest.json"
        manifest_digest = _sha256(manifest) or "missing"
        snapshot_digest = tree_fingerprint(integration_worktree)
        state = f"manifest-sha256:{manifest_digest}:tree-sha256:{snapshot_digest}"
        if (
            _integration_dir_reparse_error(run_dir) is None
            and not is_reparse_or_symlink(integration_worktree)
        ):
            links = _non_git_snapshot_symlinks(
                integration_worktree, _hydration_manifest_allowed_reparse_targets(run_dir)
            )
            if links:
                link_hash = hashlib.sha256()
                for entry in links:
                    target = ""
                    for suffix in (" (symlink)", " (symlink target mismatch)"):
                        if entry.endswith(suffix):
                            rel = entry.removesuffix(suffix)
                            try:
                                target = (
                                    _readlink_or_marker(integration_worktree.joinpath(*rel.split("/")))
                                    or ""
                                )
                            except OSError:
                                target = "<error>"
                            break
                    link_hash.update(entry.encode("utf-8", "surrogateescape"))
                    link_hash.update(b"\0")
                    link_hash.update(target.encode("utf-8", "surrogateescape"))
                    link_hash.update(b"\0")
                return f"{state}:links-sha256:{link_hash.hexdigest()}"
        return state
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return "unknown"


def _has_pending_native_review(tasks: list[dict[str, Any]]) -> str | None:
    completed = (TaskState.SUCCEEDED.value, TaskState.ACCEPTED.value)
    native_families: set[str] = set()
    latest_self_write, reviews_done = "", []
    for t in tasks:
        try:
            brief = TaskBrief.model_validate_json(t["brief_json"])
        except Exception:
            continue
        fam = str(t.get("family") or "").strip().casefold()
        try:
            done_at = str(json.loads(t.get("result_json") or "{}").get("completed_at") or t.get("updated_at") or "")
        except (TypeError, ValueError, AttributeError):
            done_at = str(t.get("updated_at") or "")
        if str(t.get("agent_id")) == "native:self" and brief.access == AccessMode.WRITE:
            if fam:
                native_families.add(fam)
            if str(t.get("state")) in completed:
                latest_self_write = max(latest_self_write, done_at)
        elif (str(t.get("state")) in completed and str(t.get("role")) == TaskRole.VERIFY_REVIEW.value
              and brief.review_target in ("workspace_diff", "integration")):
            reviews_done.append((fam, done_at))
    if not latest_self_write:
        return None
    excluded = native_families | {"", "unknown"}
    return None if any(done > latest_self_write for fam, done in reviews_done if fam not in excluded) else "workspace_diff"


def _scoped_write_tasks(
    tasks: list[dict[str, Any]], merged_log_ids: set[str],
) -> list[tuple[dict[str, Any], TaskBrief]]:
    out: list[tuple[dict[str, Any], TaskBrief]] = []
    for task in tasks:
        if not (task.get("integrated") or task.get("state") == TaskState.ACCEPTED.value
                or str(task.get("task_id") or "") in merged_log_ids):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception:
            continue
        if brief.access == AccessMode.WRITE:
            out.append((task, brief))
    return out


def _evaluate_release_gate(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    """Compute current verification proof, active failures, and independent review status for a run."""
    run_id, project_root = run["run_id"], Path(run["project_root"])
    contract = load_project_contract(project_root)
    tasks = ledger.list_tasks(run_id)
    merged_log_ids = {str(r["task_id"]) for r in ledger.list_integrations(run_id) if r.get("status") == "merged"}
    integrated_writers = _integrated_write_tasks(tasks)
    scoped_writers = _scoped_write_tasks(tasks, merged_log_ids)
    spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
    base, int_wt_str = run.get("base_commit"), run.get("integration_worktree")
    int_wt = Path(int_wt_str) if int_wt_str and Path(int_wt_str).is_dir() else None
    state_id = _integration_state_id(run_dir, int_wt, git=bool(base)) if int_wt is not None else None
    active_failures: list[str] = []
    changed_files_error: str | None = None
    try:
        changed_files = (
            _integrated_changed_files(run_dir, int_wt, base_commit=base, strict=True)
            if int_wt is not None else []
        )
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
        # A release-gate/apply preview must fail closed: silently degrading an unreadable diff or
        # corrupt manifest to "no changed files" would skip every path-gated check while still
        # reporting `proof_ok=True`.
        changed_files = []
        changed_files_error = f"changed_files_error:{exc}"
        active_failures.append(changed_files_error)
    try:
        effective_checks, effective_frozen = _collect_integration_checks(
            integrated_writers, contract, changed_files=changed_files
        )
    except ValueError as exc:
        effective_checks = []
        effective_frozen = []
        active_failures.append(f"check_conflict:{exc}")
    effective_spec_digest = compute_effective_spec_digest(effective_checks, effective_frozen)
    for task, _ in scoped_writers:
        try:
            obs = json.loads(task.get("result_json") or "{}").get("observed")
        except (TypeError, ValueError, AttributeError):
            continue
        if isinstance(obs, dict):
            for key in ("test_tampering_detected", "scope_violations", "reparse_violations"):
                if obs.get(key):
                    active_failures.append(f"{key}:{task['task_id']}")
    marker_info = _read_verification_failure_marker(run_dir)
    if marker_info is not None and (marker_info[1] is None or state_id is None or marker_info[1] == state_id):
        active_failures.append(f"verification_failure_marker:{marker_info[0][:200]}")
    deferred_pending = _verification_deferred(run_dir)
    proof_row = (ledger.get_integration_verification(run_id, integration_state_id=state_id, spec_digest=spec_digest)
                 if state_id is not None else None)
    if proof_row is not None and not bool(proof_row["passed"]):
        active_failures.append("integration_verification_failed")
    _risk_order = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
    _risk_rank = {r: idx for idx, r in enumerate(_risk_order)}
    effective_risks: list[RiskLevel] = []
    for t, b in scoped_writers:
        raw_eff = (
            ledger.get_effective_risk(str(t["task_id"]), default_risk=b.risk.value)
            if hasattr(ledger, "get_effective_risk")
            else b.risk.value
        )
        try:
            eff_r = RiskLevel(str(raw_eff).strip().lower())
        except ValueError:
            eff_r = b.risk
        effective_risks.append(eff_r if _risk_rank[eff_r] >= _risk_rank[b.risk] else b.risk)
    risk_effective_final = (
        max(effective_risks, key=lambda r: _risk_rank[r]) if effective_risks else RiskLevel.LOW
    )
    strict = bool(scoped_writers) and (
        contract.verification.require_checks == "all"
        or risk_effective_final in (RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
        or any(str(t.get("agent_id")) == "native:self" for t, _ in scoped_writers)
    )
    proof_passed: bool | None = None if proof_row is None else bool(proof_row["passed"])
    if effective_checks:
        required = [
            (ac.id, (ac.check or "").strip(), resolve_check_mode(ac.id, ac.mode) == "must_pass")
            for ac in effective_checks
        ]
        proof_checks: dict[tuple[str, str], dict[str, Any]] = {}
        if proof_row is not None:
            try:
                raw_checks = json.loads(proof_row.get("checks_json") or "[]")
            except (TypeError, ValueError):
                raw_checks = []
            if isinstance(raw_checks, list):
                proof_checks = {
                    (str(c.get("id") or ""), c["cmd"].strip()): c
                    for c in raw_checks
                    if isinstance(c, dict)
                    and isinstance(c.get("cmd"), str)
                    and c["cmd"].strip()
                }
        proof_ok = proof_passed is True
        for check_id, cmd, must_pass in required:
            stored = proof_checks.get((check_id, cmd))
            if stored is None or stored.get("passed") is not True:
                proof_ok = False
                break
            # A proof produced under `no_regression` may legitimately pass with a non-zero exit
            # code.  A newly tightened `must_pass` requirement must never accept that stale row.
            # JSON `false` / `true` must never be mistaken for the integer 0/1 (`False == 0`).
            stored_exit = stored.get("exit_code")
            if must_pass and not (
                isinstance(stored_exit, int)
                and not isinstance(stored_exit, bool)
                and stored_exit == 0
            ):
                proof_ok = False
                break
    elif scoped_writers:
        proof_ok = proof_passed is True
    else:
        proof_ok = proof_passed is not False
    if deferred_pending:
        proof_ok = False
    if changed_files_error is not None:
        proof_ok = False
    if proof_ok and scoped_writers:
        # The ledger row alone cannot prove WHICH effective spec was verified: a project contract
        # change (e.g. a new `frozen_paths` entry) does not alter any task brief, so the proof document
        # must bind the effective checks + frozen paths too.
        proof_file = run_dir / "integration" / "proof.json"
        proof_doc_matched = False
        if proof_file.is_file():
            try:
                proof_doc = json.loads(proof_file.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                proof_doc = None
                proof_ok = False
            else:
                if not isinstance(proof_doc, dict):
                    proof_ok = False
                elif (
                    proof_doc.get("run_id") == run_id
                    and proof_doc.get("integration_state_id") == state_id
                    and proof_doc.get("spec_digest") == spec_digest
                ):
                    proof_doc_matched = True
                    stored_effective = proof_doc.get("effective_spec_digest")
                    if proof_doc.get("passed") is not True:
                        proof_ok = False
                    elif stored_effective != effective_spec_digest and (
                        "effective_spec_digest" in proof_doc or effective_frozen
                    ):
                        proof_ok = False
        if proof_ok and not proof_doc_matched and effective_frozen:
            # Ledger-only row (or older proof.json superseded by a direct ledger entry) while the
            # effective spec requires frozen tests: without a matching `proof.json` binding
            # `effective_spec_digest` for `(run_id, state_id, spec_digest)`, a ledger-only row
            # cannot prove that every pattern in `effective_frozen` was frozen and verified at proof
            # time (e.g. non-Git `frozen_tests/manifest.json` is mutably extended by later tasks).
            proof_ok = False
    author_families = sorted({
        str(t.get("family") or "").strip().casefold()
        for t, _ in scoped_writers
        if str(t.get("family") or "").strip()
    })
    writer_families = set(author_families) | {"", "unknown"}
    latest_by_family: dict[str, tuple[str, str]] = {}

    def _review_order_key(row: dict[str, Any]) -> tuple[str, int, str]:
        try:
            attempt_num = int(row.get("attempt") or 0)
        except (TypeError, ValueError):
            attempt_num = 0
        return (str(row.get("created_at") or ""), attempt_num, str(row.get("task_id") or ""))

    if state_id is not None:
        ordered_tasks = sorted(tasks, key=_review_order_key, reverse=True)
        for t in ordered_tasks:
            if str(t.get("state")) not in (TaskState.SUCCEEDED.value, TaskState.ACCEPTED.value):
                continue
            if str(t.get("role")) != TaskRole.VERIFY_REVIEW.value or not t.get("result_json"):
                continue
            raw_brief = t.get("brief_json")
            if raw_brief:
                try:
                    brief_data = json.loads(raw_brief)
                except (TypeError, ValueError, RecursionError):
                    continue
                if not isinstance(brief_data, dict) or brief_data.get("review_paths"):
                    continue
            try:
                obs = json.loads(t["result_json"]).get("observed")
            except (TypeError, ValueError, AttributeError):
                continue
            if (
                not isinstance(obs, dict)
                or obs.get("review_target") != "integration"
                or obs.get("integration_state_id") != state_id
                or obs.get("spec_digest") != spec_digest
            ):
                continue
            task_fam = str(t.get("family") or "").strip().casefold()
            obs_fam = str(obs.get("family") or "").strip().casefold()
            if task_fam in writer_families or obs_fam in writer_families:
                continue
            eff_fam = task_fam
            if eff_fam in latest_by_family:
                continue
            verdict = str(obs.get("review_verdict") or "").strip().casefold() or "unknown"
            latest_by_family[eff_fam] = (str(t["task_id"]), verdict)
    delivered_families = list(latest_by_family.keys())
    review_verdicts = [verdict for _, verdict in latest_by_family.values()]
    passing_review_id: str | None = next(
        (
            tid
            for fam, (tid, verdict) in latest_by_family.items()
            if fam not in writer_families and verdict == "pass"
        ),
        None,
    )
    delivery_gate = check_delivery_gate(
        risk_effective_final=risk_effective_final,
        delivered_review_families=delivered_families,
        primary_author_families=author_families,
        review_verdicts=review_verdicts,
        full_verify_passed=proof_ok,
        safety_override_reason="",
    )
    review_pending = _has_pending_native_review(tasks)
    review_sufficient = (
        delivery_gate.delivered_review_families >= delivery_gate.required_review_families
        and bool(review_verdicts)
        and all(v == "pass" for v in review_verdicts)
    )
    return {
        "state_id": state_id,
        "spec_digest": spec_digest,
        "effective_checks": [ac.id for ac in effective_checks],
        "active_failures": active_failures,
        "strict": strict,
        "proof_passed": proof_passed,
        "proof_ok": proof_ok,
        "verification_deferred": deferred_pending,
        "risk_effective_final": risk_effective_final.value,
        "delivered_review_families": delivered_families,
        "author_families": author_families,
        "review_verdicts": review_verdicts,
        "required_review_families": delivery_gate.required_review_families,
        "delivery_gate": delivery_gate.model_dump(mode="json"),
        "review_ok": passing_review_id is not None and review_sufficient and review_pending is None,
        "review_task_id": passing_review_id,
        "review_pending": review_pending,
    }


def _check_git_overlap(project: Path, before: str, after: str) -> None:
    names = _git(project, "diff", "--name-only", "--no-renames", "-z", before, after, "--")
    status = _git(project, "status", "--porcelain=v1", "--no-renames", "--untracked-files=all", "-z")
    changed = {os.path.normcase(os.fsdecode(name)) for name in names.split(b"\0") if name}
    dirty = [os.fsdecode(entry[3:]) for entry in status.split(b"\0") if entry]
    overlap = sorted(name for name in dirty if os.path.normcase(name) in changed)
    if overlap:
        raise _FileConflict(overlap)


def _checkout_pre_apply(project: Path, branch_ref: str, base: str) -> None:
    # Checkout's two-tree merge preserves unrelated staged AND unstaged changes.
    if branch_ref == "HEAD":
        _git(project, "checkout", "--no-overwrite-ignore", "--detach", base)
    else:
        _git(project, "checkout", "--no-overwrite-ignore", "-B", branch_ref.removeprefix("refs/heads/"), base)


def _apply_git(run: dict[str, Any], run_dir: Path, mode: str, ledger: Ledger) -> dict[str, Any]:
    branch = run.get("integration_branch")
    if not branch or not run.get("integration_worktree"):
        raise ValueError("No integrated Git branch exists for this run yet.")
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is not None:
        raise ValueError(dir_error)
    patch = run_dir / "integration" / "final.patch"
    try:
        patch_redirected = is_reparse_or_symlink(patch)
    except OSError as exc:
        raise ValueError(
            f"Unable to inspect the integration patch path {patch} for symlink/reparse points: {exc}"
        ) from exc
    if patch_redirected:
        raise ValueError(
            f"The integration patch path {patch} is a symlink or reparse point; refusing to write "
            "into a redirected path."
        )
    receipt = patch.parent / "applied-git.json"
    if mode == "apply":
        try:
            receipt_redirected = is_reparse_or_symlink(receipt)
        except OSError as exc:
            raise ValueError(
                f"Unable to inspect the Git apply receipt path {receipt} for symlink/reparse points: {exc}"
            ) from exc
        if receipt_redirected:
            raise ValueError(
                f"The Git apply receipt path {receipt} is a symlink or reparse point; refusing to touch "
                "a redirected path."
            )
    project = Path(run["project_root"])
    worktree = Path(run["integration_worktree"])
    base = run["base_commit"]
    _checked_worktree(worktree, project)
    if _branch_ref(worktree) != f"refs/heads/{branch}":
        raise ValueError(f"Integration worktree is not on {branch}.")
    tip = _git_revision(worktree)
    _git(worktree, "merge-base", "--is-ancestor", base, tip)
    _write_git_diff(worktree, patch, base, tip)
    if mode != "apply":
        if run["applied_state"] in ("unapplied", "branch_ready", "patch_exported"):
            ledger.set_run_applied(run["run_id"], applied_state="branch_ready" if mode == "branch" else "patch_exported")
        result = {"ok": True, "mode": mode, "patch": str(patch)}
        if mode == "branch":
            result["branch"] = branch
        return result

    current = _git_revision(project)
    branch_ref = _branch_ref(project)
    reply = {"ok": True, "mode": "apply", "applied_branch": branch, "rollback_ref": base}
    if run["applied_state"] in ("applied", "applying"):
        previous = json.loads(receipt.read_text("utf-8"))
        same_target = (previous.get("branch_ref") == branch_ref
                       and previous.get("tip", previous.get("applied_commit")) == tip)
        pre_apply = previous.get("pre_apply_head") or base
        if same_target and current == previous.get("applied_commit"):
            _check_git_overlap(project, pre_apply, current)
            if run["applied_state"] == "applying":
                ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=pre_apply)
            return {**reply, "rollback_ref": pre_apply, "already_applied": True}
        if run["applied_state"] == "applied" or not same_target:
            raise ValueError("Run already applied or its target changed. Roll it back before applying another tip.")
    if run["applied_state"] == "rolling_back":
        raise ValueError("A Git rollback was interrupted. Retry rollback before applying this run.")

    target = tip
    if current != base:
        # HEAD moved since dispatch: prove a clean 3-way result and no dirty/untracked collisions BEFORE any write.
        _check_git_overlap(project, base, tip)
        tree, conflicts = _merge_tree(project, base, current, tip)
        if conflicts:
            raise _FileConflict(conflicts)
        target = _git(project, "-c", "user.name=Oh-Bros Hub", "-c", "user.email=oh-bros@local",
                      "commit-tree", tree, "-p", current, "-p", tip,
                      "-m", f"oh-bros: apply run {run['run_id']} ({branch})").decode("ascii").strip()
    _check_git_overlap(project, current, target)
    write_text_atomic(receipt, json.dumps({"branch_ref": branch_ref, "applied_commit": target,
                                           "pre_apply_head": current, "tip": tip}))
    ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=current)
    try:
        _git(project, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", target)
    except (RuntimeError, subprocess.TimeoutExpired):
        if _git_revision(project) == current:
            ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"],
                                   rollback_ref=run.get("rollback_ref"))
        raise
    ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=current)
    return {**reply, "rollback_ref": current, **({"merged_onto": current} if current != base else {})}


def _merge_tree(project: Path, base: str, ours: str, theirs: str) -> tuple[str, list[str]]:
    """Zero-write 3-way merge preview (`git merge-tree --write-tree`). Returns `(tree, conflicted_paths)`."""
    environment = os.environ.copy()
    for variable in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        environment.pop(variable, None)
    result = subprocess.run(
        ["git", "-c", "core.longpaths=true", "merge-tree", "--write-tree", "-z", "--name-only",
         f"--merge-base={base}", ours, theirs],
        cwd=project, capture_output=True, timeout=120, env=environment,
        creationflags=_CREATE_NO_WINDOW,
    )
    fields = result.stdout.split(b"\0")
    tree = fields[0].decode("ascii", errors="replace").strip() if fields else ""
    if result.returncode == 0 and tree:
        return tree, []
    if result.returncode == 1 and tree:
        names: list[str] = []
        for raw in fields[1:]:
            if not raw:
                break  # an empty field separates conflicted paths from informational messages
            name = os.fsdecode(raw)
            if name not in names:
                names.append(name)
        return tree, names or ["(3-way merge conflict)"]
    detail = (result.stderr or result.stdout).decode("utf-8", errors="replace").strip()
    raise ValueError(f"Main repo HEAD moved ({ours[:8]} != base {base[:8]}) and no 3-way preview is "
                     f"available ({detail[:160]}). Merge the integration branch manually.")


def _apply_snapshot(run: dict[str, Any], run_dir: Path, mode: str, ledger: Ledger) -> dict[str, Any]:
    directory = run_dir / "integration"
    manifest = directory / "manifest.json"
    snapshot = directory / "snapshot"
    project = Path(run["project_root"])
    if not manifest.is_file() or not snapshot.is_dir():
        raise ValueError("No integrated non-Git snapshot exists for this run.")
    if mode == "branch":
        raise ValueError("Branch mode requires a Git repository. Use patch to export the snapshot or apply to write it.")
    if mode == "patch":
        return {"ok": True, "mode": mode, "manifest": str(manifest), "snapshot": str(snapshot)}

    if run["applied_state"] in ("applying", "rolling_back"):
        _rollback_snapshot(run, run_dir, ledger)
        recovered_run = ledger.get_run(run["run_id"])
        if recovered_run is None:
            return {"ok": False, "error": "run_not_found_after_recovery", "run_id": run["run_id"]}
        run = recovered_run
    files = json.loads(manifest.read_text("utf-8"))["files"]
    changes = {rel: (info["baseline_sha256"], info["new_sha256"]) for rel, info in files.items()}
    # Non-Git apply must also refuse a main workspace whose unlisted dependency/baseline files
    # drifted after the snapshot was verified, even though only manifest-listed files are written.
    unlisted_drift = _non_git_apply_unlisted_drift(run_dir, project, set(files))
    if unlisted_drift:
        raise ValueError(
            "Main workspace unlisted dependency drift since baseline: "
            + ", ".join(unlisted_drift[:10])
            + (" ..." if len(unlisted_drift) > 10 else "")
        )
    receipt = run_dir / "rollback_manifest.json"
    if run["applied_state"] == "applied":
        previous = json.loads(receipt.read_text("utf-8"))["ops"]
        if ({item["rel"]: item.get("new_sha256") for item in previous} ==
                {rel: after for rel, (_, after) in changes.items()}
                and all(_sha256(_file_path(project, rel)) == after for rel, (_, after) in changes.items())):
            return {"ok": True, "mode": "apply", "already_applied": True, "rollback_ref": str(receipt)}
        raise ValueError("Run already applied. Roll it back before applying another snapshot.")

    def record_prepared(created_dirs: set[str]) -> None:
        ops = [{"rel": rel, "op": files[rel]["op"], "had_orig": before is not None,
                "baseline_sha256": before, "new_sha256": after} for rel, (before, after) in changes.items()]
        write_text_atomic(receipt, json.dumps({"ops": ops, "created_dirs": sorted(created_dirs)}, ensure_ascii=False))
        ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=str(receipt))

    with _file_transaction(project, snapshot, changes, run_dir / "rollback_backup", on_prepared=record_prepared,
                           on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"])):
        ledger.set_run_applied(run["run_id"], applied_state="applied", rollback_ref=str(receipt))
    return {"ok": True, "mode": "apply", "applied_files": len(changes), "rollback_ref": str(receipt)}


def apply_run_to_main(
    run_id: str, *, mode: str = "branch", ledger: Ledger, paths: OhBrosPaths | None = None, override_reason: str = "",
) -> dict[str, Any]:
    """Deliver a branch or patch, or explicitly write integrated changes into the main workspace."""
    paths = paths or resolve_paths()
    if mode not in ("branch", "patch", "apply"):
        return {"ok": False, "error": f"Unknown apply mode: {mode}"}
    override = str(override_reason or "").strip()
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return busy
        with _locked_run(run_id, ledger, paths) as run:
            run_dir = paths.runs_dir / run_id
            gate: dict[str, Any] | None = None
            gate_error: str | None = None
            waived: list[str] = []
            if mode == "apply":
                try:
                    gate = _evaluate_release_gate(run, run_dir, ledger)
                except Exception as exc:
                    return {"ok": False, "error": "integration_verification_failed", "detail": str(exc)[:600]}
                if gate["active_failures"]:
                    return {"ok": False, "error": "integration_verification_failed",
                            "active_failures": gate["active_failures"], "detail": "; ".join(gate["active_failures"])[:600],
                            "message": "Active integration failure or tampering/scope/reparse violation cannot be overridden."}
                if gate["strict"]:
                    risk_final = RiskLevel(gate["risk_effective_final"])
                    gate_with_override = check_delivery_gate(
                        risk_effective_final=risk_final,
                        delivered_review_families=gate["delivered_review_families"],
                        primary_author_families=gate["author_families"],
                        review_verdicts=gate["review_verdicts"],
                        full_verify_passed=bool(gate["proof_ok"]),
                        safety_override_reason=override,
                    )
                    if not gate["proof_ok"]:
                        waived.append("missing_integration_verification")
                    if gate["review_task_id"] is None:
                        waived.append("missing_independent_review")
                    elif gate_with_override.delivered_review_families < gate_with_override.required_review_families:
                        waived.append("insufficient_independent_reviews")
                    if any(v != "pass" for v in gate["review_verdicts"]):
                        waived.append("non_passing_review_verdict")
                    if gate["review_pending"] is not None:
                        waived.append("review_pending")

                    if risk_final == RiskLevel.CRITICAL:
                        if not gate_with_override.allowed or gate["review_pending"] is not None:
                            return {
                                "ok": False,
                                "error": "release_gate_blocked",
                                "reasons": waived or ["critical_delivery_gate_unmet"],
                                "risk_effective_final": risk_final.value,
                                "required_review_families": gate_with_override.required_review_families,
                                "delivered_review_families": gate_with_override.delivered_review_families,
                                "missing_requirements": list(gate_with_override.missing_requirements),
                                "integration_state_id": gate["state_id"],
                                "spec_digest": gate["spec_digest"],
                                "message": (
                                    "RiskLevel.CRITICAL delivery gate cannot be overridden; "
                                    "full verification and 2 distinct independent passing review families are required."
                                ),
                            }
                    elif risk_final == RiskLevel.HIGH:
                        if not gate_with_override.allowed or gate["review_pending"] is not None:
                            return {
                                "ok": False,
                                "error": "release_gate_blocked",
                                "reasons": waived or ["high_delivery_gate_unmet"],
                                "risk_effective_final": risk_final.value,
                                "required_review_families": gate_with_override.required_review_families,
                                "delivered_review_families": gate_with_override.delivered_review_families,
                                "missing_requirements": list(gate_with_override.missing_requirements),
                                "integration_state_id": gate["state_id"],
                                "spec_digest": gate["spec_digest"],
                                "message": (
                                    "RiskLevel.HIGH release gate requires current integration proof and "
                                    "2 distinct independent passing review families "
                                    "(override may waive only the 2nd family)."
                                ),
                            }
                    else:
                        if not gate_with_override.allowed or gate["review_pending"] is not None:
                            return {
                                "ok": False,
                                "error": "release_gate_blocked",
                                "reasons": waived or ["delivery_gate_unmet"],
                                "risk_effective_final": risk_final.value,
                                "required_review_families": gate_with_override.required_review_families,
                                "delivered_review_families": gate_with_override.delivered_review_families,
                                "missing_requirements": list(gate_with_override.missing_requirements),
                                "integration_state_id": gate["state_id"],
                                "spec_digest": gate["spec_digest"],
                                "message": (
                                    "Release gate requires current integration proof and at least 1 "
                                    "independent passing review; missing verification proof cannot be overridden."
                                ),
                            }
                elif not gate["proof_ok"]:
                    return {
                        "ok": False,
                        "error": "release_gate_blocked",
                        "reasons": ["missing_integration_verification"],
                        "risk_effective_final": gate["risk_effective_final"],
                        "required_review_families": gate["required_review_families"],
                        "delivered_review_families": gate["delivered_review_families"],
                        "missing_requirements": ["full verification did not pass"],
                        "integration_state_id": gate["state_id"],
                        "spec_digest": gate["spec_digest"],
                        "message": "Release gate requires current integration verification proof; missing verification proof cannot be overridden.",
                    }
                if override:
                    try:
                        ledger.record_apply_override(run_id, reason=override, detail="; ".join(waived))
                    except (sqlite3.Error, KeyError, OSError, ValueError) as exc:
                        return {"ok": False, "error": f"Failed to audit apply override: {exc}"}
            else:
                try:
                    gate = _evaluate_release_gate(run, run_dir, ledger)
                except Exception as exc:
                    gate_error = str(exc)[:300]
            try:
                apply_fn = _apply_git if run.get("base_commit") else _apply_snapshot
                result = apply_fn(run, run_dir, mode, ledger)
            except _FileConflict as exc:
                return _conflict_reply(run_dir, "apply", exc)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return {"ok": False, "error": str(exc)}
            if mode in ("branch", "patch") and result.get("ok"):
                if gate is not None:
                    result["verification"] = {"passed": gate["proof_passed"], "proof_ok": gate["proof_ok"],
                                              "integration_state_id": gate["state_id"], "spec_digest": gate["spec_digest"],
                                              "active_failures": gate["active_failures"]}
                    result["review"] = {"passed": gate["review_ok"], "review_task_id": gate["review_task_id"],
                                        "review_pending": gate["review_pending"], "required": gate["strict"]}
                else:
                    result["verification"] = {"error": gate_error}
                    result["review"] = {"error": gate_error}
            return result


@contextmanager
def _apply_lock(run_id: str, ledger: Ledger) -> Iterator[dict[str, Any] | None]:
    """Non-blocking cross-process `apply_locks` guard keyed by the normalized project root."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    project = str(_lock_root(run))
    if not hasattr(ledger, "acquire_apply_lock"):
        yield None
        return
    if not ledger.acquire_apply_lock(project, run_id, os.getpid()):
        holder = ledger.get_apply_lock(project) if hasattr(ledger, "get_apply_lock") else None
        yield {"ok": False, "error": "apply_lock_busy",
               "message": "Another process is applying/rolling back a run on this project; retry shortly.",
               "holder_run_id": (holder or {}).get("run_id")}
        return
    try:
        yield None
    finally:
        ledger.release_apply_lock(project, run_id)


def _conflict_reply(run_dir: Path, operation: str, exc: "_FileConflict") -> dict[str, Any]:
    """Persist the full conflict list so 4 KiB MCP truncation never loses it."""
    conflicts_dir = run_dir / "integration" / "conflicts"
    if _integration_dir_reparse_error(run_dir) is not None or is_reparse_or_symlink(conflicts_dir):
        return {"ok": False, "error": str(exc), "conflicts": exc.conflicts, "conflict_pack_ref": None}
    pack = conflicts_dir / f"{operation}.json"
    try:
        write_text_atomic(pack, json.dumps({"operation": operation, "error": str(exc), "conflicts": exc.conflicts},
                                           ensure_ascii=False, indent=2))
        ref: str | None = str(pack)
    except OSError:
        ref = None
    return {"ok": False, "error": str(exc), "conflicts": exc.conflicts, "conflict_pack_ref": ref}


def _rollback_git(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    project = Path(run["project_root"])
    base = run["rollback_ref"]
    current = _git_revision(project)
    branch_ref = _branch_ref(project)
    receipt = run_dir / "integration" / "applied-git.json"
    if receipt.exists():
        applied = json.loads(receipt.read_text("utf-8"))
        interrupted_at_base = run["applied_state"] in ("applying", "rolling_back") and current == base
        if branch_ref != applied["branch_ref"] or (current != applied["applied_commit"] and not interrupted_at_base):
            raise ValueError("Main branch or HEAD changed since apply.")
    else:
        # Older runs recorded only the base. Recover the applied branch/tip from its fast-forward reflog.
        message = _git(project, "reflog", "show", "-1", "--format=%gs", branch_ref).decode("utf-8", "replace").strip()
        if (message != f"merge {run['integration_branch']}: Fast-forward"
                or _git_revision(project, branch_ref + "@{1}") != base):
            raise ValueError("Cannot verify the original Git apply from this branch's reflog.")
    _check_git_overlap(project, base, current)
    if current != base:
        ledger.set_run_applied(run["run_id"], applied_state="rolling_back")
        _checkout_pre_apply(project, branch_ref, base)
    ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_commit": base}


def _rollback_snapshot(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    project = Path(run["project_root"])
    receipt = json.loads(Path(run["rollback_ref"]).read_text("utf-8"))
    changes = {}
    legacy_files = None
    for item in receipt["ops"]:
        rel = item["rel"]
        info = item
        if "new_sha256" not in item:  # M2 manifests written before hashes were added to rollback receipts
            if legacy_files is None:
                legacy_files = json.loads((run_dir / "integration" / "manifest.json").read_text("utf-8"))["files"]
            info = legacy_files[rel]
        before, after = info["new_sha256"], info["baseline_sha256"]
        # A terminated process may already have restored a subset or never published those files.
        if run["applied_state"] in ("applying", "rolling_back") and _sha256(_file_path(project, rel)) == after:
            continue
        changes[rel] = (before, after)
    with TemporaryDirectory(dir=run_dir) as scratch:
        with _file_transaction(
            project, run_dir / "rollback_backup", changes, Path(scratch),
            on_prepared=lambda _: ledger.set_run_applied(run["run_id"], applied_state="rolling_back"),
            on_restored=lambda: ledger.set_run_applied(run["run_id"], applied_state=run["applied_state"]),
        ):
            _remove_empty_dirs(project, set(receipt.get("created_dirs", [])))
            ledger.set_run_applied(run["run_id"], applied_state="rolled_back")
    return {"ok": True, "restored_files": len(changes)}


def rollback_run(
    run_id: str, *, ledger: Ledger, paths: OhBrosPaths | None = None
) -> dict[str, Any]:
    """Restore the recorded apply only while the affected files still match its postimage."""
    paths = paths or resolve_paths()
    with _apply_lock(run_id, ledger) as busy:
        if busy is not None:
            return busy
        with _locked_run(run_id, ledger, paths) as run:
            if not run.get("rollback_ref") or run["applied_state"] in ("unapplied", "rolled_back"):
                return {"ok": False, "error": "No active apply to roll back for this run."}
            try:
                rollback = _rollback_git if run.get("base_commit") else _rollback_snapshot
                return rollback(run, paths.runs_dir / run_id, ledger)
            except _FileConflict as exc:
                return _conflict_reply(paths.runs_dir / run_id, "rollback", exc)
            except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                return {"ok": False, "error": str(exc)}
