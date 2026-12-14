"""Topological integration worktree merger, conflict task generator, and safe apply/rollback."""

from __future__ import annotations

import ast
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import sqlite3
import stat
import subprocess
import sys
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import TIMEOUT_MAX, Thread
from typing import Any, Literal

from oh_bros.contracts import (
    AccessMode,
    AcceptanceCriterion,
    CheckMode,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import OhBrosPaths, resolve_paths, resolve_worktree_root
from oh_bros.quality.baseline import (
    baseline_cache_key,
    baseline_identity,
    compute_frozen_dir_digest,
    effective_allowlist_env,
    tree_fingerprint,
)
from oh_bros.quality.blind_review import compute_contract_sha256, compute_spec_digest
from oh_bros.quality.verifier import (
    AffectedTestsPlan,
    VerificationSummary,
    freeze_test_paths,
    merge_effective_checks,
    resolve_check_mode,
    resolve_freeze_dir,
    select_affected_tests,
    verify_with_frozen_overlay,
)
from oh_bros.routing.ratchet import check_delivery_gate
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger, extract_task_author_families
from oh_bros.workspace.hydrate import hydrate_workspace
from oh_bros.workspace.isolation import (
    _matches_scope,
    _norm_link_target,
    _strip_extended_fs_prefix,
    detect_git_repo,
    is_reparse_or_symlink,
    is_secret_filename,
    snapshot_directory_hashes,
)
from oh_bros.workspace.project_contract import (
    ProjectContract,
    compute_review_policy_digest,
    load_project_contract,
)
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
    verification_level: str = "full"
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


class _RunLockHandle:
    """Releasable cross-process workspace lock that can be dropped while checks run.

    The underlying SQLite connection is the OS lock: `release()` commits and closes it (unblocking a
    concurrent integrator), and `reacquire()` opens the exact same lock DB again with
    `BEGIN IMMEDIATE`.  Holding the path (not just the connection) is what makes reacquisition safe.
    """

    def __init__(self, lock_path: Path) -> None:
        self._path = lock_path
        self._conn: sqlite3.Connection | None = None

    def acquire(self) -> None:
        if self._conn is not None:
            return
        conn = sqlite3.connect(self._path, timeout=300)
        try:
            conn.execute("BEGIN IMMEDIATE")
        except BaseException:
            conn.close()
            raise
        self._conn = conn

    def release(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.commit()
            conn.close()

    def reacquire(self) -> None:
        self.acquire()


@contextmanager
def _locked_run_handle(
    run_id: str, ledger: Ledger, paths: OhBrosPaths
) -> Iterator[tuple[dict[str, Any], _RunLockHandle]]:
    """Like `_locked_run`, but also yields the release/reacquire handle for lock-free verification."""
    run = ledger.get_run(run_id)
    if run is None:
        raise KeyError(f"Run '{run_id}' not found.")
    if Path(run_id).name != run_id or run_id in ("", ".", ".."):
        raise ValueError(f"Invalid run directory name: {run_id!r}")
    project = os.path.normcase(str(_lock_root(run).resolve()))
    lock_name = hashlib.sha256(os.fsencode(project)).hexdigest()
    lock_dir = paths.data_dir / "workspace_locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    handle = _RunLockHandle(lock_dir / f"{lock_name}.sqlite")
    handle.acquire()
    try:
        yield ledger.get_run(run_id) or run, handle
    finally:
        handle.release()


@contextmanager
def _locked_run(run_id: str, ledger: Ledger, paths: OhBrosPaths) -> Iterator[dict[str, Any]]:
    """Serialize workspace mutations across CLI/MCP processes without locking ledger readers."""
    with _locked_run_handle(run_id, ledger, paths) as (run, _handle):
        yield run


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
    return text


def _extract_patch_paths(worktree: Path, patch: Path) -> list[str]:
    """Extract every repository-relative path touched by a Git patch (including rename sources)."""
    paths: set[str] = set()
    numstat = _git(worktree, "apply", "--numstat", "-z", str(patch))
    for entry in numstat.split(b"\0"):
        if not entry:
            continue
        parts = entry.split(b"\t", 2)
        if len(parts) == 3 and parts[2]:
            rel = os.fsdecode(parts[2])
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

    Preserves exact spaces, literal quotes, and literal backslashes in raw `-z` paths (Git always
    emits `/` as its path separator on every OS). Returns `None` if any record is malformed or
    unexpectedly contains a two-path rename/copy entry.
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
        rel = os.fsdecode(entry[3:])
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
    if sys.platform == "win32":
        if ":" in rel:
            return False
        parts = rel.replace("\\", "/").split("/")
    else:
        parts = rel.split("/")
    return all(part not in ("", ".", "..") for part in parts)


def _paths_collide(a: str, b: str) -> bool:
    """True when repo-relative paths `a` and `b` are equal or ancestor/descendant."""
    if sys.platform == "win32":
        a_cmp = a.replace("\\", "/").rstrip("/").casefold()
        b_cmp = b.replace("\\", "/").rstrip("/").casefold()
    else:
        a_cmp = a.rstrip("/")
        b_cmp = b.rstrip("/")
    if not a_cmp or not b_cmp:
        return False
    return (
        a_cmp == b_cmp
        or a_cmp.startswith(f"{b_cmp}/")
        or b_cmp.startswith(f"{a_cmp}/")
    )


def _chunked(items: list[str], size: int = 50) -> Iterator[list[str]]:
    for idx in range(0, len(items), size):
        yield items[idx : idx + size]


_VALID_GIT_MODES = frozenset({"100644", "100755", "120000", "160000"})
_GIT_MODE_OBJ_TYPE: dict[str, str] = {
    "100644": "blob",
    "100755": "blob",
    "120000": "blob",
    "160000": "commit",
}


@dataclass(frozen=True)
class _GitEntry:
    """Git tree/index entry recording BOTH file mode/type and object SHA (never wildcard mode)."""

    mode: str
    blob: str


def _entries_equal(actual: _GitEntry | None, expected: _GitEntry | None) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if actual.blob != expected.blob:
        return False
    if actual.mode not in _VALID_GIT_MODES or expected.mode not in _VALID_GIT_MODES:
        return False
    return actual.mode == expected.mode


def _worktree_entry_matches(wt_entry: _GitEntry | None, expected: _GitEntry) -> bool:
    if wt_entry is None or wt_entry.blob != expected.blob:
        return False
    if expected.mode not in _VALID_GIT_MODES or wt_entry.mode not in _VALID_GIT_MODES:
        return False
    if expected.mode == "120000" or wt_entry.mode == "120000":
        return wt_entry.mode == expected.mode
    if expected.mode == "160000" or wt_entry.mode == "160000":
        return False
    if sys.platform == "win32":
        return wt_entry.mode in ("100644", "100755") and expected.mode in ("100644", "100755")
    return wt_entry.mode == expected.mode


def _serialize_entry(entry: _GitEntry | None) -> dict[str, str] | None:
    if entry is None:
        return None
    return {"mode": entry.mode, "blob": entry.blob}


def _serialize_entry_map(entries: Mapping[str, _GitEntry | None]) -> dict[str, dict[str, str] | None]:
    return {path: _serialize_entry(entry) for path, entry in entries.items()}


def _serialize_unmerged_entries(
    unmerged: Mapping[str, Mapping[str, _GitEntry]],
) -> dict[str, dict[str, dict[str, str]]]:
    out: dict[str, dict[str, dict[str, str]]] = {}
    for path, stages in unmerged.items():
        out[path] = {
            stage: {"mode": entry.mode, "blob": entry.blob}
            for stage, entry in stages.items()
        }
    return out


def _tree_entries_for_paths(
    worktree: Path, commit_ref: str, paths: list[str]
) -> dict[str, _GitEntry | None]:
    result: dict[str, _GitEntry | None] = {p: None for p in paths}
    if not paths:
        return result
    for chunk in _chunked(paths):
        raw = _git(worktree, "--literal-pathspecs", "ls-tree", "-r", "-z", commit_ref, "--", *chunk)
        for entry in raw.split(b"\0"):
            if not entry or b"\t" not in entry:
                continue
            meta_b, rel_b = entry.split(b"\t", 1)
            parts = meta_b.decode("ascii", errors="replace").split()
            if len(parts) < 3:
                continue
            mode, obj_type, sha = parts[0], parts[1], parts[2].lower()
            if mode not in _VALID_GIT_MODES or _GIT_MODE_OBJ_TYPE.get(mode) != obj_type:
                continue
            rel = os.fsdecode(rel_b)
            if rel in result and _is_valid_git_hex_sha(sha):
                result[rel] = _GitEntry(mode=mode, blob=sha)
    return result


def _tree_blobs_for_paths(
    worktree: Path, commit_ref: str, paths: list[str]
) -> dict[str, str | None]:
    entries = _tree_entries_for_paths(worktree, commit_ref, paths)
    return {p: (e.blob if e is not None else None) for p, e in entries.items()}


def _index_entries_for_paths(
    worktree: Path,
    paths: list[str],
    *,
    index: Path | None = None,
) -> tuple[dict[str, _GitEntry], dict[str, dict[str, _GitEntry]]]:
    """Return `(stage0_entries, unmerged_stages)` with full `(mode, blob)` from the Git index."""
    stage0: dict[str, _GitEntry] = {}
    unmerged: dict[str, dict[str, _GitEntry]] = {}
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
            mode = parts[0]
            sha = parts[1].lower()
            stage = parts[2]
            rel = os.fsdecode(rel_b)
            if rel not in wanted or mode not in _VALID_GIT_MODES or not _is_valid_git_hex_sha(sha):
                continue
            parsed = _GitEntry(mode=mode, blob=sha)
            if stage == "0":
                stage0[rel] = parsed
            elif stage in ("1", "2", "3"):
                unmerged.setdefault(rel, {})[stage] = parsed
    return stage0, unmerged


def _has_reparse_parent(root: Path, rel: str) -> bool:
    cur = root
    for part in rel.split("/")[:-1]:
        cur = cur / part
        try:
            if is_reparse_or_symlink(cur):
                return True
        except OSError:
            return True
    return False


def _worktree_entry(worktree: Path, rel: str) -> tuple[bool, _GitEntry | None, str | None]:
    """Return `(exists, git_entry_or_none, raw_sha256_or_none)` for `rel` without following links."""
    if not _is_safe_repo_rel(rel) or _has_reparse_parent(worktree, rel):
        return True, None, None
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return False, None, None
    except OSError:
        return True, None, None
    if stat.S_ISLNK(st.st_mode):
        try:
            target_bytes = os.fsencode(os.readlink(full))
            sha = _git(worktree, "hash-object", "--stdin", stdin=target_bytes).decode("ascii").strip().lower()
            raw_sha256 = hashlib.sha256(target_bytes).hexdigest()
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return True, None, None
        if not _is_valid_git_hex_sha(sha):
            return True, None, None
        return True, _GitEntry(mode="120000", blob=sha), raw_sha256
    if is_reparse_or_symlink(full) or stat.S_ISDIR(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return True, None, None
    try:
        sha = _git(worktree, "hash-object", "--", rel).decode("ascii").strip().lower()
        file_sha256 = _sha256(full)
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return True, None, None
    if not _is_valid_git_hex_sha(sha) or file_sha256 is None:
        return True, None, None
    if sys.platform == "win32":
        mode = "100644"
    else:
        mode = "100755" if bool(st.st_mode & 0o111) else "100644"
    return True, _GitEntry(mode=mode, blob=sha), file_sha256


@dataclass(frozen=True)
class _PatchAttribution:
    patch_paths: list[str]
    preimage_blobs: dict[str, str | None]
    expected_blobs: dict[str, str | None] | None
    expected_tree_sha: str | None
    partial_expected_blobs: dict[str, str | None] = field(default_factory=dict)
    expected_unmerged: dict[str, dict[str, str]] = field(default_factory=dict)
    valid: bool = True
    preimage_entries: dict[str, _GitEntry | None] = field(default_factory=dict)
    expected_entries: dict[str, _GitEntry | None] | None = field(default_factory=dict)
    partial_expected_entries: dict[str, _GitEntry | None] = field(default_factory=dict)
    expected_unmerged_entries: dict[str, dict[str, _GitEntry]] = field(default_factory=dict)
    expected_conflict_wt: dict[str, dict[str, Any]] = field(default_factory=dict)
    expected_conflict_wt_sha256: dict[str, str | None] = field(default_factory=dict)


def _simulate_expected_conflict_worktree_state(
    worktree: Path,
    base_head: str,
    patch: Path,
    patch_paths: list[str],
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, Mapping[str, _GitEntry]],
) -> dict[str, dict[str, Any]]:
    """Compute exact deterministic conflict working-tree `(exists, mode, sha256)` without touching `worktree`."""
    if not expected_unmerged_entries:
        return {}
    expected_wt: dict[str, dict[str, Any]] = {}
    try:
        git_dir = os.fsdecode(
            _git(worktree, "rev-parse", "--path-format=absolute", "--git-dir").removesuffix(b"\n")
        )
        if not git_dir:
            return {}
        with TemporaryDirectory() as scratch:
            scratch_path = Path(scratch).resolve()
            sim_wt = scratch_path / "sim_wt"
            sim_wt.mkdir()
            sim_index = scratch_path / "sim_index"
            _git(
                sim_wt,
                "--git-dir",
                git_dir,
                "--work-tree",
                str(sim_wt),
                "read-tree",
                base_head,
                index=sim_index,
            )
            checkout_paths = [p for p in patch_paths if preimage_entries.get(p) is not None]
            if ".gitattributes" not in checkout_paths:
                attrs = _tree_entries_for_paths(worktree, base_head, [".gitattributes"])
                if attrs.get(".gitattributes") is not None:
                    checkout_paths.append(".gitattributes")
            for chunk in _chunked(checkout_paths):
                _git(
                    sim_wt,
                    "--git-dir",
                    git_dir,
                    "--work-tree",
                    str(sim_wt),
                    "--literal-pathspecs",
                    "checkout-index",
                    "-f",
                    "--",
                    *chunk,
                    index=sim_index,
                )
            _git(
                sim_wt,
                "--git-dir",
                git_dir,
                "--work-tree",
                str(sim_wt),
                "update-index",
                "-q",
                "--ignore-missing",
                "--refresh",
                index=sim_index,
            )
            try:
                _git(
                    sim_wt,
                    "--git-dir",
                    git_dir,
                    "--work-tree",
                    str(sim_wt),
                    "apply",
                    "--3way",
                    "--index",
                    "--whitespace=nowarn",
                    str(patch),
                    index=sim_index,
                )
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
            _sim_stage0, sim_unmerged = _index_entries_for_paths(
                worktree, sorted(expected_unmerged_entries), index=sim_index
            )
            for rel, exp_stages in expected_unmerged_entries.items():
                if sim_unmerged.get(rel) != dict(exp_stages):
                    continue
                if not _is_safe_repo_rel(rel) or _has_reparse_parent(sim_wt, rel):
                    continue
                sim_full = sim_wt.joinpath(*rel.split("/"))
                try:
                    st = os.lstat(sim_full)
                except (FileNotFoundError, NotADirectoryError):
                    expected_wt[rel] = {"exists": False, "mode": None, "sha256": None}
                    continue
                except OSError:
                    continue
                if stat.S_ISLNK(st.st_mode):
                    try:
                        digest = hashlib.sha256(
                            os.fsencode(os.readlink(sim_full))
                        ).hexdigest()
                    except OSError:
                        continue
                    expected_wt[rel] = {"exists": True, "mode": "120000", "sha256": digest}
                elif not is_reparse_or_symlink(sim_full) and stat.S_ISREG(st.st_mode):
                    file_digest = _sha256(sim_full)
                    if file_digest is not None:
                        if sys.platform == "win32":
                            mode = "100644"
                        else:
                            mode = "100755" if bool(st.st_mode & 0o111) else "100644"
                        expected_wt[rel] = {"exists": True, "mode": mode, "sha256": file_digest}
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return {}
    return expected_wt


def _compute_patch_attribution(
    worktree: Path,
    base_head: str,
    patch: Path,
    patch_paths: list[str],
) -> _PatchAttribution:
    """Precompute exact preimage/postimage `(mode, blob)` entries using an isolated temp index."""
    if not patch_paths:
        return _PatchAttribution(
            patch_paths=[],
            preimage_blobs={},
            expected_blobs={},
            expected_tree_sha=None,
            partial_expected_blobs={},
            expected_unmerged={},
            valid=True,
            preimage_entries={},
            expected_entries={},
            partial_expected_entries={},
            expected_unmerged_entries={},
            expected_conflict_wt={},
            expected_conflict_wt_sha256={},
        )
    try:
        preimage_entries = _tree_entries_for_paths(worktree, base_head, patch_paths)
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return _PatchAttribution(
            patch_paths=list(patch_paths),
            preimage_blobs={},
            expected_blobs=None,
            expected_tree_sha=None,
            valid=False,
            preimage_entries={},
            expected_entries=None,
        )
    preimage_blobs = {p: (e.blob if e is not None else None) for p, e in preimage_entries.items()}
    expected_entries: dict[str, _GitEntry | None] = {}
    expected_blobs: dict[str, str | None] = {}
    expected_tree_sha: str | None = None
    partial_expected_entries: dict[str, _GitEntry | None] = {}
    partial_expected_blobs: dict[str, str | None] = {}
    expected_unmerged_entries: dict[str, dict[str, _GitEntry]] = {}
    expected_unmerged: dict[str, dict[str, str]] = {}
    expected_conflict_wt: dict[str, dict[str, Any]] = {}
    expected_conflict_wt_sha256: dict[str, str | None] = {}
    with TemporaryDirectory() as scratch:
        temp_index = Path(scratch).resolve() / "index"
        try:
            _git(worktree, "read-tree", base_head, index=temp_index)
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return _PatchAttribution(
                patch_paths=list(patch_paths),
                preimage_blobs=preimage_blobs,
                expected_blobs=None,
                expected_tree_sha=None,
                valid=False,
                preimage_entries=preimage_entries,
                expected_entries=None,
            )
        try:
            _git(worktree, "apply", "--3way", "--cached", "--whitespace=nowarn", str(patch), index=temp_index)
            cached_ok = True
        except (RuntimeError, subprocess.TimeoutExpired):
            cached_ok = False
        try:
            stage0, unmerged = _index_entries_for_paths(worktree, patch_paths, index=temp_index)
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            # Never fall back to `{}` on temp index read failure (that would synthesize expected
            # deletions `None` for every path); mark attribution invalid and fail closed.
            return _PatchAttribution(
                patch_paths=list(patch_paths),
                preimage_blobs=preimage_blobs,
                expected_blobs=None,
                expected_tree_sha=None,
                valid=False,
                preimage_entries=preimage_entries,
                expected_entries=None,
            )
        if cached_ok:
            try:
                raw_tree = _git(worktree, "write-tree", index=temp_index).decode("ascii").strip().lower()
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                return _PatchAttribution(
                    patch_paths=list(patch_paths),
                    preimage_blobs=preimage_blobs,
                    expected_blobs=None,
                    expected_tree_sha=None,
                    valid=False,
                    preimage_entries=preimage_entries,
                    expected_entries=None,
                )
            if not _is_valid_git_hex_sha(raw_tree):
                return _PatchAttribution(
                    patch_paths=list(patch_paths),
                    preimage_blobs=preimage_blobs,
                    expected_blobs=None,
                    expected_tree_sha=None,
                    valid=False,
                    preimage_entries=preimage_entries,
                    expected_entries=None,
                )
            expected_tree_sha = raw_tree
            expected_entries = {p: stage0.get(p) for p in patch_paths}
            expected_blobs = {p: (e.blob if e is not None else None) for p, e in expected_entries.items()}
            partial_expected_entries = dict(expected_entries)
            partial_expected_blobs = dict(expected_blobs)
        else:
            expected_unmerged_entries = {
                p: stages for p, stages in unmerged.items() if p in preimage_entries
            }
            expected_unmerged = {
                p: {st: e.blob for st, e in stages.items()}
                for p, stages in expected_unmerged_entries.items()
            }
            for p in patch_paths:
                if p in expected_unmerged_entries:
                    continue
                post_entry = stage0.get(p)
                if not _entries_equal(post_entry, preimage_entries.get(p)):
                    partial_expected_entries[p] = post_entry
                    partial_expected_blobs[p] = post_entry.blob if post_entry is not None else None
            expected_conflict_wt = _simulate_expected_conflict_worktree_state(
                worktree,
                base_head,
                patch,
                patch_paths,
                preimage_entries,
                expected_unmerged_entries,
            )
            expected_conflict_wt_sha256 = {
                rel: (entry["sha256"] if entry.get("exists") else None)
                for rel, entry in expected_conflict_wt.items()
            }
    return _PatchAttribution(
        patch_paths=list(patch_paths),
        preimage_blobs=preimage_blobs,
        expected_blobs=expected_blobs,
        expected_tree_sha=expected_tree_sha,
        partial_expected_blobs=partial_expected_blobs,
        expected_unmerged=expected_unmerged,
        valid=True,
        preimage_entries=preimage_entries,
        expected_entries=expected_entries,
        partial_expected_entries=partial_expected_entries,
        expected_unmerged_entries=expected_unmerged_entries,
        expected_conflict_wt=expected_conflict_wt,
        expected_conflict_wt_sha256=expected_conflict_wt_sha256,
    )


def _parse_entry_value(
    val: object, *, fallback_mode: str | None = None
) -> tuple[bool, _GitEntry | None]:
    if val is None:
        return True, None
    if isinstance(val, dict):
        raw_blob = val.get("blob")
        raw_mode = val.get("mode")
        if not isinstance(raw_blob, str) or not _is_valid_git_hex_sha(raw_blob):
            return False, None
        if raw_mode is None:
            if fallback_mode in ("100644", "100755"):
                return True, _GitEntry(mode=fallback_mode, blob=raw_blob.lower())
            return False, None
        if not isinstance(raw_mode, str) or raw_mode not in _VALID_GIT_MODES:
            return False, None
        return True, _GitEntry(mode=raw_mode, blob=raw_blob.lower())
    if isinstance(val, str):
        if ":" in val:
            mode_part, sha_part = val.split(":", 1)
            if mode_part in _VALID_GIT_MODES and _is_valid_git_hex_sha(sha_part):
                return True, _GitEntry(mode=mode_part, blob=sha_part.lower())
            return False, None
        if fallback_mode in ("100644", "100755") and _is_valid_git_hex_sha(val):
            return True, _GitEntry(mode=fallback_mode, blob=val.lower())
    return False, None


def _parse_entry_map(
    raw: object, *, fallback_entries: Mapping[str, _GitEntry | None] | None = None
) -> dict[str, _GitEntry | None] | None:
    if not isinstance(raw, dict):
        return None
    out: dict[str, _GitEntry | None] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key or "\0" in key:
            return None
        fallback_mode: str | None = None
        if fallback_entries is not None:
            fb = fallback_entries.get(key)
            if fb is not None and fb.mode in ("100644", "100755"):
                fallback_mode = fb.mode
        ok, parsed = _parse_entry_value(val, fallback_mode=fallback_mode)
        if not ok:
            return None
        out[key] = parsed
    return out


def _parse_unmerged_entries_map(
    raw: object, *, allow_empty_only: bool = False
) -> dict[str, dict[str, _GitEntry]] | None:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        return None
    if allow_empty_only:
        return {} if not raw else None
    out: dict[str, dict[str, _GitEntry]] = {}
    for key, stages in raw.items():
        if not isinstance(key, str) or not key or "\0" in key or not isinstance(stages, dict) or not stages:
            return None
        parsed_stages: dict[str, _GitEntry] = {}
        for st_key, st_val in stages.items():
            if st_key not in ("1", "2", "3"):
                return None
            ok, parsed = _parse_entry_value(st_val)
            if not ok or parsed is None:
                return None
            parsed_stages[st_key] = parsed
        out[key] = parsed_stages
    return out


def _parse_conflict_wt_map(raw: object) -> dict[str, dict[str, Any]] | None:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        return None
    out: dict[str, dict[str, Any]] = {}
    for key, val in raw.items():
        if not isinstance(key, str) or not key or "\0" in key or not isinstance(val, dict):
            return None
        exists = val.get("exists")
        mode = val.get("mode")
        sha256 = val.get("sha256")
        if exists is False:
            if mode is not None or sha256 is not None:
                return None
            out[key] = {"exists": False, "mode": None, "sha256": None}
        elif exists is True:
            if (
                not isinstance(mode, str)
                or mode not in ("100644", "100755", "120000")
                or not isinstance(sha256, str)
                or len(sha256) != 64
                or not all(ch in _HEX_DIGITS for ch in sha256)
            ):
                return None
            out[key] = {"exists": True, "mode": mode, "sha256": sha256.lower()}
        else:
            return None
    return out


def _is_dirty_path_attributable(
    worktree: Path,
    *,
    x: str,
    y: str,
    rel: str,
    stage0: Mapping[str, _GitEntry],
    unmerged: Mapping[str, dict[str, _GitEntry]],
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, dict[str, _GitEntry]],
    expected_conflict_wt: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool:
    """Prove BOTH index `(mode, blob)` and working-tree bytes/mode for dirty path `rel` came from this patch."""
    actual_unmerged = unmerged.get(rel)
    actual_stage0 = stage0.get(rel)
    pre_entry = preimage_entries.get(rel)
    wt_exists, wt_entry, wt_sha256 = _worktree_entry(worktree, rel)

    if actual_unmerged or x == "U" or y == "U" or (x, y) in {("A", "A"), ("D", "D")}:
        if not actual_unmerged:
            return False
        exp_stages = expected_unmerged_entries.get(rel)
        if exp_stages is None or set(actual_unmerged.keys()) != set(exp_stages.keys()):
            return False
        if not all(_entries_equal(actual_unmerged[st], exp_stages[st]) for st in exp_stages):
            return False
        conflict_wt = expected_conflict_wt or {}
        if rel not in conflict_wt:
            return False
        exp_wt = conflict_wt[rel]
        exp_exists = exp_wt.get("exists")
        exp_mode = exp_wt.get("mode")
        exp_sha256 = exp_wt.get("sha256")
        if exp_exists is False:
            return not wt_exists
        if exp_exists is not True or not wt_exists or wt_entry is None or wt_sha256 is None:
            return False
        if (
            not isinstance(exp_mode, str)
            or exp_mode not in ("100644", "100755", "120000")
            or not isinstance(exp_sha256, str)
            or wt_sha256 != exp_sha256.lower()
        ):
            return False
        return wt_entry.mode == exp_mode

    if rel in expected_entries:
        has_expected = True
        exp_entry = expected_entries[rel]
    elif rel in partial_expected_entries:
        has_expected = True
        exp_entry = partial_expected_entries[rel]
    else:
        has_expected = False
        exp_entry = None

    if not has_expected:
        return False

    # Pure worktree-only modification (` M`, ` D`): `git apply --3way --index` only produces this if
    # killed between writing the working tree and writing the index; fail closed unless the exact
    # post-image `(mode, blob)` matches `expected_entries[rel]` (and differs from `preimage_entries[rel]`).
    if x == " " and y != " ":
        if not _entries_equal(actual_stage0, pre_entry) or _entries_equal(exp_entry, pre_entry):
            return False
        if exp_entry is None:
            return not wt_exists and y == "D"
        return wt_exists and _worktree_entry_matches(wt_entry, exp_entry)

    # Staged entry (`x != " "`): index MUST strictly match `exp_entry` (BOTH mode and blob), and
    # worktree MUST match `exp_entry` (or exact `pre_entry` if killed between index and worktree).
    if exp_entry is None:
        if actual_stage0 is not None:
            return False
        if not wt_exists:
            return True
        return pre_entry is not None and _worktree_entry_matches(wt_entry, pre_entry)

    if not _entries_equal(actual_stage0, exp_entry):
        return False
    if wt_exists and _worktree_entry_matches(wt_entry, exp_entry):
        return True
    if pre_entry is None:
        return not wt_exists
    return wt_exists and _worktree_entry_matches(wt_entry, pre_entry)


def _has_untracked_or_ignored_collision(
    worktree: Path,
    *,
    untracked_or_ignored: list[str],
    restore_paths: set[str],
    allow_added_expected: bool,
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
) -> bool:
    """True if any untracked (`??`) or ignored (`!!`) entry collides with a path reset would restore."""
    if not untracked_or_ignored or not restore_paths:
        return False
    for u in untracked_or_ignored:
        if not any(_paths_collide(u, r) for r in restore_paths):
            continue
        if allow_added_expected and not u.endswith("/"):
            exp_entry = (
                expected_entries.get(u) if u in expected_entries else partial_expected_entries.get(u)
            )
            if (
                (u in expected_entries or u in partial_expected_entries)
                and preimage_entries.get(u) is None
                and exp_entry is not None
            ):
                wt_exists, wt_entry, _wt_sha = _worktree_entry(worktree, u)
                if wt_exists and _worktree_entry_matches(wt_entry, exp_entry):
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


def _path_and_ancestors(rel: str) -> list[str]:
    parts = [p for p in rel.split("/") if p]
    return ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]


def _capture_wt_snapshot(worktree: Path, rel: str) -> dict[str, Any] | None:
    """Capture exact current `(exists, dev, ino, mtime_ns, size, mode, sha256)` without following links."""
    if not _is_safe_repo_rel(rel) or _has_reparse_parent(worktree, rel):
        return None
    full = worktree.joinpath(*rel.split("/"))
    try:
        st = os.lstat(full)
    except (FileNotFoundError, NotADirectoryError):
        return {
            "exists": False,
            "dev": None,
            "ino": None,
            "mtime_ns": None,
            "size": None,
            "mode": None,
            "sha256": None,
        }
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode):
        try:
            digest = hashlib.sha256(os.fsencode(os.readlink(full))).hexdigest()
        except OSError:
            return None
        return {
            "exists": True,
            "dev": int(st.st_dev),
            "ino": int(st.st_ino),
            "mtime_ns": int(st.st_mtime_ns),
            "size": int(st.st_size),
            "mode": "120000",
            "sha256": digest,
        }
    if is_reparse_or_symlink(full) or stat.S_ISDIR(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return None
    file_digest = _sha256(full)
    if file_digest is None:
        return None
    if sys.platform == "win32":
        mode = "100644"
    else:
        mode = "100755" if bool(st.st_mode & 0o111) else "100644"
    return {
        "exists": True,
        "dev": int(st.st_dev),
        "ino": int(st.st_ino),
        "mtime_ns": int(st.st_mtime_ns),
        "size": int(st.st_size),
        "mode": mode,
        "sha256": file_digest,
    }


def _restore_attributable_paths_safely(
    worktree: Path,
    base_head: str,
    paths: list[str],
    *,
    preimage_entries: Mapping[str, _GitEntry | None],
    expected_entries: Mapping[str, _GitEntry | None],
    partial_expected_entries: Mapping[str, _GitEntry | None],
    expected_unmerged_entries: Mapping[str, dict[str, _GitEntry]],
    expected_conflict_wt: Mapping[str, Mapping[str, Any]],
    allow_added_expected: bool,
    strict: bool,
) -> bool:
    """Selectively restore ONLY provably attributable paths, NEVER running whole-tree `reset --hard`.

    Re-verifies each path's index `(mode, blob)`, worktree bytes/mode, and untracked/ignored
    collisions immediately before restoring it, and re-verifies the exact pre-reset worktree
    snapshot after `git reset` and immediately before replacing/unlinking the file.
    """
    restored_all = True
    for rel in sorted(set(paths)):
        if not _is_safe_repo_rel(rel):
            if strict:
                raise ValueError(f"Unsafe integration path {rel!r}; refusing reset.")
            restored_all = False
            continue
        pathspecs = _path_and_ancestors(rel)
        raw_path_status = _git(
            worktree,
            "--literal-pathspecs",
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--ignored=matching",
            "--no-renames",
            "-z",
            "--",
            *pathspecs,
        )
        path_records = _parse_porcelain_z_records(raw_path_status)
        if path_records is None:
            if strict:
                raise ValueError(f"Malformed status for {rel!r} during recovery; refusing reset.")
            restored_all = False
            continue
        tracked_for_rel = [
            (x, y, p) for x, y, p in path_records if (x, y) not in {("?", "?"), ("!", "!")} and p == rel
        ]
        untracked_for_rel = [
            p for x, y, p in path_records if (x, y) in {("?", "?"), ("!", "!")}
        ]
        if _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_for_rel,
            restore_paths={rel},
            allow_added_expected=allow_added_expected,
            preimage_entries=preimage_entries,
            expected_entries=expected_entries,
            partial_expected_entries=partial_expected_entries,
        ):
            if strict:
                raise ValueError(
                    f"Integration worktree has untracked or ignored file colliding with {rel}; refusing reset."
                )
            restored_all = False
            continue
        if not tracked_for_rel:
            continue
        stage0_now, unmerged_now = _index_entries_for_paths(worktree, [rel])
        still_ok = all(
            _is_dirty_path_attributable(
                worktree,
                x=x,
                y=y,
                rel=rel,
                stage0=stage0_now,
                unmerged=unmerged_now,
                preimage_entries=preimage_entries,
                expected_entries=expected_entries,
                partial_expected_entries=partial_expected_entries,
                expected_unmerged_entries=expected_unmerged_entries,
                expected_conflict_wt=expected_conflict_wt,
            )
            for x, y, _p in tracked_for_rel
        )
        if not still_ok:
            if strict:
                raise ValueError(
                    f"Integration worktree path {rel} changed during pending merge recovery; refusing reset."
                )
            restored_all = False
            continue

        pre_snap = _capture_wt_snapshot(worktree, rel)
        if pre_snap is None:
            if strict:
                raise ValueError(
                    f"Unable to capture pre-reset worktree snapshot for {rel}; refusing reset."
                )
            restored_all = False
            continue

        # Restore ONLY this single path in the index, then re-verify the worktree snapshot before
        # modifying the working-tree file so concurrent operator edits are never overwritten.
        _git(worktree, "--literal-pathspecs", "reset", "-q", base_head, "--", rel)
        post_snap = _capture_wt_snapshot(worktree, rel)
        if post_snap is None or post_snap != pre_snap:
            raise ValueError(
                f"Integration worktree path {rel} changed concurrently after git reset; "
                "refusing to overwrite worktree."
            )

        pre_entry = preimage_entries.get(rel)
        if pre_entry is not None:
            if _has_reparse_parent(worktree, rel):
                if strict:
                    raise ValueError(
                        f"Refusing to restore path {rel} through a symlink/reparse parent."
                    )
                restored_all = False
                continue
            if pre_entry.mode in ("100644", "100755"):
                full = worktree.joinpath(*rel.split("/"))
                full.parent.mkdir(parents=True, exist_ok=True)
                with TemporaryDirectory(prefix="oh-bros-restore-") as tmp_root:
                    tmp_path = Path(tmp_root)
                    tmp_wt = tmp_path / "wt"
                    tmp_wt.mkdir()
                    tmp_index = tmp_path / "index"
                    git_dir = os.fsdecode(
                        _git(worktree, "rev-parse", "--path-format=absolute", "--git-dir").rstrip(b"\r\n")
                    )
                    _git(worktree, "--git-dir", git_dir, "read-tree", base_head, index=tmp_index)
                    _git(
                        worktree,
                        "--git-dir",
                        git_dir,
                        "--work-tree",
                        str(tmp_wt),
                        "--literal-pathspecs",
                        "checkout",
                        base_head,
                        "--",
                        rel,
                        index=tmp_index,
                    )
                    checked_out = tmp_wt.joinpath(*rel.split("/"))
                    with NamedTemporaryFile(dir=full.parent, delete=False) as temporary:
                        staged = Path(temporary.name)
                    try:
                        shutil.copyfile(checked_out, staged)
                        if sys.platform != "win32":
                            os.chmod(staged, 0o755 if pre_entry.mode == "100755" else 0o644)
                        if _capture_wt_snapshot(worktree, rel) != pre_snap:
                            raise ValueError(
                                f"Integration worktree path {rel} changed concurrently before atomic restore; "
                                "refusing to overwrite worktree."
                            )
                        if sys.platform == "win32" and pre_snap.get("mode") == "120000":
                            full.unlink(missing_ok=True)
                        staged.replace(full)
                    finally:
                        staged.unlink(missing_ok=True)
                try:
                    _git(worktree, "update-index", "-q", "--unmerged", "--ignore-missing", "--refresh")
                except (RuntimeError, subprocess.TimeoutExpired):
                    if strict:
                        raise
                    restored_all = False
            else:
                if _capture_wt_snapshot(worktree, rel) != pre_snap:
                    raise ValueError(
                        f"Integration worktree path {rel} changed concurrently before checkout; "
                        "refusing to overwrite worktree."
                    )
                _git(worktree, "--literal-pathspecs", "checkout", base_head, "--", rel)
        else:
            if _has_reparse_parent(worktree, rel):
                if strict:
                    raise ValueError(
                        f"Refusing to remove newly added path {rel} through a symlink/reparse parent."
                    )
                restored_all = False
                continue
            exp_entry = (
                expected_entries.get(rel)
                if rel in expected_entries
                else partial_expected_entries.get(rel)
            )
            wt_exists, wt_entry, _wt_sha = _worktree_entry(worktree, rel)
            if wt_exists:
                if (
                    exp_entry is None
                    or not _worktree_entry_matches(wt_entry, exp_entry)
                    or _capture_wt_snapshot(worktree, rel) != pre_snap
                ):
                    raise ValueError(
                        f"Added file {rel} changed before removal during recovery; refusing reset."
                    )
                full = worktree.joinpath(*rel.split("/"))
                try:
                    full.unlink(missing_ok=True)
                except OSError:
                    if strict:
                        raise
                    restored_all = False
                    continue
                _remove_empty_parents_up_to(worktree, full)
    return restored_all


def _rollback_git_merge_safely(
    worktree: Path,
    base_head: str,
    attribution: _PatchAttribution,
) -> None:
    """Undo ONLY changes provably attributable to `attribution`, preserving unrelated operator edits."""
    if not attribution.valid or attribution.expected_entries is None:
        return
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

    safe_attributable: list[str] = []
    for x, y, rel in tracked_records:
        if rel not in allowed_paths:
            continue
        if not _is_dirty_path_attributable(
            worktree,
            x=x,
            y=y,
            rel=rel,
            stage0=stage0,
            unmerged=unmerged,
            preimage_entries=attribution.preimage_entries,
            expected_entries=attribution.expected_entries,
            partial_expected_entries=attribution.partial_expected_entries,
            expected_unmerged_entries=attribution.expected_unmerged_entries,
            expected_conflict_wt=attribution.expected_conflict_wt,
        ):
            continue
        if _has_untracked_or_ignored_collision(
            worktree,
            untracked_or_ignored=untracked_or_ignored,
            restore_paths={rel},
            allow_added_expected=True,
            preimage_entries=attribution.preimage_entries,
            expected_entries=attribution.expected_entries,
            partial_expected_entries=attribution.partial_expected_entries,
        ):
            continue
        safe_attributable.append(rel)

    if not safe_attributable:
        return
    _restore_attributable_paths_safely(
        worktree,
        base_head,
        safe_attributable,
        preimage_entries=attribution.preimage_entries,
        expected_entries=attribution.expected_entries,
        partial_expected_entries=attribution.partial_expected_entries,
        expected_unmerged_entries=attribution.expected_unmerged_entries,
        expected_conflict_wt=attribution.expected_conflict_wt,
        allow_added_expected=True,
        strict=False,
    )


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
        # Crashed during `git apply --3way --index` / before commit completed (or after
        # `mark_task_integrated` before cleanup). Selectively restore ONLY provably attributable
        # paths (never running whole-tree `git reset --hard`) after verifying every dirty
        # tracked/staged change belongs to the journaled merge and zero untracked/ignored collisions
        # exist; refuse to discard independent operator edits.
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
                    cached_paths = {os.fsdecode(item) for item in cached_raw.split(b"\0") if item}
                    restore_paths = dirty_paths | cached_paths
                    raw_patch_paths = doc.get("patch_paths")
                    if (
                        isinstance(raw_patch_paths, list)
                        and all(isinstance(p, str) and bool(p) and "\0" not in p for p in raw_patch_paths)
                    ):
                        restore_paths |= set(raw_patch_paths)

                    if stage == "applying":
                        if doc.get("attribution_valid") is False:
                            raise ValueError(
                                "Pending merge journal recorded invalid attribution; refusing reset."
                            )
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
                        allowed_paths = set(raw_patch_paths)
                        if not dirty_paths.issubset(allowed_paths):
                            raise ValueError(
                                "Integration worktree has unjournaled local edits differing from "
                                "pending merge patch paths; refusing reset."
                            )
                        try:
                            tree_preimage = _tree_entries_for_paths(
                                worktree, expected_head, sorted(allowed_paths)
                            )
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to resolve preimage entries for pending merge; refusing reset."
                            ) from exc
                        if "expected_entries" in doc:
                            expected_entries = _parse_entry_map(doc.get("expected_entries"))
                        else:
                            expected_entries = _parse_entry_map(
                                doc.get("expected_blobs"), fallback_entries=tree_preimage
                            )
                        if "preimage_entries" in doc:
                            preimage_entries = _parse_entry_map(doc.get("preimage_entries"))
                        elif doc.get("preimage_blobs") is not None:
                            parsed_pre = _parse_entry_map(
                                doc.get("preimage_blobs"), fallback_entries=tree_preimage
                            )
                            if parsed_pre is not None and all(
                                _entries_equal(entry, tree_preimage.get(rel))
                                for rel, entry in parsed_pre.items()
                            ):
                                preimage_entries = parsed_pre
                            else:
                                preimage_entries = None
                        else:
                            preimage_entries = tree_preimage
                        if "partial_expected_entries" in doc:
                            partial_expected_entries = _parse_entry_map(
                                doc.get("partial_expected_entries")
                            )
                        elif doc.get("partial_expected_blobs") is not None:
                            partial_expected_entries = _parse_entry_map(
                                doc.get("partial_expected_blobs"), fallback_entries=tree_preimage
                            )
                        else:
                            partial_expected_entries = {}
                        if "expected_unmerged_entries" in doc:
                            expected_unmerged_entries = _parse_unmerged_entries_map(
                                doc.get("expected_unmerged_entries")
                            )
                        else:
                            expected_unmerged_entries = _parse_unmerged_entries_map(
                                doc.get("expected_unmerged"), allow_empty_only=True
                            )
                        expected_conflict_wt = _parse_conflict_wt_map(
                            doc.get("expected_conflict_wt")
                        )
                        if (
                            expected_entries is None
                            or preimage_entries is None
                            or partial_expected_entries is None
                            or expected_unmerged_entries is None
                            or expected_conflict_wt is None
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
                                preimage_entries=preimage_entries,
                                expected_entries=expected_entries,
                                partial_expected_entries=partial_expected_entries,
                                expected_unmerged_entries=expected_unmerged_entries,
                                expected_conflict_wt=expected_conflict_wt,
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
                            preimage_entries=preimage_entries,
                            expected_entries=expected_entries,
                            partial_expected_entries=partial_expected_entries,
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                        target_paths = sorted(dirty_paths)
                        allow_added = True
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
                            preimage_entries={},
                            expected_entries={},
                            partial_expected_entries={},
                        ):
                            raise ValueError(
                                "Integration worktree has untracked or ignored file colliding with "
                                "pending merge reset; refusing reset."
                            )
                        target_paths = sorted(dirty_paths | cached_paths)
                        try:
                            preimage_entries = _tree_entries_for_paths(
                                worktree, expected_head, target_paths
                            )
                            expected_entries = _tree_entries_for_paths(
                                worktree, expected_tree.lower(), target_paths
                            )
                        except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                            raise ValueError(
                                "Unable to resolve per-path entries for pending merge tree; refusing reset."
                            ) from exc
                        partial_expected_entries = dict(expected_entries)
                        expected_unmerged_entries = {}
                        expected_conflict_wt = {}
                        allow_added = False
                    try:
                        reset_ok = _restore_attributable_paths_safely(
                            worktree,
                            expected_head,
                            target_paths,
                            preimage_entries=preimage_entries,
                            expected_entries=expected_entries,
                            partial_expected_entries=partial_expected_entries,
                            expected_unmerged_entries=expected_unmerged_entries,
                            expected_conflict_wt=expected_conflict_wt,
                            allow_added_expected=allow_added,
                            strict=True,
                        )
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
    normalized = rel.replace("\\", "/") if sys.platform == "win32" else rel
    parts = [part for part in normalized.split("/") if part]
    if not parts:
        return True
    return any(part in _HYDRATION_DIRS for part in parts) or parts[-1] in _HYDRATION_MANAGED_NAMES


def _clean_relative_path(rel: str) -> str:
    clean = rel.replace("\\", "/") if sys.platform == "win32" else rel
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
            links[rel.replace("\\", "/") if sys.platform == "win32" else rel] = target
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
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> bool:
    """True iff `rel_path` in `worktree` is STILL an actual reparse/symlink matching its approved target and identity."""
    clean_rel = _clean_git_status_rel(rel_path).rstrip("/")
    if not clean_rel or _has_dot_git_segment(clean_rel) or not _is_safe_repo_rel(clean_rel):
        return False
    if sys.platform == "win32" and "\\" in clean_rel:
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
        # Reject chained reparse/symlink targets (e.g. approved target dir replaced by a junction/symlink).
        if is_reparse_or_symlink(target_path):
            return False
        final_target_real = os.path.realpath(target_path)
        final_link_real = os.path.realpath(full)
        resolved_norm = _norm_link_target(final_target_real)
        link_real_norm = _norm_link_target(final_link_real)
    except OSError:
        return False
    if direct_norm != expected_norm and resolved_norm != expected_norm:
        return False

    ident = (approved_identities or {}).get(clean_rel)
    expected_final_norm: str | None = None
    if isinstance(ident, Mapping):
        raw_ident_real = ident.get("target_realpath")
        if isinstance(raw_ident_real, str) and raw_ident_real.strip():
            expected_final_norm = _norm_link_target(raw_ident_real.strip())
    if expected_final_norm is None:
        expected_clean = _strip_extended_fs_prefix(expected_raw.strip())
        if os.path.isabs(expected_clean):
            expected_final_norm = expected_norm
        else:
            try:
                expected_final_norm = _norm_link_target(
                    os.path.normpath(os.path.join(os.path.realpath(full.parent), expected_clean))
                )
            except OSError:
                return False
    if not expected_final_norm or link_real_norm != expected_final_norm or resolved_norm != expected_final_norm:
        return False

    try:
        st_target = os.lstat(target_path)
        if stat.S_ISLNK(st_target.st_mode):
            return False
        st_link = os.stat(full)
        target_is_dir = stat.S_ISDIR(st_target.st_mode)
        link_is_dir = stat.S_ISDIR(st_link.st_mode)
        if link_is_dir != target_is_dir:
            return False
        if sys.platform == "win32":
            lstat_attrs = int(getattr(os.lstat(full), "st_file_attributes", 0))
            if bool(lstat_attrs & 0x10) != target_is_dir:
                return False
        if not os.path.samestat(st_link, st_target):
            return False
        if isinstance(ident, Mapping):
            req_dev = ident.get("target_dev")
            req_ino = ident.get("target_ino")
            req_is_dir = ident.get("target_is_dir")
            if (
                isinstance(req_dev, int)
                and not isinstance(req_dev, bool)
                and isinstance(req_ino, int)
                and not isinstance(req_ino, bool)
                and isinstance(req_is_dir, bool)
            ):
                if (
                    int(st_target.st_dev) != req_dev
                    or int(st_target.st_ino) != req_ino
                    or target_is_dir != req_is_dir
                ):
                    return False
                if (
                    int(st_link.st_dev) != req_dev
                    or int(st_link.st_ino) != req_ino
                    or link_is_dir != req_is_dir
                ):
                    return False
    except OSError:
        return False
    return True


def _clean_git_status_rel(rel: str) -> str:
    """Strip leading `./` from a Git `-z` path without mangling literal backslashes."""
    clean = rel
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def _git_status_path_is_scratch(path: str) -> bool:
    """True for Git `-z` scratch paths; splits strictly on `/` so literal `\\` stays a filename char."""
    parts = [part for part in path.split("/") if part not in ("", ".")]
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
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Scan a real ignored/untracked scratch directory for unapproved links or replaced approved links."""
    dir_clean = _clean_git_status_rel(dir_rel).rstrip("/")
    if not dir_clean or not _is_safe_repo_rel(dir_clean):
        return [f"{status_code} {dir_rel}"]
    root_dir = worktree.joinpath(*dir_clean.split("/"))
    try:
        if is_reparse_or_symlink(root_dir):
            if _is_approved_reparse_link(worktree, dir_clean, approved_targets, approved_identities):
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
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                issues.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets, approved_identities):
                    issues.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}/")
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                issues.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean_rel, approved_targets, approved_identities):
                    issues.append(f"{status_code} {rel}")
            elif clean_rel in approved_targets:
                issues.append(f"{status_code} {rel}")
    return issues


def _scratch_entry_reparse_issues(
    worktree: Path,
    path: str,
    status_code: str,
    approved_targets: Mapping[str, str],
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[str]:
    """Verify a scratch-classified `??`/`!!` entry has no unapproved or tampered reparse links."""
    clean_no_slash = _clean_git_status_rel(path).rstrip("/")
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
            if _is_approved_reparse_link(worktree, prefix_rel, approved_targets, approved_identities):
                return []
            return [f"{status_code} {path}"]
        if prefix_rel in approved_targets:
            # An approved reparse point was replaced by a regular directory or regular file.
            return [f"{status_code} {path}"]
    if path.endswith("/"):
        return _scratch_dir_reparse_issues(worktree, path, status_code, approved_targets, approved_identities)
    return []


def _managed_ignored_dir_unexpected(
    worktree: Path,
    dir_rel: str,
    status_code: str,
    managed: set[str],
    approved_targets: Mapping[str, str] | None = None,
    approved_identities: Mapping[str, Mapping[str, Any]] | None = None,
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
    if _clean_git_status_rel(dir_clean) in approved:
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
            clean_rel = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                dirnames.remove(name)
                unexpected.append(f"{status_code} {rel}/")
                continue
            if is_link:
                dirnames.remove(name)
                if not _is_approved_reparse_link(worktree, clean_rel, approved, approved_identities):
                    unexpected.append(f"{status_code} {rel}/")
                continue
            if clean_rel in approved:
                unexpected.append(f"{status_code} {rel}/")
                continue
            if _git_status_path_is_scratch(rel):
                dirnames.remove(name)
                unexpected.extend(
                    _scratch_dir_reparse_issues(
                        worktree, f"{rel}/", status_code, approved, approved_identities
                    )
                )
        for name in filenames:
            full = directory / name
            rel = full.relative_to(worktree).as_posix()
            clean = _clean_git_status_rel(rel)
            try:
                is_link = is_reparse_or_symlink(full)
            except OSError:
                unexpected.append(f"{status_code} {rel}")
                continue
            if is_link:
                if not _is_approved_reparse_link(worktree, clean, approved, approved_identities):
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
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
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
        if (clean := _clean_git_status_rel(item))
    }
    approved_targets: dict[str, str] = {
        clean: _norm_link_target(target.strip())
        for raw_rel, target in (allowed_reparse_targets or {}).items()
        if (clean := _clean_git_status_rel(raw_rel).rstrip("/"))
        and not _has_dot_git_segment(clean)
        and isinstance(target, str)
        and target.strip()
    }
    approved_identities: dict[str, Mapping[str, Any]] = {
        clean: ident
        for raw_rel, ident in (allowed_reparse_identities or {}).items()
        if (clean := _clean_git_status_rel(raw_rel).rstrip("/"))
        and not _has_dot_git_segment(clean)
        and isinstance(ident, Mapping)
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
        path = line[3:]
        if status_code in ("??", "!!"):
            if _git_status_path_is_scratch(path):
                issues = _scratch_entry_reparse_issues(
                    worktree, path, status_code, approved_targets, approved_identities
                )
                if issues:
                    unexpected.extend(issues)
                continue
            clean = _clean_git_status_rel(path)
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
                            worktree,
                            clean,
                            status_code,
                            managed,
                            approved_targets,
                            approved_identities,
                        )
                    )
                    continue
        unexpected.append(f"{status_code} {path}")
    # Also verify EVERY manifest-approved reparse path is present, readable, and still matches its
    # approved link target and identity (fail closed on missing, unreadable, replaced, or retargeted).
    for rel in sorted(approved_targets):
        if not _is_safe_repo_rel(rel) or not _is_approved_reparse_link(
            worktree, rel, approved_targets, approved_identities
        ):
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
    task: dict[str, Any],
    task_wt: Path,
    base_commit: str,
    int_wt: Path,
    run_dir: Path,
    ledger: Ledger,
    *,
    expected_branch_ref: str | None = None,
) -> dict[str, Any] | None:
    dir_error = _integration_dir_reparse_error(run_dir)
    if dir_error is not None:
        raise ValueError(dir_error)
    target_branch_ref = expected_branch_ref or _branch_ref(int_wt)
    if not target_branch_ref or not target_branch_ref.startswith("refs/heads/"):
        raise ValueError(
            f"Integration worktree {int_wt} is not attached to a verified local branch ref "
            f"(got {target_branch_ref!r}); refusing to integrate."
        )
    if _branch_ref(int_wt) != target_branch_ref:
        raise ValueError(
            f"Integration worktree branch switched ({_branch_ref(int_wt)!r} != {target_branch_ref!r}); "
            "refusing to integrate."
        )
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
        if not attribution.valid:
            raise ValueError(
                f"Patch attribution for {task_id} failed; refusing to mutate index or worktree."
            )
        write_text_atomic(
            journal_path,
            json.dumps(
                {
                    "stage": "applying",
                    "run_id": task["run_id"],
                    "task_id": task_id,
                    "parent_sha": head,
                    "patch_paths": patch_paths,
                    "attribution_valid": attribution.valid,
                    "preimage_blobs": attribution.preimage_blobs,
                    "expected_blobs": attribution.expected_blobs,
                    "expected_tree_sha": attribution.expected_tree_sha,
                    "partial_expected_blobs": attribution.partial_expected_blobs,
                    "expected_unmerged": attribution.expected_unmerged,
                    "preimage_entries": _serialize_entry_map(attribution.preimage_entries),
                    "expected_entries": (
                        _serialize_entry_map(attribution.expected_entries)
                        if attribution.expected_entries is not None
                        else None
                    ),
                    "partial_expected_entries": _serialize_entry_map(
                        attribution.partial_expected_entries
                    ),
                    "expected_unmerged_entries": _serialize_unmerged_entries(
                        attribution.expected_unmerged_entries
                    ),
                    "expected_conflict_wt": attribution.expected_conflict_wt,
                    "expected_conflict_wt_sha256": attribution.expected_conflict_wt_sha256,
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
            if (
                not attribution.valid
                or not attribution.expected_tree_sha
                or not _is_valid_git_hex_sha(attribution.expected_tree_sha)
            ):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Patch attribution for {task_id} failed to produce a verified expected tree SHA; "
                    "refusing to commit."
                )
            expected_tree = attribution.expected_tree_sha.lower()
            try:
                staged_tree = _git(int_wt, "write-tree").decode("ascii").strip().lower()
            except (RuntimeError, subprocess.TimeoutExpired):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise
            if staged_tree != expected_tree:
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Staged integration tree {staged_tree[:12]} differs from verified expected patch "
                    f"tree {expected_tree[:12]}; refusing to commit unattributed staged changes."
                )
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
                            "tree_sha": expected_tree,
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
            if _branch_ref(int_wt) != target_branch_ref:
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    f"Integration worktree branch switched before commit "
                    f"({_branch_ref(int_wt)!r} != {target_branch_ref!r}); refusing to update ref."
                )
            try:
                new_commit = (
                    _git(
                        int_wt,
                        "-c",
                        "user.name=Oh-Bros Hub",
                        "-c",
                        "user.email=oh-bros@local",
                        "commit-tree",
                        expected_tree,
                        "-p",
                        head,
                        "-m",
                        commit_subject,
                    )
                    .decode("ascii")
                    .strip()
                )
                if not _is_valid_git_hex_sha(new_commit):
                    raise RuntimeError(f"git commit-tree returned invalid commit SHA: {new_commit!r}")
                _git(
                    int_wt,
                    "update-ref",
                    "-m",
                    f"commit: {commit_subject}",
                    target_branch_ref,
                    new_commit,
                    head,
                )
            except (RuntimeError, subprocess.TimeoutExpired):
                try:
                    if _branch_ref(int_wt) == target_branch_ref and _git_revision(int_wt) == head:
                        _rollback_git_merge_safely(int_wt, head, attribution)
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass
                journal_path.unlink(missing_ok=True)
                raise
            head = new_commit
            committed = True
        else:
            parent_tree_sha = (
                _git(int_wt, "rev-parse", "--verify", f"{head}^{{tree}}")
                .decode("ascii")
                .strip()
                .lower()
            )
            if (
                not attribution.valid
                or not attribution.expected_tree_sha
                or not _is_valid_git_hex_sha(attribution.expected_tree_sha)
                or attribution.expected_tree_sha.lower() != parent_tree_sha
            ):
                _rollback_git_merge_safely(int_wt, head, attribution)
                journal_path.unlink(missing_ok=True)
                raise ValueError(
                    "Non-empty patch produced empty staged diff while expected tree differs from parent"
                )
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
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
) -> IntegrationOutcome:
    """Drain every newly ready accepted write task, including dependants unlocked in this call.

    `defer_verification=True` merges the whole ready frontier without running checks so a
    `integrate_batch(...)` pass can verify the final tree exactly once (fail-closed: no passing
    `integration_verifications` row is written until that authoritative verification runs).
    `verify_scope` selects the affected-test (incremental) verification level; `full` is the default
    and the only mode the release gate accepts.  `release_lock_during_verify` runs checks against an
    isolated snapshot AFTER dropping the workspace lock, then reacquires it for the CAS proof write.
    """
    paths = paths or resolve_paths()
    with _locked_run_handle(run_id, ledger, paths) as (run, lock_handle):
        return _drain(
            run,
            ledger,
            paths,
            defer_verification=defer_verification,
            max_parallel_checks=max_parallel_checks,
            verify_scope=verify_scope,
            release_lock_during_verify=release_lock_during_verify,
            lock_handle=lock_handle,
        )


def integrate_batch(
    run_id: str,
    *,
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    release_lock_during_verify: bool = False,
) -> IntegrationOutcome:
    """Merge the ready frontier in one pass, then verify the final tree exactly once.

    When `parallel_hook` is given (e.g. cross-family blind review), it runs concurrently with the
    full integration verification and is joined before returning. Hook exceptions propagate only
    after the authoritative `integration_verifications` row and read-only `proof.json` are durable.
    Batch verification always uses the full-suite level (never affected-only).
    """
    paths = paths or resolve_paths()
    with _locked_run_handle(run_id, ledger, paths) as (run, lock_handle):
        outcome = _drain(
            run,
            ledger,
            paths,
            max_parallel_checks=max_parallel_checks,
            verify_without_new_merges=True,
            parallel_hook=parallel_hook,
            batch_mode=True,
            verify_scope="full",
            release_lock_during_verify=release_lock_during_verify,
            lock_handle=lock_handle,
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
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
    lock_handle: _RunLockHandle | None = None,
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
                    expected_branch_ref = (
                        f"refs/heads/{outcome.integration_branch}"
                        if outcome.integration_branch
                        else None
                    )
                    conflict = _integrate_single_git_task(
                        task,
                        worker,
                        task_base,
                        int_wt,
                        run_dir,
                        ledger,
                        expected_branch_ref=expected_branch_ref,
                    )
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
            verify_scope=verify_scope,
            release_lock_during_verify=release_lock_during_verify,
            lock_handle=lock_handle,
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
                try:
                    tasks_now = ledger.list_tasks(run_id)
                    merged_ids_now = {
                        str(r["task_id"])
                        for r in ledger.list_integrations(run_id)
                        if r.get("status") == "merged"
                    }
                    writers_now = _integrated_write_tasks(tasks_now, merged_ids_now)
                    _scoped_write_tasks(tasks_now, merged_ids_now)
                except ValueError as exc:
                    outcome.verification_passed = False
                    outcome.verification_detail = str(exc)
                else:
                    spec_digest = compute_spec_digest([b for _, b in writers_now])
                    proof_row = ledger.get_integration_verification(
                        run_id,
                        integration_state_id=current_state,
                        spec_digest=spec_digest,
                        verification_level="full",
                    )
                    if proof_row is not None and not bool(proof_row["passed"]):
                        outcome.verification_passed = False
                        outcome.verification_detail = str(
                            proof_row.get("detail") or "Integration verification failed"
                        )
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


def _remove_own_proof_file(proof_path: Path, verify_gen: int) -> None:
    """Unlink `proof_path` only when it was written by this verifier generation.

    A verifier that lost the lock race must never delete a newer verifier's valid proof.
    """
    try:
        if is_reparse_or_symlink(proof_path) or not proof_path.is_file():
            return
        doc = json.loads(proof_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if isinstance(doc, dict) and doc.get("verify_gen") == verify_gen:
        _remove_proof_file(proof_path)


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


def _parse_reparse_identity(raw: object) -> dict[str, Any] | None:
    if not isinstance(raw, Mapping):
        return None
    raw_real = raw.get("target_realpath")
    raw_dev = raw.get("target_dev")
    raw_ino = raw.get("target_ino")
    raw_is_dir = raw.get("target_is_dir")
    if (
        not isinstance(raw_real, str)
        or not raw_real.strip()
        or not isinstance(raw_dev, int)
        or isinstance(raw_dev, bool)
        or not isinstance(raw_ino, int)
        or isinstance(raw_ino, bool)
        or not isinstance(raw_is_dir, bool)
    ):
        return None
    norm_real = _norm_link_target(raw_real.strip())
    if not norm_real:
        return None
    return {
        "target_realpath": norm_real,
        "target_dev": raw_dev,
        "target_ino": raw_ino,
        "target_is_dir": raw_is_dir,
    }


def _hydration_manifest_allowed_reparse_identities(run_dir: Path) -> dict[str, dict[str, Any]]:
    """Approved reparse-point target identities (`target_realpath`, `dev`, `ino`, `is_dir`) from manifest."""
    manifest = run_dir / "integration" / "hydration" / "hydration_manifest.json"
    try:
        if is_reparse_or_symlink(manifest) or not manifest.is_file():
            return {}
        data = json.loads(manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    identities: dict[str, dict[str, Any]] = {}
    raw_map = data.get("allowed_reparse_target_identities")
    if isinstance(raw_map, dict):
        for raw_rel, raw_ident in raw_map.items():
            if not isinstance(raw_rel, str) or not raw_rel.strip():
                continue
            clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
            parsed = _parse_reparse_identity(raw_ident)
            if clean and parsed is not None and not _has_dot_git_segment(clean):
                identities[clean] = parsed
    entries = data.get("allowed_reparse")
    if isinstance(entries, list):
        for item in entries:
            if not isinstance(item, dict):
                continue
            raw_rel = item.get("rel_path")
            if not isinstance(raw_rel, str) or not raw_rel.strip():
                continue
            clean = _clean_relative_path(raw_rel.strip()).rstrip("/")
            parsed = _parse_reparse_identity(item)
            if clean and parsed is not None and not _has_dot_git_segment(clean):
                identities.setdefault(clean, parsed)
    return identities


def _hydration_manifest_allowed_reparse(run_dir: Path) -> set[str]:
    """Reparse-point relative paths explicitly recorded in `hydration_manifest.json`."""
    return set(_hydration_manifest_allowed_reparse_targets(run_dir).keys())


def _non_git_snapshot_symlinks(
    int_wt: Path,
    allowed_reparse: Mapping[str, str] | set[str],
    *,
    listed: set[str] | None = None,
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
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
    approved_identities: dict[str, Mapping[str, Any]] | None = None
    if allowed_reparse_identities:
        approved_identities = {
            clean: ident
            for raw, ident in allowed_reparse_identities.items()
            if (clean := _clean_relative_path(raw).rstrip("/"))
            and not _has_dot_git_segment(clean)
            and isinstance(ident, Mapping)
        }
    listed_clean = (
        {clean for raw in listed if (clean := _clean_relative_path(raw))}
        if listed is not None
        else None
    )

    def _is_link_exempt(clean_rel: str) -> bool:
        if approved_targets is not None:
            return _is_approved_reparse_link(int_wt, clean_rel, approved_targets, approved_identities)
        if clean_rel not in allowed or not _is_safe_repo_rel(clean_rel):
            return False
        try:
            return is_reparse_or_symlink(int_wt.joinpath(*clean_rel.split("/")))
        except OSError:
            return False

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
        clean_err = _clean_relative_path(rel_err).rstrip("/")
        # Fail closed on EVERY unreadable path (including inside real `.venv`/`node_modules`);
        # only skip if `clean_err` is itself a verified approved reparse link.
        if not _is_link_exempt(clean_err):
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
    if approved_targets is not None:
        for rel in sorted(approved_targets):
            if not _is_safe_repo_rel(rel) or not _is_approved_reparse_link(
                int_wt, rel, approved_targets, approved_identities
            ):
                if not any(
                    item.startswith(f"{rel} (")
                    for item in found
                ):
                    found.append(f"{rel} (symlink missing or mismatch)")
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
    allowed_reparse_identities = _hydration_manifest_allowed_reparse_identities(run_dir)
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
    drift.extend(
        _non_git_snapshot_symlinks(
            int_wt,
            allowed_reparse,
            listed=listed,
            allowed_reparse_identities=allowed_reparse_identities,
        )
    )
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


def _raise_walk_error(exc: OSError) -> None:
    raise exc


def _is_real_python_venv(venv_dir: Path) -> bool:
    """True when `venv_dir` is an actual Python virtualenv whose scripts embed hardcoded paths."""
    return (
        (venv_dir / "pyvenv.cfg").is_file()
        or os.path.lexists(venv_dir / "Scripts" / "python.exe")
        or os.path.lexists(venv_dir / "Scripts" / "python")
        or os.path.lexists(venv_dir / "bin" / "python")
        or os.path.lexists(venv_dir / "bin" / "python3")
    )


def _copy_dir_strict_no_links(
    src_dir: Path,
    dst_dir: Path,
    *,
    worktree_root: Path | None = None,
    src_rel_prefix: str = "",
    allowed_reparse_targets: Mapping[str, str] | None = None,
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
    merge_missing: bool = False,
    created_links: dict[str, str] | None = None,
    created_identities: dict[str, dict[str, Any]] | None = None,
    _active_ancestors: frozenset[tuple[int, int]] = frozenset(),
    _dep_src_root: Path | None = None,
    _dep_dst_root: Path | None = None,
    _dep_rel_prefix: str | None = None,
    _pending_internal_links: list[tuple[str, Path, Path, Path]] | None = None,
) -> None:
    """Materialize an independent real copy of `src_dir` into `dst_dir`, failing closed on unapproved links or cycles."""
    if is_reparse_or_symlink(src_dir) or not src_dir.is_dir():
        raise RuntimeError(
            f"Refusing to copy non-directory or reparse source into isolated verification tree: {src_dir}"
        )
    st_root = os.lstat(src_dir)
    root_id = (int(st_root.st_dev), int(st_root.st_ino))
    if root_id in _active_ancestors:
        raise RuntimeError(f"Cycle detected while copying dependency directory: {src_dir}")
    active_base = _active_ancestors | {root_id}

    if os.path.lexists(dst_dir):
        if is_reparse_or_symlink(dst_dir) or not dst_dir.is_dir():
            raise RuntimeError(
                f"Refusing to copy dependency directory over non-directory or link destination: {dst_dir}"
            )
    else:
        dst_dir.mkdir(parents=True, exist_ok=True)

    prefix_clean = src_rel_prefix.rstrip("/")
    is_top_call = _dep_src_root is None
    dep_src_root = (_dep_src_root or src_dir).resolve()
    dep_dst_root = (_dep_dst_root or dst_dir).resolve()
    dep_rel_prefix = prefix_clean if _dep_rel_prefix is None else _dep_rel_prefix
    pending_links = _pending_internal_links if _pending_internal_links is not None else []

    def _wt_rel_for(src: Path) -> str:
        if worktree_root is None or not prefix_clean:
            return ""
        sub_rel = src.relative_to(src_dir).as_posix()
        return f"{prefix_clean}/{sub_rel}" if sub_rel and sub_rel != "." else prefix_clean

    def _dst_rel_for(dst: Path) -> str:
        if not dep_rel_prefix:
            return ""
        try:
            sub = (dst.parent.resolve() / dst.name).relative_to(dep_dst_root).as_posix()
        except (OSError, ValueError):
            return ""
        return f"{dep_rel_prefix}/{sub}" if sub and sub != "." else dep_rel_prefix

    def _materialize_nested_link(
        src: Path, dst: Path, ancestors: frozenset[tuple[int, int]]
    ) -> None:
        wt_rel = _wt_rel_for(src)
        if (
            worktree_root is None
            or not allowed_reparse_targets
            or not wt_rel
            or not _is_approved_reparse_link(
                worktree_root, wt_rel, allowed_reparse_targets, allowed_reparse_identities
            )
        ):
            raise RuntimeError(
                f"Unauthorized nested symlink/reparse entry inside copied dependency dir: {src}"
            )
        raw_target = os.readlink(src)
        clean_t = _strip_extended_fs_prefix(raw_target)
        t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
        if is_reparse_or_symlink(t_path):
            raise RuntimeError(
                f"Chained symlink/reparse target inside copied dependency dir: {src} -> {t_path}"
            )
        st_t = os.lstat(t_path)
        t_id = (int(st_t.st_dev), int(st_t.st_ino))
        if t_id in ancestors:
            raise RuntimeError(
                f"Cycle detected while materializing approved nested link: {src} -> {t_path}"
            )
        if stat.S_ISDIR(st_t.st_mode):
            next_prefix = wt_rel
            try:
                next_prefix = t_path.resolve().relative_to(worktree_root.resolve()).as_posix()
            except (OSError, ValueError):
                pass
            _copy_dir_strict_no_links(
                t_path,
                dst,
                worktree_root=worktree_root,
                src_rel_prefix=next_prefix,
                allowed_reparse_targets=allowed_reparse_targets,
                allowed_reparse_identities=allowed_reparse_identities,
                merge_missing=merge_missing,
                created_links=created_links,
                created_identities=created_identities,
                _active_ancestors=ancestors,
                _dep_src_root=dep_src_root,
                _dep_dst_root=dep_dst_root,
                _dep_rel_prefix=dep_rel_prefix,
                _pending_internal_links=pending_links,
            )
        elif stat.S_ISREG(st_t.st_mode):
            if merge_missing and os.path.lexists(dst):
                return
            dst.parent.mkdir(parents=True, exist_ok=True)
            recreated_link = False
            try:
                t_resolved = t_path.resolve()
                rel_in_dep = t_resolved.relative_to(dep_src_root)
            except (OSError, ValueError):
                rel_in_dep = None
            if rel_in_dep is not None and rel_in_dep.parts:
                dst_target = (dep_dst_root / rel_in_dep).resolve(strict=False)
                try:
                    dst_target.relative_to(dep_dst_root)
                    rel_link = os.path.relpath(dst_target, dst.parent.resolve())
                except (OSError, ValueError):
                    rel_link = None
                if rel_link and not os.path.isabs(rel_link):
                    try:
                        os.symlink(rel_link, dst)
                        recreated_link = True
                        pending_links.append((_dst_rel_for(dst), dst, dst_target, t_path))
                    except (OSError, NotImplementedError):
                        recreated_link = False
            if not recreated_link:
                shutil.copy2(t_path, dst)
        else:
            raise RuntimeError(
                f"Approved nested symlink target is neither regular file nor directory: {src} -> {t_path}"
            )

    dir_ancestors: dict[Path, frozenset[tuple[int, int]]] = {src_dir: active_base}
    for dirpath, dirnames, filenames in os.walk(src_dir, followlinks=False, onerror=_raise_walk_error):
        directory = Path(dirpath)
        cur_ancestors = dir_ancestors.get(directory, active_base)
        rel_dir = directory.relative_to(src_dir)
        target_dir = dst_dir / rel_dir
        if os.path.lexists(target_dir):
            if is_reparse_or_symlink(target_dir) or not target_dir.is_dir():
                raise RuntimeError(
                    f"Destination directory conflicts with existing non-directory or link: {target_dir}"
                )
        else:
            target_dir.mkdir(parents=True, exist_ok=True)
        for name in list(dirnames):
            src = directory / name
            dst = target_dir / name
            if is_reparse_or_symlink(src):
                dirnames.remove(name)
                _materialize_nested_link(src, dst, cur_ancestors)
                continue
            st_d = os.lstat(src)
            d_id = (int(st_d.st_dev), int(st_d.st_ino))
            if d_id in cur_ancestors:
                raise RuntimeError(f"Cycle detected while copying dependency directory: {src}")
            dir_ancestors[src] = cur_ancestors | {d_id}
            if os.path.lexists(dst):
                if is_reparse_or_symlink(dst) or not dst.is_dir():
                    raise RuntimeError(
                        f"Destination subdirectory conflicts with existing non-directory or link: {dst}"
                    )
            else:
                dst.mkdir(parents=True, exist_ok=True)
        for name in filenames:
            src = directory / name
            dst = target_dir / name
            if is_reparse_or_symlink(src):
                _materialize_nested_link(src, dst, cur_ancestors)
                continue
            if merge_missing and os.path.lexists(dst):
                continue
            shutil.copy2(src, dst)

    if is_top_call and pending_links:
        for link_rel, dst_link, dst_target, orig_t_path in pending_links:
            try:
                if is_reparse_or_symlink(dst_target) or not dst_target.is_file():
                    raise OSError("Internal link target missing or non-regular after dependency copy")
                st_dst_t = os.lstat(dst_target)
                norm_target = _norm_link_target(os.readlink(dst_link))
                target_real = _norm_link_target(os.path.realpath(dst_target))
            except OSError:
                dst_link.unlink(missing_ok=True)
                shutil.copy2(orig_t_path, dst_link)
                continue
            if created_links is not None and link_rel and norm_target:
                created_links[link_rel] = norm_target
            if created_identities is not None and link_rel and target_real:
                created_identities[link_rel] = {
                    "target_realpath": target_real,
                    "target_dev": int(st_dst_t.st_dev),
                    "target_ino": int(st_dst_t.st_ino),
                    "target_is_dir": False,
                }


@contextmanager
def _isolated_verify_worktree(
    *,
    int_wt_path: Path,
    project_root: Path,
    base_commit: str | None,
    expected_head: str | None,
    copied_env_files: set[str],
    allowed_reparse_targets: Mapping[str, str],
    allowed_reparse_identities: Mapping[str, Mapping[str, Any]] | None = None,
    contract: ProjectContract,
    verify_allowed_reparse_targets: dict[str, str] | None = None,
    verify_allowed_reparse_identities: dict[str, dict[str, Any]] | None = None,
) -> Iterator[Path]:
    """Snapshot `int_wt_path` into an isolated verification directory before `parallel_hook` starts.

    Prevents a concurrent `parallel_hook` from mutating source files OR live dependency directories
    while checks run and restoring them before join (TOCTOU poisoning of verification reads).
    All approved dependency directories are materialized as independent real copies (never re-linked
    to shared live directories), and any walk/copy/link error fails verification closed.
    """
    def _record_hydration_links(hy: Any) -> None:
        if verify_allowed_reparse_targets is not None:
            for raw_rel, target in getattr(hy, "allowed_reparse_targets", {}).items():
                clean = _clean_relative_path(raw_rel).rstrip("/")
                if (
                    clean
                    and not _has_dot_git_segment(clean)
                    and isinstance(target, str)
                    and target.strip()
                ):
                    verify_allowed_reparse_targets[clean] = _norm_link_target(target.strip())
        if verify_allowed_reparse_identities is not None:
            for raw_rel, raw_ident in getattr(hy, "allowed_reparse_target_identities", {}).items():
                clean = _clean_relative_path(raw_rel).rstrip("/")
                parsed = _parse_reparse_identity(raw_ident)
                if clean and not _has_dot_git_segment(clean) and parsed is not None:
                    verify_allowed_reparse_identities[clean] = parsed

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
                    if not os.path.lexists(src):
                        continue
                    if is_reparse_or_symlink(src) or not src.is_file():
                        raise RuntimeError(
                            f"Refusing to copy redirected or non-file managed env artifact: {clean}"
                        )
                    if not os.path.lexists(dst):
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        shutil.copy2(src, dst)
                for env_name in _HYDRATION_DIRS:
                    src_env = int_wt_path / env_name
                    dst_env = verify_wt / env_name
                    if not os.path.lexists(src_env):
                        continue
                    dst_exists = os.path.lexists(dst_env)
                    if is_reparse_or_symlink(src_env):
                        if not _is_approved_reparse_link(
                            int_wt_path, env_name, allowed_reparse_targets, allowed_reparse_identities
                        ):
                            raise RuntimeError(
                                f"Unapproved reparse/symlink dependency dir in integration worktree: {env_name}"
                            )
                        raw_target = os.readlink(src_env)
                        clean_t = _strip_extended_fs_prefix(raw_target)
                        t_path = Path(clean_t) if os.path.isabs(clean_t) else (src_env.parent / clean_t)
                        _copy_dir_strict_no_links(
                            t_path,
                            dst_env,
                            worktree_root=int_wt_path,
                            src_rel_prefix=env_name,
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            merge_missing=dst_exists,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
                    elif env_name == ".venv" and src_env.is_dir():
                        has_stamp = (src_env / ".oh-bros-hydrate.stamp").is_file()
                        is_real_venv = _is_real_python_venv(src_env)
                        if (has_stamp or is_real_venv) and not _is_real_python_venv(dst_env):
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
                            _record_hydration_links(hy)
                        if not is_real_venv and not os.path.lexists(dst_env):
                            _copy_dir_strict_no_links(
                                src_env,
                                dst_env,
                                worktree_root=int_wt_path,
                                src_rel_prefix=env_name,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                merge_missing=False,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                        elif not is_real_venv and (dst_exists or not has_stamp):
                            _copy_dir_strict_no_links(
                                src_env,
                                dst_env,
                                worktree_root=int_wt_path,
                                src_rel_prefix=env_name,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                merge_missing=True,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                    elif src_env.is_dir():
                        _copy_dir_strict_no_links(
                            src_env,
                            dst_env,
                            worktree_root=int_wt_path,
                            src_rel_prefix=env_name,
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            merge_missing=dst_exists,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
            else:
                verify_wt.mkdir(parents=True, exist_ok=True)
                src_venv = int_wt_path / ".venv"
                is_real_venv = (
                    src_venv.is_dir()
                    and not is_reparse_or_symlink(src_venv)
                    and _is_real_python_venv(src_venv)
                )
                hydrate_venv = (
                    not is_reparse_or_symlink(src_venv)
                    and ((src_venv / ".oh-bros-hydrate.stamp").is_file() or is_real_venv)
                )
                for dirpath, dirnames, filenames in os.walk(
                    int_wt_path, followlinks=False, onerror=_raise_walk_error
                ):
                    directory = Path(dirpath)
                    for name in list(dirnames):
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        clean_rel = _clean_git_status_rel(rel).rstrip("/")
                        dst = verify_wt.joinpath(*rel.split("/"))
                        if hydrate_venv and rel == ".venv":
                            dirnames.remove(name)
                            continue
                        if is_reparse_or_symlink(src):
                            dirnames.remove(name)
                            if not _is_approved_reparse_link(
                                int_wt_path,
                                clean_rel,
                                allowed_reparse_targets,
                                allowed_reparse_identities,
                            ):
                                raise RuntimeError(
                                    f"Unapproved symlink/reparse directory in integration snapshot: {rel}"
                                )
                            raw_target = os.readlink(src)
                            clean_t = _strip_extended_fs_prefix(raw_target)
                            t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
                            _copy_dir_strict_no_links(
                                t_path,
                                dst,
                                worktree_root=int_wt_path,
                                src_rel_prefix=clean_rel,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                            continue
                        if rel in _HYDRATION_DIRS:
                            dirnames.remove(name)
                            _copy_dir_strict_no_links(
                                src,
                                dst,
                                worktree_root=int_wt_path,
                                src_rel_prefix=clean_rel,
                                allowed_reparse_targets=allowed_reparse_targets,
                                allowed_reparse_identities=allowed_reparse_identities,
                                created_links=verify_allowed_reparse_targets,
                                created_identities=verify_allowed_reparse_identities,
                            )
                            continue
                        dst.mkdir(parents=True, exist_ok=True)
                    for name in filenames:
                        src = directory / name
                        rel = src.relative_to(int_wt_path).as_posix()
                        clean_rel = _clean_git_status_rel(rel).rstrip("/")
                        dst = verify_wt.joinpath(*rel.split("/"))
                        dst.parent.mkdir(parents=True, exist_ok=True)
                        if is_reparse_or_symlink(src):
                            if not _is_approved_reparse_link(
                                int_wt_path,
                                clean_rel,
                                allowed_reparse_targets,
                                allowed_reparse_identities,
                            ):
                                raise RuntimeError(
                                    f"Unapproved symlink/reparse file in integration snapshot: {rel}"
                                )
                            raw_target = os.readlink(src)
                            clean_t = _strip_extended_fs_prefix(raw_target)
                            t_path = Path(clean_t) if os.path.isabs(clean_t) else (src.parent / clean_t)
                            if is_reparse_or_symlink(t_path) or not t_path.is_file():
                                raise RuntimeError(
                                    f"Approved symlink target is not a regular file: {rel} -> {t_path}"
                                )
                            shutil.copy2(t_path, dst)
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
                    _record_hydration_links(hy)
                    if not is_real_venv and not os.path.lexists(verify_wt / ".venv") and src_venv.is_dir():
                        _copy_dir_strict_no_links(
                            src_venv,
                            verify_wt / ".venv",
                            worktree_root=int_wt_path,
                            src_rel_prefix=".venv",
                            allowed_reparse_targets=allowed_reparse_targets,
                            allowed_reparse_identities=allowed_reparse_identities,
                            created_links=verify_allowed_reparse_targets,
                            created_identities=verify_allowed_reparse_identities,
                        )
            yield verify_wt
        finally:
            if git_worktree_added:
                try:
                    _git(int_wt_path, "worktree", "remove", "--force", str(verify_wt))
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass
                try:
                    _git(int_wt_path, "worktree", "prune")
                except (OSError, RuntimeError, subprocess.TimeoutExpired):
                    pass


_PATH_LIST_ENV_KEYS = frozenset(
    {"PATH", "PYTHONPATH", "NODE_PATH", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH", "PKG_CONFIG_PATH"}
)


def _remap_env_for_verify_worktree(
    extra_env: Mapping[str, str] | None,
    *,
    int_wt: Path,
    verify_wt: Path,
) -> dict[str, str] | None:
    """Remap env path values pointing at/under `int_wt` to the corresponding path under `verify_wt`."""
    if not extra_env or verify_wt == int_wt:
        return dict(extra_env) if extra_env else None
    src_bases: list[str] = []
    for cand in (int_wt, int_wt.resolve()):
        norm = os.path.normpath(str(cand))
        if norm not in src_bases:
            src_bases.append(norm)
    dst_base = os.path.normpath(str(verify_wt.resolve()))

    def _remap_one(entry: str) -> str:
        if not entry:
            return entry
        norm_entry = os.path.normpath(entry)
        entry_cf = os.path.normcase(norm_entry)
        for base in src_bases:
            base_cf = os.path.normcase(base)
            if entry_cf == base_cf:
                return dst_base
            prefix_cf = base_cf if base_cf.endswith(os.path.normcase(os.sep)) else (
                base_cf + os.path.normcase(os.sep)
            )
            if entry_cf.startswith(prefix_cf):
                rel = norm_entry[len(prefix_cf) :]
                return os.path.normpath(os.path.join(dst_base, rel))
        return entry

    out: dict[str, str] = {}
    for key, val in extra_env.items():
        if key.upper() in _PATH_LIST_ENV_KEYS:
            out[key] = os.pathsep.join(_remap_one(seg) for seg in val.split(os.pathsep))
        else:
            out[key] = _remap_one(val)
    return out


# ── Verification speedup: quote-aware dedup, pytest file-union buckets, incremental pruning ─────

_UV_RUN_FILLER = frozenset({"--frozen", "--extra", "dev"})
# Rebuilding a union command is only safe when every token survives a plain space join unchanged.
_SHELL_SAFE_TOKEN_RE = re.compile(r"^[A-Za-z0-9_@%+=:,./\\-]+$")
_SAFE_PYTEST_FLAG_RE = re.compile(
    r"^(?:-q|--quiet|-v|--verbose|--no-header|--tb=[A-Za-z0-9_]+|-r[A-Za-z0-9]+|--color=(?:yes|no|auto))$"
)
_PYTHON_LAUNCHER_RE = re.compile(r"^(?:python[0-9.]*|py)$")
_BUCKET_CHECK_PREFIX = "__integration_union_"


@dataclass(frozen=True)
class _PytestUnion:
    prefix: tuple[str, ...]
    flags: tuple[str, ...]
    files: tuple[str, ...]


@dataclass
class _CheckAliasGroup:
    key: tuple[Any, ...]
    rep: AcceptanceCriterion
    mode: CheckMode
    aliases: list[tuple[str, str]]


def _canonicalize_check_command(cmd: str) -> tuple[str, ...]:
    """Quote-aware command identity: whitespace INSIDE quotes stays significant (`'a b'` != `'a  b'`).

    `uv run [--frozen] [--extra dev] pytest ...` is normalized to `uv run pytest ...` only when every
    token between `uv run` and `pytest` is filler; anything else keeps its literal tokens.
    """
    raw = cmd.strip()
    if not raw:
        return ("",)
    # `hydrate.py` executes multiline commands line-by-line; `shlex.split` folds `\n` like a space.
    if "\n" in raw or "\r" in raw:
        return (raw,)
    try:
        tokens = shlex.split(raw, posix=(sys.platform != "win32"))
    except ValueError:
        return (raw,)
    if not tokens:
        return ("",)
    if len(tokens) >= 3 and tokens[0] == "uv" and tokens[1] == "run":
        index = 2
        while index < len(tokens) and tokens[index] in _UV_RUN_FILLER:
            index += 1
        if index < len(tokens) and tokens[index] == "pytest":
            tokens = [*tokens[:2], *tokens[index:]]
    return tuple(tokens)


def _normalize_test_file(token: str) -> str | None:
    """Conservative repo-relative `*.py` test file token (no filters, globs, traversals or absolutes)."""
    clean = token.replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    if (
        not clean
        or clean.startswith("/")
        or ":" in clean
        or "::" in clean
        or re.search(r"[*?\[\]]", clean)
        or not clean.lower().endswith(".py")
    ):
        return None
    if any(part in ("", ".", "..") for part in clean.split("/")):
        return None
    return clean


def _parse_pytest_file_union(cmd: str) -> _PytestUnion | None:
    """Parse a clean whole-file pytest invocation; `None` for filters, node ids or unknown flags."""
    # Multiline commands run as sequential shell commands, never as one pytest invocation.
    if "\n" in cmd or "\r" in cmd:
        return None
    try:
        tokens = shlex.split(cmd.strip(), posix=(sys.platform != "win32"))
    except ValueError:
        return None
    if not tokens or any(_SHELL_SAFE_TOKEN_RE.match(token) is None for token in tokens):
        return None
    if tokens[0] == "pytest":
        index = 1
    elif len(tokens) >= 3 and tokens[0] == "uv" and tokens[1] == "run":
        index = 2
        while index < len(tokens) and tokens[index] in _UV_RUN_FILLER:
            index += 1
        if index >= len(tokens) or tokens[index] != "pytest":
            return None
        index += 1
    elif (
        len(tokens) >= 3
        and _PYTHON_LAUNCHER_RE.match(tokens[0]) is not None
        and tokens[1] == "-m"
        and tokens[2] == "pytest"
    ):
        index = 3
    else:
        return None
    prefix = tuple(tokens[:index])
    flags: list[str] = []
    files: list[str] = []
    for token in tokens[index:]:
        if token.startswith("-"):
            if _SAFE_PYTEST_FLAG_RE.match(token) is None:
                return None
            flags.append(token)
            continue
        clean = _normalize_test_file(token)
        if clean is None:
            return None
        if clean not in files:
            files.append(clean)
    if not files:
        return None
    return _PytestUnion(prefix=prefix, flags=tuple(flags), files=tuple(files))


def _dunder_test_disabled(statements: list[ast.stmt], *, attributes: bool) -> bool:
    """True when a `__test__` assignment disables collection (anything but a literal `True`)."""
    for stmt in statements:
        targets: list[ast.expr]
        value: ast.expr | None
        if isinstance(stmt, ast.Assign):
            targets, value = stmt.targets, stmt.value
        elif isinstance(stmt, ast.AnnAssign):
            targets, value = [stmt.target], stmt.value
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name) and target.id == "__test__":
                if not (isinstance(value, ast.Constant) and value.value is True):
                    return True
            elif attributes and isinstance(target, ast.Attribute) and target.attr == "__test__":
                # `test_fn.__test__ = False` / `TestFoo.__test__ = False`: reject conservatively.
                return True
    return False


def _file_has_static_pytest_item(path: Path) -> bool:
    """True only when a test file statically declares an unconditional pytest item.

    Missing/unreadable/non-Python files, helper-only modules, conditionally guarded tests,
    `__test__`-disabled modules/classes and `Test*` classes with an `__init__` are rejected so they
    are never absorbed into a multi-file pytest bucket that could mask a standalone zero-test exit code (5).
    """
    try:
        tree = ast.parse(path.read_text(encoding="utf-8", errors="replace"))
    except (OSError, SyntaxError, ValueError):
        return False
    if _dunder_test_disabled(tree.body, attributes=True):
        return False
    testcase_names = {"TestCase"}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module == "unittest":
            for alias in node.names:
                if alias.name == "TestCase":
                    testcase_names.add(alias.asname or alias.name)
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name.startswith("test_"):
                return True
            continue
        if not isinstance(node, ast.ClassDef):
            continue
        if _dunder_test_disabled(node.body, attributes=True):
            continue
        unittest_case = any(
            (isinstance(base, ast.Attribute) and base.attr == "TestCase")
            or (isinstance(base, ast.Name) and base.id in testcase_names)
            for base in node.bases
        )
        has_test_method = any(
            isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef))
            and child.name.startswith("test_")
            for child in node.body
        )
        if not has_test_method:
            continue
        if unittest_case:
            return True
        has_init = any(
            isinstance(child, ast.FunctionDef) and child.name == "__init__" for child in node.body
        )
        if node.name.startswith("Test") and not has_init:
            return True
    return False


def _dedupe_checks(checks: list[AcceptanceCriterion]) -> list[_CheckAliasGroup]:
    """Group identical `(canonical tokens, effective mode, kind)` checks while retaining every alias."""
    groups: dict[tuple[Any, ...], _CheckAliasGroup] = {}
    for index, ac in enumerate(checks):
        cmd = (ac.check or "").strip()
        mode = resolve_check_mode(ac.id, ac.mode)
        key: tuple[Any, ...] = (
            ("", index, ac.id) if not cmd else (_canonicalize_check_command(cmd), mode, ac.kind or "")
        )
        group = groups.get(key)
        if group is None:
            groups[key] = _CheckAliasGroup(key=key, rep=ac, mode=mode, aliases=[(ac.id, cmd)])
        elif (ac.id, cmd) not in group.aliases:
            group.aliases.append((ac.id, cmd))
    return list(groups.values())


def _incremental_prune(
    checks: list[AcceptanceCriterion],
    plan: AffectedTestsPlan | None,
    *,
    protected_ids: frozenset[str] = frozenset(),
) -> tuple[list[AcceptanceCriterion], bool]:
    """Prune eligible `must_pass` whole-file pytest checks to the affected-test subset.

    `protected_ids` (project path gates) are never pruned or rewritten: a gate that only runs an
    unaffected test file must still execute, otherwise incremental verification silently drops it.
    """
    if plan is None or plan.mode != "affected" or not plan.selected_tests:
        return list(checks), False
    selected = {
        clean for item in plan.selected_tests if (clean := _normalize_test_file(str(item))) is not None
    }
    if not selected:
        return list(checks), False
    pruned: list[AcceptanceCriterion] = []
    omitted = False
    for ac in checks:
        if ac.id in protected_ids:
            pruned.append(ac)
            continue
        if resolve_check_mode(ac.id, ac.mode) != "must_pass":
            pruned.append(ac)
            continue
        union = _parse_pytest_file_union(ac.check or "")
        if union is None:
            pruned.append(ac)
            continue
        kept = [rel for rel in union.files if rel in selected]
        if not kept:
            omitted = True
            continue
        if len(kept) != len(union.files):
            omitted = True
            pruned.append(ac.model_copy(update={"check": " ".join([*union.prefix, *union.flags, *kept])}))
        else:
            pruned.append(ac)
    return pruned, omitted


def _select_incremental_plan(
    *,
    verify_scope: Literal["auto", "full", "incremental"],
    batch_mode: bool,
    base: str | None,
    int_wt_path: Path,
    changed_files: list[str],
) -> AffectedTestsPlan | None:
    """Best-effort affected-test plan; any failure degrades to `None` (full suite, fail-high)."""
    if batch_mode or verify_scope == "full":
        return None
    diff_text = ""
    if base:
        try:
            diff_text = _git(int_wt_path, "diff", base, "HEAD", "--")[:256 * 1024].decode(
                "utf-8", errors="replace"
            )
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return None
    try:
        return select_affected_tests(
            project_root=int_wt_path, changed_files=changed_files, diff_text=diff_text
        )
    except (OSError, RuntimeError, ValueError):
        return None


def _merge_verification_summaries(
    summaries: list[VerificationSummary], checks: list[VerificationCheckResult]
) -> VerificationSummary:
    """Combine per-invocation summaries, recomputing `all_passed` exactly like the verifier does."""
    merged = VerificationSummary(checks=checks)
    for summary in summaries:
        for name in (
            "preexisting_failures",
            "newly_failed_cases",
            "tampered_files",
            "hidden_added_files",
            "cleaned_artifacts",
            "unrestored_artifacts",
            "overlay_errors",
            "diagnostics",
        ):
            target = getattr(merged, name)
            for item in getattr(summary, name):
                if item not in target:
                    target.append(item)
        merged.test_tampering_detected = (
            merged.test_tampering_detected or summary.test_tampering_detected
        )
        merged.parallel_workers = max(merged.parallel_workers, summary.parallel_workers)
        merged.wall_clock_s += summary.wall_clock_s
        merged.sum_check_s += summary.sum_check_s
    merged.all_passed = (
        not merged.test_tampering_detected
        and not merged.overlay_errors
        and not merged.unrestored_artifacts
        and all(check.passed for check in checks)
    )
    return merged


def _run_checks_with_speedup(
    checks: list[AcceptanceCriterion],
    *,
    work_dir: Path,
    project_root: Path,
    contract: ProjectContract,
    freeze_dir: Path | None,
    baseline_map: dict[str, dict[str, object]],
    extra_env: dict[str, str] | None,
    max_parallel_checks: int,
) -> VerificationSummary:
    """Dedupe identical commands, bucket clean `must_pass` pytest files, then fan results back out."""

    def _execute(
        subset: list[AcceptanceCriterion], *, parallel: int
    ) -> VerificationSummary:
        return verify_with_frozen_overlay(
            work_dir=work_dir,
            project_root=project_root,
            checks=subset,
            contract=contract,
            freeze_dir=freeze_dir,
            baseline_map=baseline_map,
            extra_env=extra_env,
            max_parallel_checks=parallel,
        )

    groups = _dedupe_checks(checks)
    bucketable: dict[int, _PytestUnion] = {}
    grouped_files: dict[tuple[tuple[str, ...], tuple[str, ...]], list[str]] = {}
    for index, group in enumerate(groups):
        if group.mode != "must_pass":
            continue
        union = _parse_pytest_file_union(group.rep.check or "")
        if union is None:
            continue
        if not all(_file_has_static_pytest_item(work_dir / rel) for rel in union.files):
            # Keep non-static/empty files standalone so pytest alone reports its real exit code.
            continue
        bucketable[index] = union
        files = grouped_files.setdefault((union.prefix, union.flags), [])
        for rel in union.files:
            if rel not in files:
                files.append(rel)

    limit = max(1, int(max_parallel_checks))
    chunk_files: dict[str, list[str]] = {}
    chunk_key: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    for bucket_key, files in grouped_files.items():
        count = min(limit, len(files))
        base_size, extra = divmod(len(files), count)
        start = 0
        for position in range(count):
            size = base_size + (1 if position < extra else 0)
            chunk = files[start:start + size]
            start += size
            if not chunk:
                continue
            check_id = f"{_BUCKET_CHECK_PREFIX}{len(chunk_files)}"
            chunk_files[check_id] = chunk
            chunk_key[check_id] = bucket_key

    group_buckets: dict[int, list[str]] = {index: [] for index in bucketable}
    for index, union in bucketable.items():
        owned = set(union.files)
        for check_id, files in chunk_files.items():
            if owned.intersection(files):
                group_buckets[index].append(check_id)

    bucket_checks = [
        AcceptanceCriterion(
            id=check_id,
            text="",
            check=" ".join([*chunk_key[check_id][0], *chunk_key[check_id][1], *files]),
            mode="must_pass",
            kind="behavioral",
        )
        for check_id, files in chunk_files.items()
    ]
    plain_checks = [group.rep for index, group in enumerate(groups) if index not in bucketable]
    execution_checks = [*bucket_checks, *plain_checks]
    summaries = [_execute(execution_checks, parallel=max_parallel_checks)]
    by_id = {check.id: check for check in summaries[0].checks}

    failed_buckets = {
        check_id
        for check_id in chunk_files
        if (result := by_id.get(check_id)) is None
        or result.passed is not True
        or result.exit_code != 0
    }
    rerun_groups = sorted(
        index
        for index, check_ids in group_buckets.items()
        if any(check_id in failed_buckets for check_id in check_ids)
    )
    rerun_results: dict[str, VerificationCheckResult] = {}
    if rerun_groups:
        rerun_checks = [groups[index].rep for index in rerun_groups]
        summaries.append(_execute(rerun_checks, parallel=max_parallel_checks))
        rerun_results = {check.id: check for check in summaries[-1].checks}

    expanded: list[VerificationCheckResult] = []
    for index, group in enumerate(groups):
        if index in bucketable and index not in rerun_groups:
            for alias_id, alias_cmd in group.aliases:
                expanded.append(
                    VerificationCheckResult(
                        id=alias_id,
                        cmd=alias_cmd,
                        exit_code=0,
                        passed=True,
                        mode=group.mode,
                        kind=group.rep.kind or "",
                    )
                )
            continue
        result = (
            rerun_results.get(group.rep.id)
            if index in bucketable
            else by_id.get(group.rep.id)
        )
        if result is None:
            result = VerificationCheckResult(
                id=group.rep.id,
                cmd=(group.rep.check or "").strip(),
                exit_code=1,
                passed=False,
                mode=group.mode,
                kind=group.rep.kind or "",
                excerpt="check result missing from verification summary",
            )
        for alias_id, alias_cmd in group.aliases:
            expanded.append(result.model_copy(update={"id": alias_id, "cmd": alias_cmd}))
    return _merge_verification_summaries(summaries, expanded)


def _verify_integration(
    run: dict[str, Any],
    ledger: Ledger,
    outcome: IntegrationOutcome,
    run_dir: Path,
    *,
    max_parallel_checks: int = 4,
    parallel_hook: Callable[[Path, str, str], Any] | None = None,
    batch_mode: bool = False,
    verify_scope: Literal["auto", "full", "incremental"] = "full",
    release_lock_during_verify: bool = False,
    lock_handle: _RunLockHandle | None = None,
) -> None:
    """Run ONE authoritative integration verification pass (optionally overlapped with a review hook).

    The passing ledger row / `proof.json` / failure-marker cleanup happen only after BOTH verification
    and the optional `parallel_hook` completed without raising.  A failing hook or verification never
    leaves a passing proof behind, and a failed `proof.json` write rolls the ledger row back.
    """
    run_id = run["run_id"]
    project_root = Path(run["project_root"])
    base = run.get("base_commit")
    # Monotonic CAS fence: every proof write below must carry this generation, so a stale verifier
    # that lost the lock race can never overwrite a newer state's verification.
    verify_gen = ledger.bump_integration_verify_gen(run_id)
    assert outcome.integration_worktree is not None
    int_wt_path = Path(outcome.integration_worktree)
    contract = load_project_contract(project_root)
    tasks = ledger.list_tasks(run_id)
    merged_log_ids = {
        str(r["task_id"]) for r in ledger.list_integrations(run_id) if r.get("status") == "merged"
    }
    state_id = _integration_state_id(run_dir, int_wt_path, git=bool(base))
    outcome.verification_runs_count = 0
    verification_failure = run_dir / "integration" / "verification-failure.txt"
    proof_path = run_dir / "integration" / "proof.json"
    brief_corrupt_error: str | None = None
    try:
        integrated_writers = _integrated_write_tasks(tasks, merged_log_ids)
        _scoped_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        integrated_writers = []
        brief_corrupt_error = str(exc)
    spec_digest = (
        compute_spec_digest([brief for _, brief in integrated_writers])
        if brief_corrupt_error is None
        else "corrupt-brief"
    )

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
        outcome.verification_level = (
            "incremental" if verify_scope == "incremental" and not batch_mode else "full"
        )
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail=isolation_error,
            verification_level=outcome.verification_level, expected_gen=verify_gen,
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

    # Option A (incremental): only clean whole-file pytest `must_pass` checks may be pruned to the
    # affected subset.  Any other check (path gate, no_regression, -k/-m, non-pytest) is always kept.
    affected_plan = _select_incremental_plan(
        verify_scope=verify_scope,
        batch_mode=batch_mode,
        base=base,
        int_wt_path=int_wt_path,
        changed_files=changed_files,
    )
    incremental_possible = False
    path_gate_ids = frozenset(g.id for g in contract.verification.path_gates)
    if affected_plan is not None and affected_plan.mode == "affected":
        try:
            early_checks, _ = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files
            )
        except ValueError:
            incremental_possible = False
        else:
            _, incremental_possible = _incremental_prune(
                early_checks, affected_plan, protected_ids=path_gate_ids
            )
    incremental_active = not batch_mode and (
        verify_scope == "incremental" or (verify_scope == "auto" and incremental_possible)
    )
    actual_level = "incremental" if incremental_active else "full"
    outcome.verification_level = actual_level

    # Fail-closed prologue: a crash during checks or inside `parallel_hook` must never leave the
    # previous green proof (file or ledger row) usable for this integration state.  A failure to
    # persist EITHER invalidation marker is fatal: continuing would let a stale green proof survive.
    # Incremental verification never invalidates the `full` dual-key proof, so the release gate keeps
    # requiring a real full-suite row for this exact state.
    invalidation_errors: list[str] = []
    if actual_level == "full":
        try:
            _mark_verification_deferred(run_dir, run_id, state_id)
        except OSError as exc:
            invalidation_errors.append(f"deferred marker: {exc}")
        _remove_proof_file(proof_path)
    try:
        ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=[], detail="Integration verification in progress.",
            verification_level=actual_level, expected_gen=verify_gen,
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
    preflight_error: str | None = brief_corrupt_error or changed_files_error
    hydration_extra_env: dict[str, str] | None = None
    git_managed_files: set[str] = _hydration_manifest_copied_files(run_dir) if base else set()
    git_allowed_reparse_targets: dict[str, str] = (
        _hydration_manifest_allowed_reparse_targets(run_dir) if base else {}
    )
    git_allowed_reparse_identities: dict[str, dict[str, Any]] = (
        _hydration_manifest_allowed_reparse_identities(run_dir) if base else {}
    )
    non_git_allowed_reparse_targets: dict[str, str] = (
        {} if base else _hydration_manifest_allowed_reparse_targets(run_dir)
    )
    non_git_allowed_reparse_identities: dict[str, dict[str, Any]] = (
        {} if base else _hydration_manifest_allowed_reparse_identities(run_dir)
    )

    def _check_git_dirty(
        target_wt: Path = int_wt_path,
        *,
        isolated_copy: bool = False,
        verify_allowed_targets: Mapping[str, str] | None = None,
        verify_allowed_identities: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[str]:
        kwargs: dict[str, Any] = {}
        if git_managed_files:
            kwargs["managed_files"] = git_managed_files
        eff_targets = verify_allowed_targets if isolated_copy else git_allowed_reparse_targets
        eff_identities = (
            verify_allowed_identities if isolated_copy else git_allowed_reparse_identities
        )
        if eff_targets:
            kwargs["allowed_reparse_targets"] = eff_targets
        if eff_identities:
            kwargs["allowed_reparse_identities"] = eff_identities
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
            git_allowed_reparse_identities = {
                **_hydration_manifest_allowed_reparse_identities(run_dir),
                **{
                    clean: parsed
                    for raw_rel, raw_ident in hydration.allowed_reparse_target_identities.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and (parsed := _parse_reparse_identity(raw_ident)) is not None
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
            allowed_reparse_identities: dict[str, dict[str, Any]] = {
                **_hydration_manifest_allowed_reparse_identities(run_dir),
                **{
                    clean: parsed
                    for raw_rel, raw_ident in hydration.allowed_reparse_target_identities.items()
                    if (clean := _clean_relative_path(raw_rel).rstrip("/"))
                    and not _has_dot_git_segment(clean)
                    and (parsed := _parse_reparse_identity(raw_ident)) is not None
                },
            }
            non_git_allowed_reparse_targets = dict(allowed_reparse)
            non_git_allowed_reparse_identities = dict(allowed_reparse_identities)
            created_symlinks = _non_git_snapshot_symlinks(
                int_wt_path,
                allowed_reparse,
                allowed_reparse_identities=allowed_reparse_identities,
            )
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
                            # Incremental verification must never invalidate the full-suite proof.
                            if actual_level == "full":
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
        extra_env: dict[str, str] | None,
        *,
        verify_wt: Path = int_wt_path,
        verify_wt_initial_fp: str | None = None,
        verify_allowed_targets: Mapping[str, str] | None = None,
        verify_allowed_identities: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        nonlocal proof_effective_checks, proof_frozen_paths
        checks_dicts: list[dict[str, Any]] = []
        try:
            effective_checks, merged_frozen = _collect_integration_checks(
                integrated_writers, contract, changed_files=changed_files)
        except ValueError as exc:
            outcome.verification_passed, outcome.verification_detail = False, f"Integration check conflict: {exc}"
            return checks_dicts
        if incremental_active:
            effective_checks, _ = _incremental_prune(
                effective_checks, affected_plan, protected_ids=path_gate_ids
            )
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
        ver = _run_checks_with_speedup(
            effective_checks,
            work_dir=verify_wt,
            project_root=project_root,
            contract=contract,
            freeze_dir=freeze_dir,
            baseline_map=baseline_map,
            extra_env=extra_env,
            max_parallel_checks=max_parallel_checks,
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
            expected_head = state_id.removeprefix("git:")
            try:
                verify_head = _git_revision(verify_wt)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to verify verification worktree HEAD after checks: " + str(exc)
                )
            else:
                if verify_head != expected_head:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks moved the verification worktree HEAD "
                        f"({expected_head[:12]} -> {verify_head[:12]}); refusing to sign a proof "
                        "that differs from the verified commit."
                    )
                else:
                    dirty_after = _check_git_dirty(
                        verify_wt,
                        isolated_copy=(verify_wt != int_wt_path),
                        verify_allowed_targets=verify_allowed_targets,
                        verify_allowed_identities=verify_allowed_identities,
                    )
                    if dirty_after:
                        outcome.verification_passed = False
                        outcome.verification_detail = (
                            "Integration checks left the worktree dirty or created unexpected untracked "
                            "files; refusing to sign a proof that differs from HEAD: "
                            + "; ".join(dirty_after[:10]) + (" ..." if len(dirty_after) > 10 else "")
                        )
        elif outcome.verification_passed and not base and verify_wt != int_wt_path:
            try:
                after_fp = tree_fingerprint(verify_wt)
                after_post_drift = _non_git_manifest_postimage_drift(
                    run_dir, verify_wt, require_manifest=bool(integrated_writers)
                )
                after_links = _non_git_snapshot_symlinks(
                    verify_wt,
                    verify_allowed_targets or {},
                    allowed_reparse_identities=verify_allowed_identities,
                )
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                outcome.verification_passed = False
                outcome.verification_detail = (
                    "Unable to verify isolated non-Git verification worktree after checks: " + str(exc)
                )
            else:
                if after_links:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks added symlinks/reparse points to the isolated non-Git "
                        "verification worktree; refusing to sign the proof: "
                        + ", ".join(after_links[:10]) + (" ..." if len(after_links) > 10 else "")
                    )
                elif after_post_drift:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks mutated manifest-listed files in the isolated non-Git "
                        "verification worktree; refusing to sign the proof: "
                        + ", ".join(after_post_drift[:10]) + (" ..." if len(after_post_drift) > 10 else "")
                    )
                elif verify_wt_initial_fp is None or after_fp != verify_wt_initial_fp:
                    outcome.verification_passed = False
                    outcome.verification_detail = (
                        "Integration checks modified source files in the isolated non-Git verification "
                        f"worktree ({verify_wt_initial_fp} -> {after_fp}); refusing to sign the proof."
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
        verify_allowed_reparse_targets: dict[str, str] = {}
        verify_allowed_reparse_identities: dict[str, dict[str, Any]] = {}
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
                    else non_git_allowed_reparse_targets
                ),
                allowed_reparse_identities=(
                    git_allowed_reparse_identities
                    if base
                    else non_git_allowed_reparse_identities
                ),
                contract=contract,
                verify_allowed_reparse_targets=verify_allowed_reparse_targets,
                verify_allowed_reparse_identities=verify_allowed_reparse_identities,
            )
            if parallel_hook is not None or release_lock_during_verify
            else nullcontext(int_wt_path)
        )
        try:
            with verify_cm as verify_wt:
                verify_wt_initial_fp: str | None = None
                verify_wt_init_error: str | None = None
                if not base and verify_wt != int_wt_path:
                    init_post_drift = _non_git_manifest_postimage_drift(
                        run_dir, verify_wt, require_manifest=bool(integrated_writers)
                    )
                    init_links = _non_git_snapshot_symlinks(
                        verify_wt,
                        verify_allowed_reparse_targets,
                        allowed_reparse_identities=verify_allowed_reparse_identities,
                    )
                    if init_links:
                        verify_wt_init_error = (
                            "Isolated non-Git verification worktree contained unexpected links before checks: "
                            + ", ".join(init_links[:10])
                        )
                    elif init_post_drift:
                        verify_wt_init_error = (
                            "Isolated non-Git verification worktree failed manifest postimage check before checks: "
                            + ", ".join(init_post_drift[:10])
                        )
                    else:
                        verify_wt_initial_fp = tree_fingerprint(verify_wt)
                verify_extra_env = (
                    _remap_env_for_verify_worktree(
                        hydration_extra_env, int_wt=int_wt_path, verify_wt=verify_wt
                    )
                    if verify_wt != int_wt_path
                    else hydration_extra_env
                )
                if parallel_hook is not None:
                    def _run_hook() -> None:
                        nonlocal hook_error
                        try:
                            parallel_hook(int_wt_path, state_id, spec_digest)
                        except BaseException as exc:
                            hook_error = exc

                    hook_thread = Thread(target=_run_hook, name="oh-bros-integration-hook", daemon=True)
                    hook_thread.start()
                released_lock = False
                try:
                    if verify_wt_init_error is not None:
                        outcome.verification_passed = False
                        outcome.verification_detail = verify_wt_init_error
                    else:
                        if (
                            release_lock_during_verify
                            and lock_handle is not None
                            and verify_wt != int_wt_path
                        ):
                            # Drop the workspace lock only while checks run against the ISOLATED copy;
                            # `finally` reacquires it BEFORE any proof/ledger write.
                            lock_handle.release()
                            released_lock = True
                        checks_dicts = _attempt_verification(
                            verify_extra_env,
                            verify_wt=verify_wt,
                            verify_wt_initial_fp=verify_wt_initial_fp,
                            verify_allowed_targets=verify_allowed_reparse_targets,
                            verify_allowed_identities=verify_allowed_reparse_identities,
                        )
                finally:
                    try:
                        if hook_thread is not None:
                            hook_thread.join(timeout=timeout)
                            if hook_thread.is_alive() and hook_error is None:
                                hook_error = TimeoutError(
                                    f"parallel_hook did not finish within {timeout:.1f}s"
                                )
                    finally:
                        # Unconditionally reacquire BEFORE the outer `except BaseException` can write
                        # a fail-closed ledger row/marker, even when `join()` itself raises.
                        if released_lock and lock_handle is not None:
                            lock_handle.reacquire()
                            released_lock = False
        except BaseException as exc:  # verification must still persist a fail-closed marker, then re-raise
            verification_error = exc
            outcome.verification_passed = False
            outcome.verification_detail = f"Integration verification raised: {exc}"

    # Generation/state CAS: only commit when the workspace lock was reacquired over the SAME state and
    # no newer verifier bumped `integration_verify_gen` while our checks ran.  A stale verifier must not
    # resurrect a green proof (file or ledger row) for a superseded integration state.
    stale = False
    if release_lock_during_verify and lock_handle is not None:
        try:
            current_state = _integration_state_id(run_dir, int_wt_path, git=bool(base))
            current_gen = ledger.get_integration_verify_gen(run_id)
        except (OSError, RuntimeError, ValueError, KeyError, sqlite3.Error, subprocess.TimeoutExpired):
            stale = True
        else:
            stale = current_state != state_id or current_gen != verify_gen

    if verification_error is not None or hook_error is not None:
        detail = outcome.verification_detail or "Integration verification failed"
        if verification_error is not None:
            detail = f"Integration verification raised: {verification_error}"
        elif hook_error is not None:
            detail = f"Integration parallel hook failed: {hook_error}"
        outcome.verification_passed = False
        outcome.verification_detail = detail
        committed = False
        if not stale:
            try:
                committed = ledger.record_integration_verification(
                    run_id, integration_state_id=state_id, spec_digest=spec_digest,
                    passed=False, checks=checks_dicts, detail=detail,
                    verification_level=actual_level, expected_gen=verify_gen,
                )
            except (sqlite3.Error, KeyError, OSError, ValueError):
                committed = False
        # A stale verifier must leave the newer generation's proof and failure marker untouched.
        if not stale and committed and _integration_dir_reparse_error(run_dir) is None:
            try:
                write_text_atomic(verification_failure, f"{detail}\nintegration_state: {state_id}\n")
            except OSError:
                pass
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
        if verification_error is not None:
            raise verification_error
        assert hook_error is not None
        raise hook_error

    if stale:
        # Nothing below may write `proof.json` or any marker: a newer verifier owns this generation.
        outcome.verification_passed = False
        outcome.verification_detail = "stale_verification_gen_superseded"
        return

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
                    allowed_reparse_identities=_hydration_manifest_allowed_reparse_identities(run_dir),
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
        if actual_level == "full":
            _write_readonly_proof(proof_path, {
                "run_id": run_id, "integration_state_id": state_id, "spec_digest": spec_digest,
                "effective_spec_digest": effective_spec_digest,
                "frozen_paths": list(proof_frozen_paths), "verification_level": "full",
                "passed": True, "checks": checks_dicts, "detail": outcome.verification_detail,
                "verify_gen": verify_gen,
            })
        try:
            committed = ledger.record_integration_verification(
                run_id, integration_state_id=state_id, spec_digest=spec_digest,
                passed=True, checks=checks_dicts, detail=outcome.verification_detail,
                verification_level=actual_level, expected_gen=verify_gen,
            )
        except BaseException:
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
            raise
        if not committed:
            # Only remove OUR proof bytes: a newer verifier may already have replaced them.
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)
            outcome.verification_passed = False
            outcome.verification_detail = "stale_verification_gen_superseded"
            return
        outcome.verification_level = actual_level
        if actual_level == "incremental" and not outcome.verification_detail:
            outcome.verification_detail = (
                "Incremental verification passed (affected tests + path_gates); full verification "
                "required before review_target='integration' or apply."
            )
        if actual_level == "full":
            verification_failure.unlink(missing_ok=True)
            _clear_verification_deferred(run_dir)
    else:
        committed = ledger.record_integration_verification(
            run_id, integration_state_id=state_id, spec_digest=spec_digest,
            passed=False, checks=checks_dicts, detail=outcome.verification_detail,
            verification_level=actual_level, expected_gen=verify_gen,
        )
        if committed and _integration_dir_reparse_error(run_dir) is None:
            write_text_atomic(verification_failure, f"{outcome.verification_detail}\nintegration_state: {state_id}\n")
            if actual_level == "full":
                _remove_own_proof_file(proof_path, verify_gen)



def _integrated_write_tasks(
    tasks: list[dict[str, Any]],
    merged_log_ids: set[str] | None = None,
) -> list[tuple[dict[str, Any], TaskBrief]]:
    out: list[tuple[dict[str, Any], TaskBrief]] = []
    logged = merged_log_ids or set()
    for task in tasks:
        tid = str(task.get("task_id") or "")
        if not (task.get("integrated") or tid in logged):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception as exc:
            raise ValueError(f"Task {tid} has unreadable/corrupt brief_json") from exc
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
        return sorted({os.fsdecode(name) for name in raw.split(b"\0") if name})
    manifest = run_dir / "integration" / "manifest.json"
    if manifest.is_file():
        try:
            parsed = json.loads(manifest.read_text(encoding="utf-8"))
            files = parsed.get("files") if isinstance(parsed, dict) else None
            if not isinstance(files, dict):
                raise ValueError("integration manifest has no 'files' map")
            return sorted(
                str(k).replace("\\", "/") if sys.platform == "win32" else str(k) for k in files
            )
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
            rel = os.fsdecode(rel_b)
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
                integration_worktree,
                _hydration_manifest_allowed_reparse_targets(run_dir),
                allowed_reparse_identities=_hydration_manifest_allowed_reparse_identities(run_dir),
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
    review_completed = (*completed, TaskState.FINDINGS_LOGGED.value)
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
        elif (str(t.get("state")) in review_completed and str(t.get("role")) == TaskRole.VERIFY_REVIEW.value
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
        tid = str(task.get("task_id") or "")
        if not (task.get("integrated") or task.get("state") == TaskState.ACCEPTED.value
                or tid in merged_log_ids):
            continue
        try:
            brief = TaskBrief.model_validate_json(task["brief_json"])
        except Exception as exc:
            raise ValueError(f"Task {tid} has unreadable/corrupt brief_json") from exc
        if brief.access == AccessMode.WRITE:
            out.append((task, brief))
    return out


_MAX_NON_GIT_MANIFEST_BYTES = 16 * 1024 * 1024


def _read_non_git_manifest_pinned(
    run_dir: Path,
) -> tuple[str | None, dict[str, dict[str, Any]] | None, str | None]:
    """Read `integration/manifest.json` once (bounded, non-symlink) and return `(sha256, files_copy, err)`."""
    dir_err = _integration_dir_reparse_error(run_dir)
    if dir_err is not None:
        return None, None, dir_err
    manifest = run_dir / "integration" / "manifest.json"
    try:
        if is_reparse_or_symlink(manifest):
            return None, None, f"Integration manifest {manifest} is a symlink or reparse point."
    except OSError as exc:
        return None, None, f"Unable to inspect integration manifest: {exc}"
    if not manifest.is_file():
        return None, None, None
    try:
        st = os.lstat(manifest)
        if not stat.S_ISREG(st.st_mode):
            return None, None, f"Integration manifest {manifest} is not a regular file."
        if st.st_size > _MAX_NON_GIT_MANIFEST_BYTES:
            return None, None, f"Integration manifest exceeds max size ({st.st_size} bytes)."
        raw = manifest.read_bytes()
        if len(raw) > _MAX_NON_GIT_MANIFEST_BYTES:
            return None, None, f"Integration manifest exceeds max size ({len(raw)} bytes)."
        digest = hashlib.sha256(raw).hexdigest()
        data = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError) as exc:
        return None, None, f"Unable to parse integration manifest: {exc}"
    if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
        return None, None, "Integration manifest is missing a valid 'files' mapping."
    pinned_files: dict[str, dict[str, Any]] = {}
    for rel, info in data["files"].items():
        if not isinstance(rel, str) or not isinstance(info, dict):
            return None, None, f"Integration manifest has malformed entry for {rel!r}."
        if "baseline_sha256" not in info or "new_sha256" not in info:
            return None, None, f"Integration manifest entry for {rel!r} lacks SHA-256 fields."
        pinned_files[rel] = dict(info)
    return digest, pinned_files, None


def _evaluate_release_gate(run: dict[str, Any], run_dir: Path, ledger: Ledger) -> dict[str, Any]:
    """Compute current verification proof, active failures, and independent review status for a run."""
    run_id, project_root = run["run_id"], Path(run["project_root"])
    contract = load_project_contract(project_root)
    list_adjudications = getattr(ledger, "list_finding_adjudications", None)
    adjudications = list_adjudications(run_id) if callable(list_adjudications) else []
    current_policy_digest = compute_review_policy_digest(contract, adjudications)
    current_contract_sha = compute_contract_sha256(project_root) or "none"
    tasks = ledger.list_tasks(run_id)
    merged_log_ids = {str(r["task_id"]) for r in ledger.list_integrations(run_id) if r.get("status") == "merged"}
    active_failures: list[str] = []
    corrupt_brief_error: str | None = None
    try:
        integrated_writers = _integrated_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        integrated_writers = []
        corrupt_brief_error = f"corrupt_brief_json:{exc}"
        active_failures.append(corrupt_brief_error)
    try:
        scoped_writers = _scoped_write_tasks(tasks, merged_log_ids)
    except ValueError as exc:
        scoped_writers = []
        msg = f"corrupt_brief_json:{exc}"
        corrupt_brief_error = corrupt_brief_error or msg
        if msg not in active_failures:
            active_failures.append(msg)
    spec_digest = compute_spec_digest([brief for _, brief in integrated_writers])
    base, int_wt_str = run.get("base_commit"), run.get("integration_worktree")
    int_wt = Path(int_wt_str) if int_wt_str and Path(int_wt_str).is_dir() else None
    approved_manifest_sha256: str | None = None
    approved_manifest_files: dict[str, dict[str, Any]] | None = None
    manifest_pin_error: str | None = None
    if not base:
        approved_manifest_sha256, approved_manifest_files, manifest_pin_error = (
            _read_non_git_manifest_pinned(run_dir)
        )
        if manifest_pin_error is not None:
            active_failures.append(f"manifest_error:{manifest_pin_error}")
    state_id = _integration_state_id(run_dir, int_wt, git=bool(base)) if int_wt is not None else None
    if (
        not base
        and state_id is not None
        and state_id.startswith("manifest-sha256:")
        and manifest_pin_error is None
    ):
        expected_prefix = f"manifest-sha256:{approved_manifest_sha256 or 'missing'}:"
        if not state_id.startswith(expected_prefix):
            manifest_pin_error = "Integration manifest changed during release gate evaluation."
            active_failures.append("manifest_error:changed_during_gate")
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
    proof_row = (
        ledger.get_integration_verification(
            run_id,
            integration_state_id=state_id,
            spec_digest=spec_digest,
            verification_level="full",
        )
        if state_id is not None
        else None
    )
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
    if changed_files_error is not None or corrupt_brief_error is not None or manifest_pin_error is not None:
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
                    if proof_doc.get("verification_level", "full") != "full":
                        # An incremental proof document can never satisfy the full-suite release gate.
                        proof_ok = False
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
    # `carry_diff` reroutes preserve the historical authors: every known family source must count as a
    # primary author so an inherited-family reviewer can never satisfy independence.
    author_family_set = {
        str(t.get("family") or "").strip().casefold()
        for t, _ in scoped_writers
        if str(t.get("family") or "").strip()
    }
    for task_row, _ in scoped_writers:
        author_family_set.update(extract_task_author_families(task_row))
    author_families = sorted(author_family_set)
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
            if str(t.get("state")) not in (
                TaskState.SUCCEEDED.value,
                TaskState.ACCEPTED.value,
                TaskState.FINDINGS_LOGGED.value,
            ):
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
            if not isinstance(obs, dict):
                continue
            obs_contract_sha = str(obs.get("contract_sha256") or "")
            if (
                obs.get("review_target") != "integration"
                or obs.get("integration_state_id") != state_id
                or obs.get("spec_digest") != spec_digest
                or str(obs.get("review_policy_digest") or "") != current_policy_digest
                or (obs_contract_sha and obs_contract_sha != current_contract_sha)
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
        "review_policy_digest": current_policy_digest,
        "contract_sha256": current_contract_sha,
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
        "approved_manifest_sha256": approved_manifest_sha256,
        "approved_manifest_files": approved_manifest_files,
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


def _apply_git(
    run: dict[str, Any],
    run_dir: Path,
    mode: str,
    ledger: Ledger,
    *,
    expected_tip: str | None = None,
) -> dict[str, Any]:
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
    if expected_tip is not None:
        if not _is_valid_git_hex_sha(expected_tip):
            raise ValueError(f"Invalid gate-approved integration commit SHA: {expected_tip!r}")
        if tip.lower() != expected_tip.lower():
            raise ValueError(
                f"Integration branch {branch} moved after release gate evaluation "
                f"({expected_tip[:12]} -> {tip[:12]}); refusing to apply unverified commit."
            )
    approved_tip = expected_tip or tip
    _git(worktree, "merge-base", "--is-ancestor", base, approved_tip)
    _write_git_diff(worktree, patch, base, approved_tip)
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
                       and previous.get("tip", previous.get("applied_commit")) == approved_tip)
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

    target = approved_tip
    if current != base:
        # HEAD moved since dispatch: prove a clean 3-way result and no dirty/untracked collisions BEFORE any write.
        _check_git_overlap(project, base, approved_tip)
        tree, conflicts = _merge_tree(project, base, current, approved_tip)
        if conflicts:
            raise _FileConflict(conflicts)
        target = _git(project, "-c", "user.name=Oh-Bros Hub", "-c", "user.email=oh-bros@local",
                      "commit-tree", tree, "-p", current, "-p", approved_tip,
                      "-m", f"oh-bros: apply run {run['run_id']} ({branch})").decode("ascii").strip()
    _check_git_overlap(project, current, target)
    if _git_revision(worktree).lower() != approved_tip.lower():
        raise ValueError(
            f"Integration branch {branch} moved before apply merge "
            f"(expected {approved_tip[:12]}); refusing to merge unverified commit."
        )
    pre_merge_ref = _branch_ref(project)
    pre_merge_head = _git_revision(project)
    if pre_merge_ref != branch_ref or pre_merge_head != current:
        raise ValueError(
            f"Main repository branch or HEAD changed before apply merge "
            f"({branch_ref}@{current[:12]} -> {pre_merge_ref}@{pre_merge_head[:12]}); refusing to merge."
        )
    write_text_atomic(receipt, json.dumps({"branch_ref": branch_ref, "applied_commit": target,
                                           "pre_apply_head": current, "tip": approved_tip}))
    ledger.set_run_applied(run["run_id"], applied_state="applying", rollback_ref=current)
    try:
        if _branch_ref(project) != branch_ref or _git_revision(project) != current:
            raise ValueError(
                f"Main repository branch or HEAD switched immediately before git merge "
                f"(expected {branch_ref}@{current[:12]}); refusing to merge."
            )
        _git(project, "merge", "--ff-only", "--no-autostash", "--no-overwrite-ignore", target)
    except (RuntimeError, ValueError, subprocess.TimeoutExpired):
        try:
            if _branch_ref(project) == branch_ref and _git_revision(project) == current:
                ledger.set_run_applied(
                    run["run_id"],
                    applied_state=run["applied_state"],
                    rollback_ref=run.get("rollback_ref"),
                )
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            pass
        raise
    post_ref = _branch_ref(project)
    post_head = _git_revision(project)
    target_ref_commit = (
        _git(project, "rev-parse", "--verify", f"{branch_ref}^{{commit}}")
        .decode("ascii")
        .strip()
    )
    if post_ref != branch_ref or post_head != target or target_ref_commit != target:
        raise ValueError(
            f"Main repository branch or HEAD mismatch after apply merge "
            f"(expected {branch_ref}@{target[:12]}, got {post_ref}@{post_head[:12]} / "
            f"{branch_ref}@{target_ref_commit[:12]}); refusing to mark applied."
        )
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


def _apply_snapshot(
    run: dict[str, Any],
    run_dir: Path,
    mode: str,
    ledger: Ledger,
    *,
    approved_manifest_sha256: str | None = None,
    approved_manifest_files: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    directory = run_dir / "integration"
    manifest = directory / "manifest.json"
    snapshot = directory / "snapshot"
    project = Path(run["project_root"])
    dir_err = _non_git_integration_target_error(run_dir)
    if dir_err is not None:
        raise ValueError(dir_err)
    if is_reparse_or_symlink(manifest):
        raise ValueError(f"Integration manifest {manifest} is a symlink or reparse point; refusing to apply.")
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
    if approved_manifest_sha256 is not None or approved_manifest_files is not None:
        if approved_manifest_sha256 is None or approved_manifest_files is None:
            raise ValueError("Incomplete gate-approved manifest pin for non-Git apply.")
        current_manifest_sha = _sha256(manifest)
        if current_manifest_sha != approved_manifest_sha256:
            raise ValueError(
                f"Integration manifest changed after release gate evaluation "
                f"({approved_manifest_sha256[:12]} -> {(current_manifest_sha or 'missing')[:12]}); "
                "refusing to apply."
            )
        files: dict[str, dict[str, Any]] = {
            rel: dict(info) for rel, info in approved_manifest_files.items()
        }
    else:
        files = json.loads(manifest.read_text("utf-8"))["files"]
    changes = {rel: (info["baseline_sha256"], info["new_sha256"]) for rel, info in files.items()}
    for rel, (_, expected_after) in changes.items():
        if _sha256(_file_path(snapshot, rel)) != expected_after:
            raise _FileConflict([f"{rel} (source differs from pinned manifest SHA-256)"])
    # Non-Git apply must also refuse a main workspace whose unlisted dependency/baseline files
    # drifted after the snapshot was verified, even though only manifest-listed files are written.
    unlisted_drift = _non_git_apply_unlisted_drift(run_dir, project, set(files))
    if unlisted_drift:
        raise ValueError(
            "Main workspace unlisted dependency drift since baseline: "
            + ", ".join(unlisted_drift[:10])
            + (" ..." if len(unlisted_drift) > 10 else "")
        )
    if approved_manifest_sha256 is not None and _sha256(manifest) != approved_manifest_sha256:
        raise ValueError(
            "Integration manifest changed before writing snapshot to main; refusing to apply."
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


def _mark_applied_error(
    run_id: str, error: str, message: str, **extra: Any
) -> dict[str, Any]:
    return {"ok": False, "error": error, "run_id": run_id, "message": message, **extra}


def _mark_run_applied(
    run: dict[str, Any], ledger: Ledger, *, override_reason: str
) -> dict[str, Any]:
    """Reconcile an already manually merged run without touching the main working tree."""
    run_id = str(run["run_id"])
    applied_state = str(run.get("applied_state") or "")
    if applied_state in ("applying", "rolling_back"):
        # Never clobber the live `rollback_ref` of an in-flight/interrupted apply or rollback.
        return {
            "ok": False,
            "error": "apply_or_rollback_in_progress",
            "applied_state": applied_state,
            "message": (
                f"Run is in '{applied_state}'; finish or recover the in-flight apply/rollback "
                "before marking it applied."
            ),
        }
    if applied_state == "applied":
        return {"ok": True, "mode": "mark_applied", "run_id": run_id,
                "applied_state": "applied", "already_applied": True}

    base_commit = run.get("base_commit")
    if base_commit:
        branch = run.get("integration_branch")
        if not branch:
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied", "Run has no integration branch with integrated work."
            )
        project = Path(run["project_root"])
        branch_ref = str(branch)
        if not branch_ref.startswith("refs/"):
            branch_ref = f"refs/heads/{branch_ref}"
        try:
            tip_sha = _git_revision(project, f"{branch_ref}^{{commit}}")
        except (RuntimeError, subprocess.TimeoutExpired):
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied",
                f"Integration branch {branch!r} does not resolve to a commit.",
            )
        merged = [row for row in ledger.list_integrations(run_id) if row.get("status") == "merged"]
        if not merged and tip_sha.lower() == str(base_commit).lower():
            return _mark_applied_error(
                run_id, "nothing_to_mark_applied",
                "Integration branch tip equals the base commit and no task was merged.",
            )

        head_sha = _git_revision(project)
        try:
            _git(project, "merge-base", "--is-ancestor", tip_sha, head_sha)
            ancestor_verified = True
        except (RuntimeError, subprocess.TimeoutExpired):
            ancestor_verified = False

        if ancestor_verified:
            ledger.set_run_applied(run_id, applied_state="applied", rollback_ref=f"manual:{head_sha}")
            return {"ok": True, "mode": "mark_applied", "run_id": run_id, "applied_state": "applied",
                    "head_commit": head_sha, "integration_tip": tip_sha, "ancestor_verified": True}
        if not override_reason:
            return {
                "ok": False, "error": "integration_not_merged_in_head",
                "head_commit": head_sha, "integration_tip": tip_sha,
                "message": (
                    "Integration branch tip is not an ancestor of main HEAD; merge it first or pass "
                    "--override-reason for squash/cherry-pick merges."
                ),
            }
        ledger.record_apply_override(
            run_id, reason=override_reason,
            detail=f"mark_applied:not_ancestor tip={tip_sha} head={head_sha}",
        )
        ledger.set_run_applied(run_id, applied_state="applied", rollback_ref=f"manual-override:{head_sha}")
        return {"ok": True, "mode": "mark_applied", "run_id": run_id, "applied_state": "applied",
                "head_commit": head_sha, "integration_tip": tip_sha, "ancestor_verified": False,
                "override_reason": override_reason}

    if not override_reason:
        return _mark_applied_error(
            run_id, "override_reason_required",
            "Non-Git snapshots cannot be verified with Git ancestry; pass --override-reason to "
            "confirm the changes were applied manually.",
        )
    ledger.record_apply_override(run_id, reason=override_reason, detail="mark_applied:non_git")
    ledger.set_run_applied(run_id, applied_state="applied", rollback_ref="manual:non_git")
    return {"ok": True, "mode": "mark_applied", "run_id": run_id, "applied_state": "applied",
            "ancestor_verified": False, "override_reason": override_reason}


def apply_run_to_main(
    run_id: str,
    *,
    mode: str = "branch",
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
    override_reason: str = "",
    mark_applied: bool = False,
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
            if mark_applied:
                try:
                    return _mark_run_applied(run, ledger, override_reason=override)
                except (
                    KeyError,
                    OSError,
                    RuntimeError,
                    ValueError,
                    sqlite3.Error,
                    subprocess.TimeoutExpired,
                ) as exc:
                    return {"ok": False, "error": f"Failed to mark run applied: {exc}"}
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
                                    "1 independent passing review family."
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
                if run.get("base_commit"):
                    expected_tip: str | None = None
                    if (
                        mode == "apply"
                        and gate is not None
                        and str(gate.get("state_id") or "").startswith("git:")
                    ):
                        expected_tip = str(gate["state_id"]).removeprefix("git:").strip()
                    result = _apply_git(run, run_dir, mode, ledger, expected_tip=expected_tip)
                else:
                    approved_manifest_sha256: str | None = None
                    approved_manifest_files: dict[str, dict[str, Any]] | None = None
                    if mode == "apply" and gate is not None and (
                        "approved_manifest_sha256" in gate or "approved_manifest_files" in gate
                    ):
                        raw_sha = gate.get("approved_manifest_sha256")
                        raw_files = gate.get("approved_manifest_files")
                        if not isinstance(raw_sha, str) or not isinstance(raw_files, dict):
                            raise ValueError(
                                "Release gate did not approve a pinned non-Git integration manifest."
                            )
                        approved_manifest_sha256 = raw_sha
                        approved_manifest_files = raw_files
                    result = _apply_snapshot(
                        run,
                        run_dir,
                        mode,
                        ledger,
                        approved_manifest_sha256=approved_manifest_sha256,
                        approved_manifest_files=approved_manifest_files,
                    )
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
