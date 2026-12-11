"""P0-3 C2: scoped frozen-check replay for cited review criteria.

Reviewers may cite acceptance-criterion IDs, but the host never executes reviewer-supplied argv.
Replay resolves each cited ID against a host-approved catalog (project contract + stored task
acceptance criteria) and runs ONLY those commands, bound to the exact reviewed state
``(state_id, spec_digest, diff_sha256)`` read from the blind-review pack metadata.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from pydantic import ValidationError

from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ParsedFinding,
    ReviewReplayReceipt,
    TaskBrief,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.baseline import (
    TIMEOUT_EXIT_CODE,
    capture_tree_state,
    is_launch_failure,
    restore_tree_state,
    run_trusted_check_command,
)
from oh_bros.quality.blind_review import (
    compute_contract_sha256,
    compute_live_workspace_diff_sha256,
    compute_patch_diff_sha256,
    compute_spec_digest,
)
from oh_bros.quality.review_orchestrator import extract_cited_criterion_ids
from oh_bros.quality.verifier import _replay_env, resolve_freeze_dir, verify_with_frozen_overlay
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import _run_git, is_reparse_or_symlink
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract
from oh_bros.workspace.scope_lock import scopes_overlap

_REPLAY_TIMEOUT_S = 120.0
_MAX_APPROVED_PASS_CHECKS = 5
_READ_TOOL_NAMES = frozenset(
    {"read", "read_file", "view_file", "view_file_outline", "view_code_item", "get_file_content"}
)
_READ_PATH_KEYS = ("file_path", "path", "Path", "AbsolutePath", "target_file")
_TOOL_ARG_KEYS = ("input", "args", "arguments", "rawInput", "raw_input", "parameters")
_ACP_TOOL_TYPES = frozenset({"tool_call", "tool_call_update"})
_EXPLICIT_NON_READ_KINDS = frozenset({"execute", "edit", "write", "delete", "bash", "shell"})
_READ_TITLE_PREFIXES = ("read ", "view ")
_UNKNOWN_CRITERION_EXCERPT = "criterion_id not in approved frozen catalog"
_STALE_PREFIX = "stale review target binding"
_FROZEN_SNAPSHOT_MISSING_EXCERPT = "frozen-test snapshot missing or unreadable"
_BINDING_CRITERION_ID = "workspace_diff:binding"
# Directories never copied into the isolated `workspace_diff` replay tree (build/cache state that is
# not reviewed source and would only slow the copy or expose writable environment state).
_ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD = frozenset(
    name.casefold()
    for name in (
        ".git",
        ".venv",
        "node_modules",
        "__pycache__",
        ".pytest_cache",
        ".mypy_cache",
        ".ruff_cache",
        ".tox",
        ".nox",
    )
)
# Git commit SHAs are 40 (SHA-1) or 64 (SHA-256) hex chars; short refs may be as short as 7.
_GIT_STATE_RE = re.compile(r"^[0-9a-fA-F]{7,64}$")


def parse_approved_checks(review_meta: Mapping[str, str]) -> dict[str, str] | None:
    """Decode the pack-pinned `approved_checks` catalog; `None` means absent (legacy pack)."""
    if "approved_checks" not in review_meta:
        return None
    raw = review_meta.get("approved_checks")
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(decoded, Mapping):
        return {}
    out: dict[str, str] = {}
    for key, value in decoded.items():
        if not isinstance(key, str) or not isinstance(value, str):
            continue
        criterion_id = key.strip()
        cmd = value.strip()
        if criterion_id and cmd:
            out[criterion_id] = cmd
    return out


def parse_pack_file_list(review_meta: Mapping[str, str], key: str) -> list[str] | None:
    """Decode one JSON file-list metadata field; `None` means the key is absent (legacy pack)."""
    if key not in review_meta:
        return None
    raw = review_meta.get(key)
    try:
        decoded = json.loads(raw) if isinstance(raw, str) else raw
    except (TypeError, ValueError, RecursionError):
        return []
    if not isinstance(decoded, list):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in decoded:
        if not isinstance(item, str):
            continue
        value = item.strip()
        if value and value not in seen:
            seen.add(value)
            out.append(value)
    return out


def _normalize_read_path(raw: str) -> str:
    text = raw.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text


def _tool_name(node: Mapping[str, Any]) -> str:
    for key in ("name", "tool", "tool_name", "toolName"):
        value = node.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _path_from_args(args: Mapping[str, Any]) -> str | None:
    for key in _READ_PATH_KEYS:
        value = args.get(key)
        if isinstance(value, str) and value.strip():
            return value
    folded = {str(key).casefold(): key for key in args}
    for key in _READ_PATH_KEYS:
        actual = folded.get(key.casefold())
        if actual is None:
            continue
        value = args.get(actual)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _coerce_args(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        return value
    if isinstance(value, str) and value.strip().startswith("{"):
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError, RecursionError):
            return None
        if isinstance(decoded, Mapping):
            return decoded
    return None


def _node_args(node: Mapping[str, Any]) -> Mapping[str, Any] | None:
    for key in _TOOL_ARG_KEYS:
        args = _coerce_args(node.get(key))
        if args is not None:
            return args
    return None


def _collect_read_paths(node: Any, out: list[str], seen: set[str], depth: int = 0) -> None:
    """Walk one decoded event, collecting host-observed read paths from common CLI schemas."""
    if depth > 8:
        return
    if isinstance(node, list):
        for item in node:
            _collect_read_paths(item, out, seen, depth + 1)
        return
    if not isinstance(node, Mapping):
        return
    kind_low = str(node.get("kind") or "").strip().lower()
    title_low = str(node.get("title") or "").strip().lower()
    session_update = str(node.get("sessionUpdate") or "").strip().lower()
    is_explicit_non_read = kind_low in _EXPLICIT_NON_READ_KINDS
    is_read_tool = (not is_explicit_non_read) and (
        kind_low == "read"
        or _tool_name(node).casefold() in _READ_TOOL_NAMES
        or (session_update in _ACP_TOOL_TYPES and title_low.startswith(_READ_TITLE_PREFIXES))
    )

    def add(raw: Any) -> None:
        if not isinstance(raw, str):
            return
        normalized = _normalize_read_path(raw)
        if normalized and normalized not in seen:
            seen.add(normalized)
            out.append(normalized)

    # Read receipts are extracted ONLY from confirmed read tools. Execute/edit/write/delete tools
    # never leak their `locations`/`rawInput` paths into review coverage evidence.
    if is_read_tool:
        locations = node.get("locations")
        if isinstance(locations, list):
            for location in locations:
                if isinstance(location, Mapping):
                    add(location.get("path"))
        for key in ("rawInput", "raw_input"):
            args = _coerce_args(node.get(key))
            if args is not None:
                add(_path_from_args(args))
        args = _node_args(node)
        if args is not None:
            add(_path_from_args(args))
    for value in node.values():
        if isinstance(value, (Mapping, list)):
            _collect_read_paths(value, out, seen, depth + 1)


def extract_cli_read_files(events_path: Path | None) -> list[str]:
    """Extract host-observed file-read paths from an external CLI worker's `events.ndjson`.

    Missing files, symlinked/reparse-point logs, and malformed JSON lines are ignored. Paths are
    POSIX-normalized and deduplicated in first-seen order.
    """
    if events_path is None:
        return []
    path = Path(events_path)
    try:
        if is_reparse_or_symlink(path) or not path.is_file():
            return []
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except (OSError, ValueError):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for line in lines:
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except (TypeError, ValueError, RecursionError):
            continue
        _collect_read_paths(event, out, seen)
    return out


def _observed_mapping(task_row: Mapping[str, Any]) -> Mapping[str, Any]:
    raw = task_row.get("result_json")
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(decoded, Mapping):
        return {}
    observed = decoded.get("observed")
    return observed if isinstance(observed, Mapping) else {}


def _observed_field(task_row: Mapping[str, Any], field_name: str) -> str:
    value = _observed_mapping(task_row).get(field_name)
    return value.strip() if isinstance(value, str) else ""


def _brief_or_none(task_row: Mapping[str, Any]) -> TaskBrief | None:
    raw = task_row.get("brief_json")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return TaskBrief.model_validate_json(raw)
    except (ValidationError, TypeError, ValueError):
        return None


def _integrated_write_briefs(tasks: Sequence[Mapping[str, Any]]) -> list[TaskBrief]:
    briefs: list[TaskBrief] = []
    for task in tasks:
        if not task.get("integrated"):
            continue
        brief = _brief_or_none(task)
        if brief is not None and brief.access == AccessMode.WRITE:
            briefs.append(brief)
    return briefs


def _strip_git_prefix(value: str) -> str:
    text = value.strip()
    return text[4:] if text[:4].lower() == "git:" else text


def _is_git_state(state: str) -> bool:
    """True when a review's `integration_state_id` names a Git commit (or `git:<sha>`).

    Non-Git integration trees bind a `manifest-sha256:...` state instead; their replay must not
    consult Git `HEAD` at all.
    """
    text = state.strip()
    if text.lower().startswith("git:"):
        return True
    return bool(_GIT_STATE_RE.fullmatch(_strip_git_prefix(text)))


def _resolve_integration_tip(
    run_row: Mapping[str, Any], project_root: Path, ledger: Ledger, run_id: str
) -> str:
    branch = str(run_row.get("integration_branch") or "").strip()
    if branch.startswith("refs/heads/"):
        branch = branch[len("refs/heads/") :]
    if branch:
        try:
            result = _run_git(
                project_root, ["rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}"]
            )
        except (OSError, subprocess.SubprocessError):
            result = None
        if result is not None and result.returncode == 0 and result.stdout.strip():
            return result.stdout.strip().splitlines()[0].strip()
    try:
        return str(ledger.get_latest_integrated_commit(run_id, []) or "").strip()
    except (sqlite3.Error, OSError, ValueError):
        return ""


def _task_target_files(
    target_row: Mapping[str, Any], meta_target_files: list[str] | None
) -> list[str]:
    """`target_diff_files` from the pack, or the observed inventory for legacy packs."""
    if meta_target_files is not None:
        return meta_target_files
    observed = _observed_mapping(target_row)
    inventory: list[str] = []
    for key in ("diff_files", "untracked_files"):
        value = observed.get(key)
        if isinstance(value, list):
            inventory.extend(item for item in value if isinstance(item, str))
    return sorted({_normalize_read_path(item) for item in inventory if item.strip()})


def _canonical_patch_diff_sha256(
    target_row: Mapping[str, Any],
    target_brief: TaskBrief,
    meta_target_files: list[str] | None,
    *,
    review_paths: list[str] | None = None,
) -> str:
    """Recompute the pack's `diff_sha256` from the observed diff artifact (canonical algorithm).

    `review_paths` mirrors `build_blind_review_pack(..., review_paths=...)`: an explicitly scoped
    review receives the same path filter the pack used, so its bound hash is reproducible. When the
    pack was scoped to the target brief itself (legacy packs), fall back to `brief.review_paths`.
    """
    artifact_ref = _observed_field(target_row, "diff_artifact_ref")
    if not artifact_ref:
        return ""
    try:
        artifact = Path(artifact_ref)
        if is_reparse_or_symlink(artifact) or not artifact.is_file():
            return ""
        diff_text = artifact.read_text(encoding="utf-8", errors="replace")
    except (OSError, ValueError):
        return ""
    effective_paths = (
        list(review_paths) if review_paths else (list(target_brief.review_paths) or None)
    )
    return compute_patch_diff_sha256(
        diff_text,
        _task_target_files(target_row, meta_target_files),
        review_paths=effective_paths,
    )


def _live_integration_manifest_state(run_dir: Path, integration_worktree: Path) -> str | None:
    """Recompute a non-Git integration tree's manifest fingerprint, or `None` when impossible."""
    try:
        from oh_bros.workspace.integrator import _integration_state_id

        return str(_integration_state_id(run_dir, integration_worktree, git=False))
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError):
        return None


def _live_task_worktree_diff_sha256(
    target_row: Mapping[str, Any],
    target_brief: TaskBrief,
    meta_target_files: list[str] | None,
    *,
    review_paths: list[str] | None = None,
) -> str | None:
    """Canonical hash of the target worktree's CURRENT diff vs its recorded base commit.

    The observed `diff.patch` artifact was produced by `export_task_patch_git(...)`, so replaying the
    same export from the live worktree and hashing it with the pack's canonical algorithm proves no
    uncommitted post-pack edit slipped into the reviewed tree. `None` means the diff is not Git-bound
    (plain directory) or could not be recomputed (fail closed at the caller).
    """
    raw = str(target_row.get("worktree_path") or "").strip()
    if not raw:
        return None
    worktree = Path(raw)
    if not _is_safe_exec_dir(worktree) or _git_head_commit(worktree) is None:
        return None
    base_commit = str(target_row.get("base_commit_used") or "").strip() or _git_head_commit(worktree)
    if not base_commit:
        return None
    try:
        from oh_bros.workspace.integrator import export_task_patch_git

        with tempfile.TemporaryDirectory(prefix="ohbros-live-task-diff-") as scratch:
            patch = Path(scratch) / "diff.patch"
            export_task_patch_git(
                worktree,
                base_commit,
                patch,
                write_scope=list(target_brief.write_scope),
            )
            diff_text = (
                patch.read_text(encoding="utf-8", errors="replace") if patch.is_file() else ""
            )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError):
        return None
    effective_paths = (
        list(review_paths) if review_paths else (list(target_brief.review_paths) or None)
    )
    return compute_patch_diff_sha256(
        diff_text,
        _task_target_files(target_row, meta_target_files),
        review_paths=effective_paths,
    )


def _staleness_reason(
    *,
    run_id: str,
    review_target: str,
    ledger: Ledger,
    project_root: Path,
    paths: OhBrosPaths,
    meta_state: str,
    meta_spec: str,
    meta_diff: str,
    meta_contract: str = "",
    meta_target_files: list[str] | None = None,
    review_paths: list[str] | None = None,
) -> str | None:
    """Return a human-readable binding mismatch, or `None` when the review target is still fresh."""
    if meta_contract:
        live_contract = compute_contract_sha256(project_root)
        if live_contract != meta_contract:
            return (
                f"project contract sha256 {live_contract!r} does not match pack {meta_contract!r}"
            )
    tasks = ledger.list_tasks(run_id)
    if review_target == "integration":
        if not meta_state:
            return "missing integration_state_id"
        run_row = ledger.get_run(run_id) or {}
        branch = str(run_row.get("integration_branch") or "").strip()
        int_wt_raw = str(run_row.get("integration_worktree") or "").strip()
        int_wt = Path(int_wt_raw) if int_wt_raw else None
        if _is_git_state(meta_state) and branch:
            tip = _resolve_integration_tip(run_row, project_root, ledger, run_id)
            if not tip:
                return "cannot resolve the current integration tip"
            if _strip_git_prefix(meta_state).casefold() != _strip_git_prefix(tip).casefold():
                return f"integration_state_id {meta_state!r} does not match current tip {tip!r}"
        else:
            # A `manifest-sha256:...` state (or a run without an integration branch) is bound to the
            # non-Git tree fingerprint; it must be recomputed from the live tree, never trusted.
            if int_wt is None:
                return "cannot compute live integration state: integration worktree is missing"
            live_state = _live_integration_manifest_state(paths.runs_dir / run_id, int_wt)
            if not live_state:
                return "cannot compute live integration state"
            if live_state != meta_state:
                return (
                    f"integration_state_id {meta_state!r} does not match live state {live_state!r}"
                )
        expected_spec = compute_spec_digest(_integrated_write_briefs(tasks))
        if meta_spec != expected_spec:
            return f"spec_digest {meta_spec!r} does not match integrated spec {expected_spec!r}"
        return None
    if review_target == "workspace_diff":
        if not meta_diff:
            return "missing diff_sha256"
        # Hash the SAME path-scoped view the pack was built from: an unrelated dirty file outside
        # `review_paths` must not make a correctly scoped review look stale.
        live_sha = compute_live_workspace_diff_sha256(
            project_root,
            run_dir=paths.runs_dir / run_id,
            review_paths=list(review_paths) if review_paths else None,
        )
        if live_sha is None:
            return "cannot compute live workspace_diff sha256"
        if live_sha != meta_diff:
            return f"live workspace_diff {live_sha!r} does not match pack {meta_diff!r}"
        if meta_spec:
            expected_spec = compute_spec_digest(_integrated_write_briefs(tasks))
            if meta_spec != expected_spec:
                return f"spec_digest {meta_spec!r} does not match integrated spec {expected_spec!r}"
        return None
    target_row = next((task for task in tasks if str(task.get("task_id") or "") == review_target), None)
    if target_row is None:
        return f"review target task {review_target!r} not found"
    if not meta_diff and not meta_spec:
        # Fail closed: a task-id review MUST be bound to a pack. `mcp_server` resets `review_meta`
        # to `{}` on a mismatched/missing blind pack, and an unbound receipt must never run checks.
        return "missing task_id review target binding"
    target_brief = _brief_or_none(target_row)
    if target_brief is None:
        return f"review target task {review_target!r} has an unreadable brief"
    if meta_diff:
        canonical_diff = _canonical_patch_diff_sha256(
            target_row,
            target_brief,
            meta_target_files,
            review_paths=list(review_paths) if review_paths else None,
        )
        observed_diff = _observed_field(target_row, "diff_sha256")
        if canonical_diff:
            if meta_diff != canonical_diff:
                return f"diff_sha256 {meta_diff!r} does not match canonical patch hash {canonical_diff!r}"
        elif observed_diff and meta_diff != observed_diff:
            return f"diff_sha256 {meta_diff!r} does not match target {observed_diff!r}"
        # The saved `diff.patch` artifact can be stale relative to the live worktree: edits made after
        # the pack was built never touch that file. A Git-bound worktree is therefore re-exported and
        # hashed with the SAME canonical algorithm; any drift is a stale binding.
        worktree_raw = str(target_row.get("worktree_path") or "").strip()
        if worktree_raw:
            worktree = Path(worktree_raw)
            if _is_safe_exec_dir(worktree) and _git_head_commit(worktree) is not None:
                live_diff = _live_task_worktree_diff_sha256(
                    target_row,
                    target_brief,
                    meta_target_files,
                    review_paths=list(review_paths) if review_paths else None,
                )
                if not live_diff:
                    return "cannot compute live target worktree diff sha256"
                if live_diff != meta_diff:
                    return (
                        f"live target worktree diff {live_diff!r} does not match pack {meta_diff!r}"
                    )
    if meta_spec:
        expected_spec = compute_spec_digest([target_brief])
        if meta_spec != expected_spec:
            return f"spec_digest {meta_spec!r} does not match target spec {expected_spec!r}"
    return None


def _approved_catalog(
    contract: ProjectContract,
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None = None,
    *,
    review_target: str = "",
    target_files: list[str] | None = None,
) -> dict[str, str]:
    """Host-approved `criterion_id -> cmd` map, scoped strictly to the reviewed target.

    Legacy (pre-`approved_checks`) packs resolve commands from the live contract, so this catalog
    must never admit an UNRELATED task's acceptance criteria: a task-id review sees only the target
    brief, and integration/live-workspace reviews see only the integrated write briefs.
    """
    catalog: dict[str, str] = {}
    for spec in contract.verification.frozen_checks:
        criterion_id = str(spec.id or "").strip()
        cmd = str(spec.cmd or "").strip()
        if criterion_id and cmd:
            catalog.setdefault(criterion_id, cmd)
    briefs: list[TaskBrief] = []
    scope = [str(name).strip() for name in (target_files or []) if str(name).strip()]
    if target_row is not None:
        brief = _brief_or_none(target_row)
        if brief is not None:
            briefs.append(brief)
            scope.extend(str(name).strip() for name in brief.write_scope if str(name).strip())
    elif review_target in ("integration", "workspace_diff"):
        briefs.extend(_integrated_write_briefs(tasks))
    for gate in contract.verification.path_gates:
        if scope and not scopes_overlap(gate.paths, scope):
            continue
        criterion_id = str(gate.id or "").strip()
        cmd = str(gate.cmd or "").strip()
        if criterion_id and cmd:
            catalog.setdefault(criterion_id, cmd)
    for brief in briefs:
        for criterion in brief.acceptance_criteria:
            criterion_id = str(criterion.id or "").strip()
            cmd = (criterion.check or "").strip()
            if criterion_id and cmd:
                catalog.setdefault(criterion_id, cmd)
    return catalog


def _requested_criteria(
    *,
    review_target: str,
    review_text: str,
    findings: Sequence[ParsedFinding],
    review_verdict: str,
    contract: ProjectContract,
) -> list[str]:
    verdict = review_verdict.strip().lower()
    if verdict == "fail":
        return extract_cited_criterion_ids(review_text, findings)
    if review_target == "workspace_diff" and verdict == "pass":
        requested: list[str] = []
        for spec in contract.verification.frozen_checks:
            criterion_id = str(spec.id or "").strip()
            if criterion_id and criterion_id not in requested:
                requested.append(criterion_id)
        for criterion_id in extract_cited_criterion_ids(review_text, findings):
            if criterion_id not in requested:
                requested.append(criterion_id)
        return requested[:_MAX_APPROVED_PASS_CHECKS]
    return []


def _is_safe_exec_dir(candidate: Path) -> bool:
    """True for an existing directory that is not itself a symlink/reparse point."""
    try:
        if is_reparse_or_symlink(candidate):
            return False
        return candidate.is_dir()
    except (OSError, ValueError):
        return False


def _git_head_commit(candidate: Path) -> str | None:
    """Resolve the candidate's Git `HEAD` commit, or `None` when it is not a Git worktree."""
    try:
        result = _run_git(candidate, ["rev-parse", "--verify", "HEAD"])
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    output = (result.stdout or "").strip()
    return output.splitlines()[0].strip() if output else None


def _git_worktree_clean(candidate: Path) -> bool:
    """True only when the worktree has ZERO uncommitted mutations (tracked or untracked)."""
    try:
        result = _run_git(candidate, ["status", "--porcelain"])
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0 and not (result.stdout or "").strip()


def _materialize_isolated_workspace(project_root: Path) -> Path:
    """Copy `project_root` regular files into a throw-away temp tree for `workspace_diff` replay.

    Only regular non-symlink files are copied; build/VCS/cache directories (`.git`, `.venv`,
    `node_modules`, `__pycache__`, pytest/mypy/ruff/tox/nox caches) and all symlinks/reparse points
    are skipped, so the copy can neither escape the source tree nor expose link targets. The live
    project root is only READ -- replay commands and tree restoration never touch it.
    """
    root = Path(project_root)
    destination = Path(tempfile.mkdtemp(prefix="ohbros-review-replay-"))
    try:
        for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
            current = Path(dirpath)
            rel_dir = current.relative_to(root)
            kept: list[str] = []
            for name in dirnames:
                if name.casefold() in _ISOLATED_REPLAY_SKIP_DIRS_CASEFOLD:
                    continue
                child = current / name
                try:
                    if is_reparse_or_symlink(child):
                        continue
                except OSError:
                    continue
                kept.append(name)
            dirnames[:] = sorted(kept)
            target_dir = destination / rel_dir
            if rel_dir != Path("."):
                target_dir.mkdir(parents=True, exist_ok=True)
            for name in filenames:
                source = current / name
                try:
                    if is_reparse_or_symlink(source) or not stat.S_ISREG(os.lstat(source).st_mode):
                        continue
                    target = target_dir / name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)
                except (OSError, ValueError):
                    continue
    except BaseException:
        shutil.rmtree(destination, ignore_errors=True)
        raise
    return destination


def _resolve_exec_cwd(
    *,
    review_target: str,
    run_row: Mapping[str, Any],
    project_root: Path,
    work_dir: Path | None,
    target_row: Mapping[str, Any] | None = None,
    meta_state: str = "",
) -> Path | None:
    """Resolve the TRUE reviewed tree for replay; `project_root` is never a stale fallback.

    - `workspace_diff`: `None` -- replay ALWAYS materializes an isolated temporary copy instead of
      executing in the live project root (an explicit `work_dir`, e.g. a reviewer's clean checkout,
      is never the reviewed tree either).
    - `integration`: strictly `run_row["integration_worktree"]`, proven to exist/safe and, when the
      pack is Git-bound, to have the exact clean `HEAD` commit recorded in `meta_state`.
    - task id: strictly `target_row["worktree_path"]`, else an observed `cwd` that still exists.
    """
    if review_target == "workspace_diff":
        return None
    if review_target == "integration":
        raw = str(run_row.get("integration_worktree") or "").strip()
        if not raw:
            return None
        candidate = Path(raw)
        if not _is_safe_exec_dir(candidate):
            return None
        # Only a Git-bound pack may pin replay to a commit. A non-Git integration tree binds a
        # `manifest-sha256:...` state, and requiring a Git `HEAD` there would wrongly fail replay.
        if _is_git_state(meta_state):
            expected_head = _strip_git_prefix(meta_state)
            head = _git_head_commit(candidate)
            if head is None or head.casefold() != expected_head.casefold():
                return None
            if not _git_worktree_clean(candidate):
                return None
        return candidate
    if target_row is not None:
        raw = str(target_row.get("worktree_path") or "").strip()
        if raw:
            candidate = Path(raw)
            return candidate if _is_safe_exec_dir(candidate) else None
        # No isolated worktree was recorded: only a host-observed `cwd` can identify the reviewed
        # tree. `project_root` itself is never used as a fallback.
        observed_cwd = ""
        value = _observed_mapping(target_row).get("cwd")
        if isinstance(value, str):
            observed_cwd = value.strip()
        if observed_cwd:
            candidate = Path(observed_cwd)
            if _is_safe_exec_dir(candidate):
                return candidate
        return None
    # Legacy caller with no resolvable reviewed tree: only an explicit `work_dir` may be used.
    if work_dir is not None:
        candidate = Path(work_dir)
        return candidate if _is_safe_exec_dir(candidate) else None
    return None


def _replay_frozen_patterns(
    *,
    review_target: str,
    tasks: Sequence[Mapping[str, Any]],
    target_brief: TaskBrief | None,
    contract: ProjectContract,
    changed_files: Sequence[str] | None = None,
) -> list[str]:
    """Frozen path patterns the reviewed tree's pre-dispatch snapshot was created from.

    Mirrors the runner/integrator freeze inputs: a task snapshot covers the task brief's
    `frozen_paths` plus the contract checks that apply to that task, while an integration snapshot
    covers the contract's frozen patterns plus every integrated writer's `frozen_paths`. Path gates
    are scoped to `changed_files` exactly like `integrator._collect_integration_checks`, otherwise
    the freeze directory digest (a hash of the pattern list) can never match the integrator's.
    """
    patterns: list[str] = []
    if review_target == "integration":
        for spec in contract.verification.frozen_checks:
            patterns.extend(spec.frozen_paths)
        scope = [str(name).strip() for name in (changed_files or []) if str(name).strip()]
        for gate in contract.verification.path_gates:
            if not scope or not scopes_overlap(gate.paths, scope):
                continue
            patterns.extend(gate.frozen_paths)
        for task in tasks:
            if not task.get("integrated"):
                continue
            brief = _brief_or_none(task)
            if brief is not None and brief.access == AccessMode.WRITE:
                patterns.extend(brief.frozen_paths)
    elif target_brief is not None:
        patterns.extend(target_brief.frozen_paths)
        # Mirrors `merge_effective_checks(..., include_project_checks=access != READ_ONLY)`: project
        # frozen checks/path gates are only snapshotted for tasks that may run project checks.
        if target_brief.access != AccessMode.READ_ONLY:
            for spec in contract.verification.frozen_checks:
                patterns.extend(spec.frozen_paths)
            for gate in contract.verification.path_gates:
                if scopes_overlap(gate.paths, target_brief.write_scope):
                    patterns.extend(gate.frozen_paths)
    return list(dict.fromkeys(pattern for pattern in patterns if pattern and pattern.strip()))


def _resolve_replay_freeze_dir(
    *,
    review_target: str,
    run_id: str,
    paths: OhBrosPaths,
    run_row: Mapping[str, Any],
    tasks: Sequence[Mapping[str, Any]],
    target_row: Mapping[str, Any] | None,
    target_brief: TaskBrief | None,
    contract: ProjectContract,
    changed_files: Sequence[str] | None = None,
) -> tuple[Path | None, bool]:
    """`(existing frozen snapshot, required)` for the reviewed tree.

    Integration and task-ID replay execute inside a tree that may contain tampered test files, so the
    snapshot must be overlaid for those targets. `workspace_diff` reviews the live workspace by
    definition and therefore never uses an overlay. When patterns are required but the snapshot is
    missing/corrupt, the caller MUST fail closed rather than run untrusted worktree tests.
    """
    if review_target == "workspace_diff":
        return None, False
    if review_target != "integration" and target_row is None:
        return None, False
    patterns = _replay_frozen_patterns(
        review_target=review_target,
        tasks=tasks,
        target_brief=target_brief,
        contract=contract,
        changed_files=changed_files,
    )
    if not patterns:
        return None, False
    if review_target == "integration":
        base_commit = str(run_row.get("base_commit") or "").strip()
    else:
        base_commit = str(
            (target_row or {}).get("base_commit_used") or run_row.get("base_commit") or ""
        ).strip()
    candidate = resolve_freeze_dir(
        paths.runs_dir / run_id,
        base_commit=base_commit or None,
        frozen_paths=patterns,
    )
    if candidate is None or not candidate.is_dir():
        return None, True
    # A present-but-corrupt manifest is passed through on purpose: verification fails closed on it.
    if not (candidate / "manifest.json").is_file():
        return None, True
    return candidate, True


def _run_replay_check(
    *,
    criterion_id: str,
    cmd: str,
    exec_cwd: Path,
    project_root: Path,
    contract: ProjectContract,
    freeze_dir: Path | None,
    isolated_workspace: bool = False,
) -> tuple[int, str, list[str]]:
    """Execute one approved check in `exec_cwd` with tree-state hygiene and frozen-test overlay.

    Returns `(exit_code, output, tampered_files)`. When `isolated_workspace` is true (`workspace_diff`)
    the tree is a throw-away copy: it is deleted by the caller, the live project root is never a
    capture/restore target, and the replay env is built by `verifier._replay_env` so `UV_NO_SYNC=1`
    is forced, the repo `.venv` is reused read-only, and `PYTHONPATH` prefers the copy over the live
    root. Otherwise `exec_cwd` is captured before the command and restored afterwards, so
    check-created artifacts (`.coverage`, caches, temp files) and edits the check makes never leak
    into the reviewed tree. When a pre-dispatch frozen snapshot exists,
    `verify_with_frozen_overlay` swaps the frozen test bytes back in for the run, so a tampered test
    in the tree can never produce a false green.
    """
    if isolated_workspace:
        replay_env = _replay_env(
            work_dir=exec_cwd,
            project_root=project_root,
            tree=exec_cwd,
            extra_env={"PYTHONPATH": str(project_root)},
        )
        rc, output, _failed_cases = run_trusted_check_command(
            cmd,
            cwd=exec_cwd,
            project_root=project_root,
            env_allowlist=list(contract.verification.env_allowlist),
            extra_env=replay_env,
            timeout_s=_REPLAY_TIMEOUT_S,
        )
        return rc, output, []
    state = capture_tree_state(exec_cwd)
    try:
        if freeze_dir is not None:
            summary = verify_with_frozen_overlay(
                work_dir=exec_cwd,
                project_root=project_root,
                checks=[
                    AcceptanceCriterion(
                        id=criterion_id, text=criterion_id, check=cmd, mode="must_pass"
                    )
                ],
                contract=contract,
                freeze_dir=freeze_dir,
            )
            result = next((check for check in summary.checks if check.id == criterion_id), None)
            if result is None:
                raise ValueError("frozen snapshot could not be verified")
            if summary.overlay_errors:
                raise ValueError(
                    "frozen-test overlay could not be applied: "
                    + "; ".join(summary.overlay_errors)[:200]
                )
            if summary.unrestored_artifacts:
                raise ValueError(
                    "replay could not restore the reviewed tree: "
                    + ", ".join(summary.unrestored_artifacts)[:200]
                )
            tampered = list(summary.tampered_files) if summary.test_tampering_detected else []
            return result.exit_code, result.excerpt, tampered
        rc, output, _failed_cases = run_trusted_check_command(
            cmd,
            cwd=exec_cwd,
            project_root=project_root,
            env_allowlist=list(contract.verification.env_allowlist),
            timeout_s=_REPLAY_TIMEOUT_S,
        )
        return rc, output, []
    finally:
        restore_tree_state(state)


def _receipt(
    criterion_id: str,
    *,
    cmd: str,
    verdict: Literal["reproduced", "contradicted", "inconclusive"],
    meta_state: str,
    meta_spec: str,
    meta_diff: str,
    exit_code: int | None = None,
    excerpt: str = "",
) -> ReviewReplayReceipt:
    return ReviewReplayReceipt(
        criterion_id=criterion_id,
        cmd=cmd,
        verdict=verdict,
        exit_code=exit_code,
        excerpt=excerpt,
        state_id=meta_state,
        spec_digest=meta_spec,
        diff_sha256=meta_diff,
    )


def replay_cited_frozen_checks(
    *,
    run_id: str,
    review_target: str,
    review_text: str,
    findings: Sequence[ParsedFinding],
    review_verdict: str,
    review_meta: Mapping[str, str],
    ledger: Ledger,
    paths: OhBrosPaths,
    project_root: Path,
    work_dir: Path | None = None,
    review_paths: Sequence[str] | None = None,
) -> list[ReviewReplayReceipt]:
    """Replay ONLY host-approved frozen checks cited by a review verdict.

    Scope: failing reviews replay explicitly cited criterion IDs; passing `workspace_diff` reviews
    replay the approved frozen catalog plus cited IDs (capped at 5). Passing `integration` and
    task-ID reviews already ran hub verification, so they return no receipts. Every requested ID is
    bound to the pack's state BEFORE any command runs: stale or unknown IDs are `inconclusive`.

    `review_paths` is the same path scope the blind-review pack was built with (`None` for legacy
    unscoped packs), so the live/canonical diff hash binds to the exact reviewed view. Commands are
    resolved ONLY from the pack-pinned `approved_checks` catalog when present (legacy packs fall back
    to a strictly target-scoped live catalog). `workspace_diff` replay runs inside an isolated
    temporary copy of the live tree; task-ID/integration targets overlay their pre-dispatch
    frozen-test snapshot so tampered tests cannot fake a passing check.
    """
    contract = load_project_contract(project_root)
    approved_checks = parse_approved_checks(review_meta)
    requested = _requested_criteria(
        review_target=review_target,
        review_text=review_text,
        findings=findings,
        review_verdict=review_verdict,
        contract=contract,
    )
    meta_state = str(review_meta.get("integration_state_id") or "").strip()
    meta_spec = str(review_meta.get("spec_digest") or "").strip()
    meta_diff = str(review_meta.get("diff_sha256") or "").strip()
    meta_contract = str(review_meta.get("contract_sha256") or "").strip()
    meta_target_files = parse_pack_file_list(review_meta, "target_diff_files")
    effective_review_paths = list(review_paths) if review_paths else None

    def _binding_staleness() -> str | None:
        try:
            return _staleness_reason(
                run_id=run_id,
                review_target=review_target,
                ledger=ledger,
                project_root=project_root,
                paths=paths,
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                meta_contract=meta_contract,
                meta_target_files=meta_target_files,
                review_paths=effective_review_paths,
            )
        except (OSError, sqlite3.Error, ValueError) as exc:
            return f"state binding could not be verified: {exc}"

    verdict_text = review_verdict.strip().lower()
    failing_review = verdict_text == "fail"
    if not requested:
        # A passing `workspace_diff` review with an EMPTY frozen-check list still must be bound to
        # the reviewed state: otherwise a stale/unbound `pass` would silently approve the workspace.
        if review_target == "workspace_diff" and verdict_text == "pass":
            stale_reason = _binding_staleness()
            if stale_reason is not None:
                return [
                    _receipt(
                        _BINDING_CRITERION_ID,
                        cmd="",
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=f"{_STALE_PREFIX}: {stale_reason}",
                    )
                ]
        return []

    stale_reason = _binding_staleness()
    if stale_reason is not None:
        return [
            _receipt(
                criterion_id,
                cmd="",
                verdict="inconclusive",
                meta_state=meta_state,
                meta_spec=meta_spec,
                meta_diff=meta_diff,
                excerpt=f"{_STALE_PREFIX}: {stale_reason}",
            )
            for criterion_id in requested
        ]

    tasks = ledger.list_tasks(run_id)
    run_row = ledger.get_run(run_id) or {}
    target_row = (
        next((task for task in tasks if str(task.get("task_id") or "") == review_target), None)
        if review_target not in ("integration", "workspace_diff")
        else None
    )
    if approved_checks is not None:
        # Pack-pinned commands only: never re-resolve a cited ID against live `.oh-bros.yaml`.
        catalog = dict(approved_checks)
    else:
        catalog = _approved_catalog(
            contract,
            tasks,
            target_row=target_row,
            review_target=review_target,
            target_files=meta_target_files,
        )
    target_brief = _brief_or_none(target_row) if target_row is not None else None
    isolated_workspace: Path | None = None
    if review_target == "workspace_diff":
        if not _is_safe_exec_dir(project_root):
            return [
                _receipt(
                    criterion_id,
                    cmd=catalog.get(criterion_id, ""),
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt="replay working directory is missing or not a directory",
                )
                for criterion_id in requested
            ]
        try:
            isolated_workspace = _materialize_isolated_workspace(project_root)
        except (OSError, ValueError) as exc:
            return [
                _receipt(
                    criterion_id,
                    cmd=catalog.get(criterion_id, ""),
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=f"replay could not create an isolated workspace: {exc}"[:400],
                )
                for criterion_id in requested
            ]
        exec_cwd: Path | None = isolated_workspace
        freeze_dir: Path | None = None
        freeze_required = False
    else:
        exec_cwd = _resolve_exec_cwd(
            review_target=review_target,
            run_row=run_row,
            project_root=project_root,
            work_dir=work_dir,
            target_row=target_row,
            meta_state=meta_state,
        )
        freeze_dir, freeze_required = _resolve_replay_freeze_dir(
            review_target=review_target,
            run_id=run_id,
            paths=paths,
            run_row=run_row,
            tasks=tasks,
            target_row=target_row,
            target_brief=target_brief,
            contract=contract,
            changed_files=meta_target_files,
        )
    try:
        if freeze_required and freeze_dir is None:
            # A required snapshot that is missing/unreadable must NEVER degrade to running the
            # worktree's own (possibly tampered) test files.
            return [
                _receipt(
                    criterion_id,
                    cmd=catalog.get(criterion_id, ""),
                    verdict="inconclusive",
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    excerpt=_FROZEN_SNAPSHOT_MISSING_EXCERPT,
                )
                for criterion_id in requested
            ]
        receipts: list[ReviewReplayReceipt] = []
        for criterion_id in requested:
            cmd = catalog.get(criterion_id, "")
            if not cmd:
                receipts.append(
                    _receipt(
                        criterion_id,
                        cmd="",
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=_UNKNOWN_CRITERION_EXCERPT,
                    )
                )
                continue
            if exec_cwd is None:
                receipts.append(
                    _receipt(
                        criterion_id,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt="replay working directory is missing or not a directory",
                    )
                )
                continue
            try:
                rc, output, tampered_files = _run_replay_check(
                    criterion_id=criterion_id,
                    cmd=cmd,
                    exec_cwd=exec_cwd,
                    project_root=project_root,
                    contract=contract,
                    freeze_dir=freeze_dir,
                    isolated_workspace=isolated_workspace is not None,
                )
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                receipts.append(
                    _receipt(
                        criterion_id,
                        cmd=cmd,
                        verdict="inconclusive",
                        meta_state=meta_state,
                        meta_spec=meta_spec,
                        meta_diff=meta_diff,
                        excerpt=f"replay could not run: {exc}"[:400],
                    )
                )
                continue
            verdict: Literal["reproduced", "contradicted", "inconclusive"]
            if rc == TIMEOUT_EXIT_CODE or is_launch_failure(rc, output):
                verdict = "inconclusive"
            elif tampered_files and failing_review:
                # A green cited check under a tampered tree proves nothing either way: tampering
                # elsewhere can hide a real failure, so it must never be recorded as `reproduced`.
                verdict = "reproduced" if rc != 0 else "inconclusive"
            elif failing_review:
                verdict = "reproduced" if rc != 0 else "contradicted"
            else:
                verdict = "contradicted" if rc != 0 else "reproduced"
            excerpt = " ".join(output.split())[:400]
            if tampered_files and verdict in ("reproduced", "inconclusive"):
                note = "frozen-test tampering detected: " + ", ".join(tampered_files)
                excerpt = f"{excerpt} [{note}]"[:400] if excerpt else f"[{note}]"[:400]
            receipts.append(
                _receipt(
                    criterion_id,
                    cmd=cmd,
                    verdict=verdict,
                    meta_state=meta_state,
                    meta_spec=meta_spec,
                    meta_diff=meta_diff,
                    exit_code=rc,
                    excerpt=excerpt,
                )
            )
        return receipts
    finally:
        if isolated_workspace is not None:
            shutil.rmtree(isolated_workspace, ignore_errors=True)


__all__ = [
    "extract_cli_read_files",
    "parse_approved_checks",
    "parse_pack_file_list",
    "replay_cited_frozen_checks",
]
