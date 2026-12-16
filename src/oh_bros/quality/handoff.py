"""Structured reroute handoff pack builder (default `clean_base`, optional `carry_diff`)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.host_context import _is_link
from oh_bros.storage.sqlite_ledger import extract_task_author_families

_TOKEN_RE = re.compile(r"[^A-Za-z0-9_-]")
_MAX_PATCH_BYTES = 64 * 1024 * 1024


@dataclass
class RerouteHandoff:
    handoff_doc_path: Path
    handoff_summary: str
    carry_patch_path: str | None = None
    carry_patch_sha256: str | None = None


def carry_patch_meta_path(patch_path: Path) -> Path:
    return patch_path.with_name(patch_path.name + ".meta.json")


def carry_patch_consumed_path(patch_path: Path) -> Path:
    return patch_path.with_name(patch_path.name + ".consumed.json")


def _has_link_in_ancestors(path: Path, *, boundary: Path | None = None) -> bool:
    """Check the inclusive lexical boundary, or just the file and two enclosing directories."""
    if boundary is None:
        boundary = path.parent.parent
    if ".." in path.parts or not path.is_relative_to(boundary):
        return True
    current = boundary
    if _is_link(current):
        return True
    for part in path.relative_to(boundary).parts:
        current /= part
        if _is_link(current):
            return True
    return False


def _read_patch_bytes_nofollow(patch_path: Path, *, boundary: Path | None = None) -> bytes:
    """Read a patch or its binding without following links or translating newlines."""
    if _has_link_in_ancestors(patch_path, boundary=boundary):
        raise OSError("Refusing symlink/reparse carry patch.")
    # Reject FIFOs before a blocking open, then check the opened descriptor too.
    if not stat.S_ISREG(patch_path.lstat().st_mode):
        raise OSError("Expected a regular carry patch file.")
    expected_path = patch_path.parent.resolve(strict=True) / patch_path.name if sys.platform == "win32" else None
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    with os.fdopen(os.open(patch_path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or not os.path.samestat(info, patch_path.lstat())
                or _has_link_in_ancestors(patch_path, boundary=boundary)):
            raise OSError("Carry patch file changed during open.")
        if sys.platform == "win32":
            from oh_bros.storage.checkpoint import _win32_final_path_for_fd

            final = _win32_final_path_for_fd(stream.fileno())
            if final is None or Path(final) != expected_path:
                raise OSError("Carry patch descriptor path mismatch.")
        if info.st_size > _MAX_PATCH_BYTES:
            raise ValueError("Carry patch exceeds size limit.")
        raw = stream.read(info.st_size + 1)
        if len(raw) != info.st_size:
            raise OSError("Carry patch size changed during read.")
        return raw


def write_carry_patch_binding(
    patch_path: Path, *, task_id: str, attempt: int, author_families: Sequence[str] = (),
    boundary: Path | None = None,
) -> dict[str, Any]:
    raw = _read_patch_bytes_nofollow(patch_path, boundary=boundary)
    meta_path = carry_patch_meta_path(patch_path)
    if _is_link(meta_path) or _is_link(carry_patch_consumed_path(patch_path)):
        raise OSError("Refusing symlink/reparse carry patch sidecar.")
    meta = {
        "version": 1,
        "patch_sha256": hashlib.sha256(raw).hexdigest(),
        "patch_bytes": len(raw),
        "task_id": str(task_id),
        "source_attempt": int(attempt),
        "author_families": sorted({str(f).strip().lower() for f in author_families if str(f).strip()}),
    }
    canonical = json.dumps(meta, sort_keys=True, separators=(",", ":")) + "\n"
    try:
        if _read_patch_bytes_nofollow(meta_path, boundary=boundary) == canonical.encode("utf-8"):
            return meta
    except FileNotFoundError:
        pass
    write_text_atomic(meta_path, canonical)
    return meta


def verify_carry_patch_binding(
    patch_path: Path, *, task_id: str, require_meta: bool = False, boundary: Path | None = None,
) -> tuple[bool, str, dict[str, Any] | None]:
    meta_path = carry_patch_meta_path(patch_path)
    consumed_path = carry_patch_consumed_path(patch_path)
    try:
        if _has_link_in_ancestors(patch_path, boundary=boundary) or _is_link(meta_path) or _is_link(consumed_path):
            return False, "carry_patch_symlink_rejected", None
        try:
            consumed_path.lstat()
        except FileNotFoundError:
            pass
        else:
            return False, "carry_patch_already_consumed", None
        raw = _read_patch_bytes_nofollow(patch_path, boundary=boundary)
    except FileNotFoundError:
        return False, "carry_patch_missing", None
    except (OSError, ValueError) as exc:
        return False, f"carry_patch_unreadable: {exc}", None

    actual_sha = hashlib.sha256(raw).hexdigest()
    actual_bytes = len(raw)
    try:
        meta = json.loads(_read_patch_bytes_nofollow(meta_path, boundary=boundary))
    except FileNotFoundError:
        if require_meta:
            return False, "carry_patch_meta_missing", None
        return True, "", {
            "version": 0, "patch_sha256": actual_sha, "patch_bytes": actual_bytes,
            "task_id": str(task_id), "author_families": [],
        }
    except (OSError, ValueError, RecursionError):
        return False, "carry_patch_meta_corrupt", None

    if not isinstance(meta, dict) or type(meta.get("version")) is not int or meta["version"] != 1:
        return False, "carry_patch_meta_corrupt", None
    if meta.get("task_id") != str(task_id):
        return False, "carry_patch_task_mismatch", None
    if (
        meta.get("patch_sha256") != actual_sha
        or type(meta.get("patch_bytes")) is not int
        or meta["patch_bytes"] != actual_bytes
    ):
        return False, "carry_patch_hash_mismatch", None
    families = meta.get("author_families", [])
    if not isinstance(families, list):
        return False, "carry_patch_meta_corrupt", None
    meta["author_families"] = sorted({f.strip().lower() for f in families if isinstance(f, str) and f.strip()})
    return True, "", meta


def mark_carry_patch_consumed(
    patch_path: Path, *, task_id: str, attempt: int, patch_sha256: str, boundary: Path | None = None,
) -> bool:
    """Claim the patch once. Even a failed marker write must leave the claim in place."""
    consumed_path = carry_patch_consumed_path(patch_path)
    if _has_link_in_ancestors(patch_path, boundary=boundary) or _is_link(consumed_path):
        raise OSError("Refusing symlink/reparse carry patch consumed marker.")
    marker = {
        "version": 1,
        "task_id": str(task_id),
        "consumed_attempt": int(attempt),
        "patch_sha256": str(patch_sha256),
        "applied": False,
    }
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        descriptor = os.open(consumed_path, flags, 0o600)
    except FileExistsError:
        return False
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(json.dumps(marker, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        stream.flush()
        os.fsync(stream.fileno())
    return True


def mark_carry_patch_applied(
    patch_path: Path, *, task_id: str, attempt: int, worktree_path: str, patch_sha256: str,
    boundary: Path | None = None,
) -> None:
    """Publish a successful apply without opening a gap for another claim."""
    consumed_path = carry_patch_consumed_path(patch_path)
    if _has_link_in_ancestors(consumed_path, boundary=boundary):
        raise OSError("Refusing symlink/reparse carry patch consumed marker.")
    marker = {
        "version": 1, "task_id": str(task_id), "consumed_attempt": int(attempt),
        "patch_sha256": str(patch_sha256), "applied": True, "worktree_path": str(worktree_path),
    }
    write_text_atomic(consumed_path, json.dumps(marker, sort_keys=True, separators=(",", ":")))


def is_carry_patch_applied_to_worktree(
    patch_path: Path, *, task_id: str, worktree_path: str, boundary: Path | None = None,
) -> tuple[bool, str]:
    consumed_path = carry_patch_consumed_path(patch_path)
    try:
        if _has_link_in_ancestors(consumed_path, boundary=boundary):
            return False, "carry_patch_symlink_rejected"
        marker = json.loads(_read_patch_bytes_nofollow(consumed_path, boundary=boundary))
    except FileNotFoundError:
        return False, "carry_patch_not_applied"
    except (OSError, ValueError, RecursionError):
        return False, "carry_patch_consumed_corrupt"
    if not isinstance(marker, dict) or type(marker.get("version")) is not int or marker["version"] != 1:
        return False, "carry_patch_consumed_corrupt"
    if marker.get("applied") is not True:
        return False, "carry_patch_not_applied"
    if marker.get("task_id") != str(task_id):
        return False, "carry_patch_task_mismatch"
    try:
        recorded = marker["worktree_path"]
        if not isinstance(recorded, str) or not recorded.strip():
            return False, "carry_patch_worktree_mismatch"
        if os.path.normcase(str(Path(recorded).resolve())) != os.path.normcase(str(Path(worktree_path).resolve())):
            return False, "carry_patch_worktree_mismatch"
    except (OSError, KeyError, TypeError, ValueError, RuntimeError):
        return False, "carry_patch_worktree_mismatch"
    return True, ""


def consume_carry_patch_bytes(
    patch_path: Path, *, task_id: str, attempt: int, require_meta: bool = True, boundary: Path | None = None,
) -> tuple[bool, str, bytes | None, dict[str, Any] | None]:
    """Claim once, then return only the exact bytes verified against the original binding."""
    ok, reason, meta = verify_carry_patch_binding(
        patch_path, task_id=task_id, require_meta=require_meta, boundary=boundary,
    )
    if not ok or meta is None:
        return False, reason, None, None
    try:
        if not mark_carry_patch_consumed(
            patch_path, task_id=task_id, attempt=attempt, patch_sha256=meta["patch_sha256"], boundary=boundary,
        ):
            return False, "carry_patch_already_consumed", None, None
        raw = _read_patch_bytes_nofollow(patch_path, boundary=boundary)
    except (OSError, ValueError):
        return False, "carry_patch_consume_failed", None, None
    if hashlib.sha256(raw).hexdigest() != meta["patch_sha256"]:
        return False, "carry_patch_hash_mismatch", None, None
    return True, "", raw, meta


def build_reroute_handoff(
    *,
    run_id: str,
    task_row: dict,
    feedback: str,
    handoff_mode: str = "clean_base",  # clean_base (safe default) | carry_diff
    effective_handoff_mode: str | None = None,
    base_commit: str | None = None,
    paths: OhBrosPaths | None = None,
    unique_token: str | None = None,
    precomputed_carry_patch_path: Path | None = None,
) -> RerouteHandoff:
    """Create a compact (<=1.2k token) handoff summary from an interrupted/failed attempt.

    NEVER pastes raw transcripts. In `carry_diff` mode, also exports a clean scope-compliant
    patch so the next worker can optionally build directly on partial progress.

    Every call writes uniquely named artifacts (`{task_id}-a{attempt}-{token}`) so concurrent/stale reroute
    requests never clobber each other before the revision CAS decides the winner.
    """
    paths = paths or resolve_paths()
    requested_mode = str(handoff_mode or "clean_base").strip().lower()
    resolved_mode = str(effective_handoff_mode or requested_mode).strip().lower()
    effective_mode = "carry_diff" if resolved_mode == "carry_diff" else "clean_base"
    task_id = str(task_row["task_id"])
    attempt = int(task_row.get("attempt") or 0)
    run_dir = paths.runs_dir / run_id
    handoff_dir = run_dir / "handoffs"
    if _has_link_in_ancestors(handoff_dir, boundary=paths.runs_dir):
        raise OSError("Refusing symlink/reparse handoff directory.")
    token = _TOKEN_RE.sub("", unique_token or "")[:32] or uuid.uuid4().hex[:8]
    stem = f"{task_id}-a{attempt}-{token}"

    failure_kind = "unknown"
    failure_detail = ""
    diff_files: list[str] = []
    untracked_files: list[str] = []
    diff_excerpt = ""
    checks_lines: list[str] = []
    carry_patch_path: str | None = None
    carry_patch_sha256: str | None = None

    if task_row.get("result_json"):
        res = json.loads(task_row["result_json"])
        obs = res.get("observed", {})
        failure_kind = str(obs.get("failure_kind", "unknown"))
        failure_detail = str(obs.get("failure_detail", ""))[:240]
        diff_files = list(obs.get("diff_files", []))
        untracked_files = list(obs.get("untracked_files", []))
        for c in obs.get("checks", []):
            checks_lines.append(f"- {c['id']}: {'PASS' if c['passed'] else 'FAIL'} (rc={c['exit_code']})")
        if obs.get("diff_artifact_ref") and Path(obs["diff_artifact_ref"]).exists():
            diff_excerpt = Path(obs["diff_artifact_ref"]).read_text(encoding="utf-8", errors="replace")[:2400]

    # Export clean carry-over patch ONLY when explicitly requested (`carry_diff`)
    # Byte-exact (LF/binary preserving), scope-filtered, untracked-inclusive, NON-mutating export.
    wt_str = task_row.get("worktree_path")
    patch_base = task_row.get("base_commit_used") or base_commit
    precomputed_attached = False
    if effective_mode == "carry_diff" and precomputed_carry_patch_path is not None:
        try:
            precomputed_attached = (
                _is_link(precomputed_carry_patch_path.parent)
                or _is_link(precomputed_carry_patch_path)
                or precomputed_carry_patch_path.exists()
            )
        except OSError:
            # Let binding report unreadable inputs instead of silently re-exporting.
            precomputed_attached = True
        if precomputed_attached:
            # Host pre-verified bytes are authoritative: never re-export, overwrite, or unlink them.
            carry_patch_path = str(precomputed_carry_patch_path)
    carry_note = (
        "No Git base for carry_diff; starting from the snapshot."
        if effective_mode == "carry_diff" and not patch_base and not precomputed_attached
        else ""
    )
    if effective_mode == "carry_diff" and not precomputed_attached and wt_str and Path(wt_str).exists() and patch_base:
        from oh_bros.contracts import TaskBrief
        from oh_bros.workspace import snapshot_evidence

        wt = Path(wt_str)
        patch_out = handoff_dir / f"{stem}-carry.patch"
        try:
            brief = TaskBrief.model_validate_json(task_row["brief_json"])
            excluded = snapshot_evidence._worker_artifacts(task_row, run_dir)
            if snapshot_evidence.export_task_patch_git(
                wt, str(patch_base), patch_out, write_scope=brief.write_scope, exclude_paths=excluded
            ):
                carry_patch_path = str(patch_out)
            else:
                patch_out.unlink(missing_ok=True)
        except (OSError, ValueError, RuntimeError) as exc:
            patch_out.unlink(missing_ok=True)
            carry_note = f"carry_diff export skipped: {exc}"[:240]

    if carry_patch_path:
        try:
            author_families = extract_task_author_families(task_row)
        except (KeyError, TypeError, ValueError):
            author_families = [str(task_row.get("family") or "")]
        patch = Path(carry_patch_path)
        try:
            meta = write_carry_patch_binding(
                patch, task_id=task_id, attempt=attempt, author_families=author_families,
                boundary=paths.runs_dir if patch.is_relative_to(paths.runs_dir) else None,
            )
            carry_patch_sha256 = meta["patch_sha256"]
        except (OSError, ValueError) as exc:
            if not precomputed_attached:
                for artifact in (patch, carry_patch_meta_path(patch)):
                    try:
                        if not _has_link_in_ancestors(artifact, boundary=paths.runs_dir):
                            artifact.unlink(missing_ok=True)
                    except OSError:
                        pass
            carry_patch_path = None
            carry_note = f"carry_diff binding rejected: {exc}"[:240]

    lines = [
        f"# Reroute Handoff (`task={task_id}`, `prev_attempt={attempt}`, `mode={effective_mode}`)",
        "",
        f"- **Previous Interruption / Failure**: `{failure_kind}` — {failure_detail or '(see feedback)'}",
        f"- **Files Touched Previously**: {', '.join(sorted(set(diff_files) | set(untracked_files))) or 'none'}",
    ]
    if carry_patch_path and carry_patch_sha256:
        lines.append(
            "- **Partial Patch Pre-Applied**: Yes (already sanitized by scope_guard; review and finish remaining work)."
        )
        lines.append(f"- **Carry Patch SHA-256**: `{carry_patch_sha256[:16]}`")
    elif effective_mode == "carry_diff":
        lines.append(
            "- **Workspace Starting Point**: Carry-diff mode requested, but no carry patch is attached. "
            "Start from the host-provided workspace snapshot/base; do not assume prior partial edits are present."
        )
    else:
        lines.append(
            "- **Workspace Starting Point**: Clean baseline (no carry-over patch; previous partial edits NOT applied; "
            "use notes below as reference only)."
        )
    if carry_note:
        lines.append(f"- **Carry Note**: {carry_note}")

    if feedback.strip():
        lines.extend(["", "## Orchestrator Guidance", feedback.strip()])
    if checks_lines:
        lines.extend(["", "## Previous Observed Checks", *checks_lines])
    if diff_excerpt:
        lines.extend(["", "## Previous Diff Excerpt (Reference Data Only)", "```diff", diff_excerpt, "```"])

    doc_text = "\n".join(lines)[:4000] + "\n"
    doc_path = handoff_dir / f"{stem}.md"
    write_text_atomic(doc_path, doc_text)

    compact_summary = (
        f"[Reroute Handoff | mode={effective_mode} | prev_failure={failure_kind}] "
        f"Previous touched: {', '.join(sorted(set(diff_files) | set(untracked_files))) or 'none'}. "
        + (f"Feedback: {feedback[:300]} " if feedback else "")
        + (f"Full handoff ref: {doc_path}" if doc_path else "")
    )
    return RerouteHandoff(
        handoff_doc_path=doc_path,
        handoff_summary=compact_summary.strip(),
        carry_patch_path=carry_patch_path,
        carry_patch_sha256=carry_patch_sha256,
    )
