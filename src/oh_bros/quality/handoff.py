"""Structured reroute handoff pack builder (default `clean_base`, optional `carry_diff`)."""

from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass
from pathlib import Path

from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.artifacts import write_text_atomic

_TOKEN_RE = re.compile(r"[^A-Za-z0-9_-]")


@dataclass
class RerouteHandoff:
    handoff_doc_path: Path
    handoff_summary: str
    carry_patch_path: str | None = None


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
    token = _TOKEN_RE.sub("", unique_token or "")[:32] or uuid.uuid4().hex[:8]
    stem = f"{task_id}-a{attempt}-{token}"

    failure_kind = "unknown"
    failure_detail = ""
    diff_files: list[str] = []
    untracked_files: list[str] = []
    diff_excerpt = ""
    checks_lines: list[str] = []
    carry_patch_path: str | None = None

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
            precomputed_attached = precomputed_carry_patch_path.is_file()
        except OSError:
            precomputed_attached = False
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

    lines = [
        f"# Reroute Handoff (`task={task_id}`, `prev_attempt={attempt}`, `mode={effective_mode}`)",
        "",
        f"- **Previous Interruption / Failure**: `{failure_kind}` — {failure_detail or '(see feedback)'}",
        f"- **Files Touched Previously**: {', '.join(sorted(set(diff_files) | set(untracked_files))) or 'none'}",
    ]
    if carry_patch_path:
        lines.append(
            "- **Partial Patch Pre-Applied**: Yes (already sanitized by scope_guard; review and finish remaining work)."
        )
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
    )
