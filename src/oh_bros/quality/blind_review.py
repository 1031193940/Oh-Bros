"""Code-level blind review pack builder that strips author identity, family, and self-reported summary."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

from oh_bros.contracts import AccessMode, TaskBrief
from oh_bros.discovery.engine import resolve_host_native_family
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger, validate_run_id
from oh_bros.workspace.isolation import (
    _run_git,
    detect_git_repo,
    is_reparse_or_symlink,
    snapshot_directory_hashes,
)

# Legacy default for callers without native host information.
WORKSPACE_DIFF_IMPLICIT_FAMILY = "google"
_MAX_UNTRACKED_FILE_BYTES = 64_000
_MAX_DIFF_CHARS = 24_000
_SKIP_DIRS = {".git", ".venv", "node_modules", "__pycache__", ".oh-bros-cargo-target"}
_TARGET_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]")

# Sanitize any accidental author/model fingerprints in commit headers or diff headers
_REDACT_PATTERNS = [
    re.compile(r"(?i)\b(claude[- ]?code|claude[- ]?opus[^\s]*|claude[- ]?sonnet[^\s]*|codex|gpt-6[^\s]*|deepseek[- ]?harness|antigravity)\b"),
    re.compile(r"(?im)^Author:.*$"),
    re.compile(r"(?im)^Co-Authored-By:.*$"),
    re.compile(r"(?im)^(?:Agent|Model|Family|Implementer|Generated[- ]By|Claimed[- ]Summary)\s*:.*$"),
]


@dataclass
class BlindReviewPack:
    pack_path: Path
    implementer_families: list[str] = field(default_factory=list)
    diff_files_count: int = 0


def compute_spec_digest(briefs: list[TaskBrief]) -> str:
    """Deterministic 12-char sha1 over the selected tasks' acceptance criteria, non-goals and frozen paths.

    Binds a review verdict to the exact specification it judged (lightweight release binding): any AC change
    yields a different digest, so a stale review cannot silently vouch for a revised spec.
    """
    payload = [
        {
            "acceptance_criteria": [
                {"id": ac.id, "text": ac.text, "check": ac.check or ""} for ac in b.acceptance_criteria
            ],
            "non_goals": list(b.non_goals),
            "frozen_paths": sorted(b.frozen_paths),
        }
        for b in briefs
    ]
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    return hashlib.sha1(canonical.encode("utf-8")).hexdigest()[:12]


def _sanitize_text(text: str) -> str:
    out = text
    for pat in _REDACT_PATTERNS:
        out = pat.sub("[REDACTED_AUTHOR]", out)
    return out


def _is_probably_binary(data: bytes) -> bool:
    return b"\0" in data[:8000]


def _add_file_section(rel: str, data: bytes) -> str:
    """Render one untracked/new file as a unified add-file diff section."""
    header = f"diff --git a/{rel} b/{rel}\nnew file mode 100644\n--- /dev/null\n+++ b/{rel}\n"
    if _is_probably_binary(data):
        return header + f"Binary file {rel} ({len(data)} bytes) not shown\n"
    text = data[:_MAX_UNTRACKED_FILE_BYTES].decode("utf-8", errors="replace")
    lines = text.splitlines()
    body = "".join(f"+{line}\n" for line in lines)
    truncated = "\\ (truncated)\n" if len(data) > _MAX_UNTRACKED_FILE_BYTES else ""
    return header + f"@@ -0,0 +1,{len(lines)} @@\n" + body + truncated


def _workspace_diff_git(project_root: Path) -> tuple[str, set[str]]:
    files: set[str] = set()
    tracked = _run_git(project_root, ["-c", "core.quotePath=false", "diff", "--ignore-cr-at-eol", "HEAD"]).stdout or ""
    names = _run_git(project_root, ["-c", "core.quotePath=false", "diff", "--name-only", "-z", "HEAD"]).stdout or ""
    files.update(n for n in names.split("\0") if n)
    untracked_raw = _run_git(
        project_root, ["-c", "core.quotePath=false", "ls-files", "-z", "--others", "--exclude-standard"]
    ).stdout or ""
    sections: list[str] = [tracked] if tracked else []
    budget = _MAX_DIFF_CHARS
    for rel in sorted(n for n in untracked_raw.split("\0") if n):
        if rel.split("/", 1)[0] in _SKIP_DIRS:
            continue
        full = project_root / rel
        if is_reparse_or_symlink(full) or not full.is_file():
            continue
        files.add(rel)
        if budget <= 0:
            continue
        try:
            data = full.read_bytes()
        except OSError:
            continue
        section = _add_file_section(rel, data)
        budget -= len(section)
        sections.append(section)
    return "\n".join(sections), files


def _workspace_diff_snapshot(project_root: Path, baseline: Path | None) -> tuple[str, set[str]]:
    import difflib

    current = {k: v for k, v in snapshot_directory_hashes(project_root).items() if k.split("/", 1)[0] not in _SKIP_DIRS}
    if baseline is None or not baseline.is_dir():
        listing = "\n".join(f"# workspace file: {rel}" for rel in sorted(current))
        return listing, set(current)
    before = {k: v for k, v in snapshot_directory_hashes(baseline).items() if k.split("/", 1)[0] not in _SKIP_DIRS}
    sections: list[str] = []
    files: set[str] = set()
    budget = _MAX_DIFF_CHARS
    for rel in sorted(before.keys() | current.keys()):
        if before.get(rel) == current.get(rel):
            continue
        files.add(rel)
        if budget <= 0:
            continue
        old = (baseline / rel).read_bytes() if rel in before else b""
        new = (project_root / rel).read_bytes() if rel in current else b""
        if _is_probably_binary(old) or _is_probably_binary(new):
            section = f"diff --git a/{rel} b/{rel}\nBinary file {rel} changed\n"
        else:
            diff = difflib.unified_diff(
                old.decode("utf-8", errors="replace").splitlines(),
                new.decode("utf-8", errors="replace").splitlines(),
                fromfile="/dev/null" if rel not in before else f"a/{rel}",
                tofile="/dev/null" if rel not in current else f"b/{rel}",
                lineterm="",
            )
            section = f"diff --git a/{rel} b/{rel}\n" + "\n".join(diff) + "\n"
        budget -= len(section)
        sections.append(section)
    return "\n".join(sections), files


def build_blind_review_pack(
    run_id: str,
    *,
    target: str = "integration",  # "integration" | "workspace_diff" | specific task_id
    ledger: Ledger,
    paths: OhBrosPaths | None = None,
) -> BlindReviewPack:
    """Build a sanitized blind review pack containing ONLY spec, observed diff, and observed checks.

    STRICTLY EXCLUDES: implementer `agent_id`, `model`, `family`, `claimed.summary`, and reasoning trace.
    """
    paths = paths or resolve_paths()
    validate_run_id(run_id)
    run_row = ledger.get_run(run_id)
    if run_row is None:
        raise KeyError(f"Run '{run_id}' not found.")

    tasks = ledger.list_tasks(run_id)
    run_dir = paths.runs_dir / run_id
    implementer_families: set[str] = set()
    goals: list[str] = []
    ac_lines: list[str] = []
    non_goals: list[str] = []
    observed_blocks: list[str] = []
    diff_text = ""
    diff_files: set[str] = set()

    if target == "integration":
        # Only what actually landed on the integration branch (never merely `succeeded` work).
        merged_ids = {row["task_id"] for row in ledger.list_integrations(run_id) if row["status"] == "merged"}
        selected_tasks = [
            t for t in tasks
            if t["task_id"] in merged_ids
            and t.get("integrated")
            and TaskBrief.model_validate_json(t["brief_json"]).access == AccessMode.WRITE
        ]
        # Compute integrated total diff if integration worktree exists
        int_wt_str = run_row.get("integration_worktree")
        base_commit = run_row.get("base_commit")
        if int_wt_str and Path(int_wt_str).exists() and base_commit:
            int_wt = Path(int_wt_str)
            diff_text = _run_git(int_wt, ["diff", "--ignore-cr-at-eol", str(base_commit), "HEAD"]).stdout or ""
            names = (_run_git(int_wt, ["diff", "--name-only", str(base_commit), "HEAD"]).stdout or "").splitlines()
            diff_files.update(n.strip() for n in names if n.strip())
    elif target == "workspace_diff":
        # Player-Coach Module A: review the LIVE workspace (direct native edits + integrated changes).
        project_root = Path(run_row["project_root"])
        implementer_families.add(resolve_host_native_family(paths)[0])
        is_git, toplevel, _ = detect_git_repo(project_root)
        if is_git and toplevel:
            diff_text, ws_files = _workspace_diff_git(toplevel)
        else:
            diff_text, ws_files = _workspace_diff_snapshot(project_root, run_dir / "baseline_snapshot")
        diff_files.update(ws_files)
        selected_tasks = [
            t for t in tasks
            if t.get("integrated")
            and TaskBrief.model_validate_json(t["brief_json"]).access == AccessMode.WRITE
        ]
    else:
        selected_tasks = [t for t in tasks if t["task_id"] == target]
        if not selected_tasks:
            raise KeyError(f"Review target task '{target}' not found in run '{run_id}'.")

    selected_briefs: list[TaskBrief] = []
    for t in selected_tasks:
        implementer_families.add(str(t["family"]))
        brief = TaskBrief.model_validate_json(t["brief_json"])
        selected_briefs.append(brief)
        goals.append(f"- `{t['task_id']}`: {brief.goal}")
        for ac in brief.acceptance_criteria:
            ac_lines.append(f"- **{ac.id}**: {ac.text}" + (f" (`{ac.check}`)" if ac.check else ""))
        for ng in brief.non_goals:
            non_goals.append(f"- {ng}")

        if t.get("result_json"):
            res = json.loads(t["result_json"])
            obs = res.get("observed", {})
            diff_files.update(obs.get("diff_files", []))
            diff_files.update(obs.get("untracked_files", []))
            if not diff_text and target != "workspace_diff" and obs.get("diff_artifact_ref"):
                dp = Path(obs["diff_artifact_ref"])
                if dp.exists():
                    diff_text += f"\n# Task {t['task_id']} diff\n" + dp.read_text(encoding="utf-8", errors="replace")

            chk_summary = [
                f"{c['id']}={'PASS' if c['passed'] else 'FAIL'}(rc={c['exit_code']})"
                for c in obs.get("checks", [])
            ]
            observed_blocks.append(
                f"- `{t['task_id']}`: checks=[{', '.join(chk_summary) or 'none'}], "
                f"reverted_violations={len(obs.get('reverted_violations', []))}, "
                f"test_tampering={obs.get('test_tampering_detected', False)}, "
                f"newly_failed={obs.get('newly_failed_cases', [])}"
            )

    sanitized_diff = _sanitize_text(diff_text)[:_MAX_DIFF_CHARS]
    spec_digest = compute_spec_digest(selected_briefs)
    sections = [
        f"# Blind Review Pack (`run={run_id}`, `target={target}`)",
        "",
        f"- **Spec Digest**: `{spec_digest}`",
        "",
        "> Author identity, model family, and self-reported summaries have been intentionally stripped.",
        "> Evaluate strictly against the specification, observed diff, and observed verification evidence.",
        "> Report at most 10 evidence-backed findings ordered by severity (`blocker > high > medium > low`).",
        "",
        "## Objective & Task Goals",
        f"- **Run Objective**: {run_row.get('objective') or '(see task goals)'}",
        *(goals or ["- *(none)*"]),
        "",
        "## Acceptance Criteria",
        *(ac_lines or ["- *(none specified)*"]),
        "",
        "## Non-Goals",
        *(non_goals or ["- *(none)*"]),
        "",
        "## Observed Verification Evidence (Hub-Verified)",
        *(observed_blocks or ["- *(none)*"]),
        "",
        f"## Observed Diff ({len(diff_files)} file(s))",
        "```diff",
        sanitized_diff or "(empty diff)",
        "```",
        "",
    ]

    pack_path = run_dir / "reviews" / f"blind-{_TARGET_SAFE_RE.sub('_', target)[:80]}.md"
    write_text_atomic(pack_path, "\n".join(sections))
    return BlindReviewPack(
        pack_path=pack_path,
        implementer_families=sorted(implementer_families),
        diff_files_count=len(diff_files),
    )
