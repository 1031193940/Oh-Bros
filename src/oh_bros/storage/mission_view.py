"""Render a compact, human-centric MISSION.md view for a workflow run."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from oh_bros.storage.artifacts import write_text_atomic


def render_mission_markdown(
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
) -> str:
    lines: list[str] = [
        f"# Oh-Bros Mission: `{run['run_id']}`",
        "",
        f"- **Objective**: {run.get('objective') or '(unspecified)'}",
        f"- **Project**: `{run.get('project_root')}`",
        f"- **Base Commit**: `{run.get('base_commit') or 'non-git'}`",
        f"- **Status**: `{run.get('status')}` (Updated: `{run.get('updated_at')}`)",
        "",
        "## 1. Tasks & Verification",
        "",
        "| Task | Role | Agent (Family) | State | Attempt | Digest |",
        "| :--- | :--- | :--- | :--- | :---: | :--- |",
    ]

    open_questions: list[str] = []
    changed_files: set[str] = set()

    for t in tasks:
        digest = (t.get("digest") or "").replace("\n", " ").replace("|", "/")[:120]
        lines.append(
            f"| `{t['task_id']}` | `{t['role']}` | `{t['agent_id']}` (`{t['family']}`) | `{t['state']}` | {t['attempt']} | {digest} |"
        )
        if t.get("result_json"):
            try:
                res = json.loads(t["result_json"])
                for q in res.get("claimed", {}).get("open_questions", []):
                    open_questions.append(f"- [`{t['task_id']}`] {q}")
                for f in res.get("observed", {}).get("diff_files", []):
                    changed_files.add(f)
                for f in res.get("observed", {}).get("untracked_files", []):
                    changed_files.add(f)
            except Exception:
                pass

    lines.extend(["", "## 2. Changed Files (Observed)", ""])
    if changed_files:
        for f in sorted(changed_files):
            lines.append(f"- `{f}`")
    else:
        lines.append("- *(none yet)*")

    lines.extend(["", "## 3. Open Questions / Decisions Needed", ""])
    if open_questions:
        lines.extend(open_questions)
    else:
        lines.append("- *(none)*")

    if breakers:
        open_b = [b for b in breakers if b.get("state") != "closed"]
        if open_b:
            lines.extend(["", "## 4. Active Agent Alerts / Circuit Breakers", ""])
            for b in open_b:
                rem = f" — Action: `{b['remediation']}`" if b.get("remediation") else ""
                lines.append(
                    f"- **`{b['key']}`**: `{b['state']}` (`{b.get('failure_kind')}`): {b.get('reason')}{rem}"
                )

    return "\n".join(lines) + "\n"


def update_mission_file(
    run_dir: Path,
    *,
    run: dict[str, Any],
    tasks: list[dict[str, Any]],
    breakers: list[dict[str, Any]] | None = None,
) -> Path:
    content = render_mission_markdown(run=run, tasks=tasks, breakers=breakers)
    return write_text_atomic(run_dir / "MISSION.md", content)
