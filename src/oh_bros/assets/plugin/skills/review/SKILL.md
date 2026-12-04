---
name: oh-bros-review
description: >-
  Run an independent cross-family blind code review via Oh-Bros. Use when reviewing
  candidate diffs, integrated branch diffs, or workspace diffs containing orchestrator
  edits without author anchoring bias.
---

# Oh-Bros Cross-Family Blind Review (M2)

1. Prepare a read-only review task via `oh_bros_prepare` with:
   - `role="verify_review"`
   - `access="read_only"`
   - `review_target`:
     - `"integration"` — review the integrated total diff across accepted write tasks (recommended default for medium-risk runs);
     - `"workspace_diff"` — review uncommitted/new changes in the main `project_root` (required whenever Antigravity directly edits core source files; automatically excludes `"google"` plus any integrated implementer families);
     - `"<task_id>"` — per-task blind review for high-risk changes.
2. `oh_bros_prepare` automatically generates a **sanitized blind review pack** (stripping implementer `agent_id`, `model`, `family`, and self-reported summary) and automatically populates `exclude_families` with every implementer's true model family.
3. Keep the first pass strictly blind and use only the observed diff and checks. Discard style preferences without concrete impact. Require `path:line` and one kind per finding (max 10 findings ordered by severity).
   - `counterexample` includes a concrete repro command, input, or execution trace.
   - `gate` identifies a failing check, violated invariant, or contract breach.
   - `missing_evidence` identifies a critical risk or path without observed verification.
4. In `## Summary`, end with `pass` for verified sign-off, `fail` for a refuted sign-off, or `unverified` for missing critical evidence. On `medium` or `high` risk reviews with zero findings, list the paths and invariants inspected and any unverified gaps.
5. The orchestrator adjudicates conflicts using `observed` evidence and consults `claimed.summary` only at this stage. One reproducible in-scope counterexample refutes sign-off regardless of approvals. Never use majority voting or direct implementer–reviewer debate. Escalate blocking trade-offs to the user.
6. When the same finding recurs at least twice, turn it into a deterministic `acceptance_criteria.check`.
