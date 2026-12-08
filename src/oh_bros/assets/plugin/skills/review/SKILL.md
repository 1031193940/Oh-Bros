---
name: oh-bros-review
description: >-
  Run an independent cross-family blind code review via Oh-Bros. Use when reviewing
  candidate diffs, integrated branch diffs, or workspace diffs containing orchestrator
  edits without author anchoring bias. Don't use for open-ended architecture proposals
  or multi-file implementation — redirect those to `oh-bros-orchestrate`.
---

# Oh-Bros Cross-Family Blind Review (v0.3)

> **When NOT to Use**: Do not use `oh-bros-review` for greenfield architecture proposals, RFC design debates, or multi-file feature implementation — redirect those to `oh-bros-orchestrate` (read-only architecture falsification / implementation workflows).

1. Prepare a read-only review task via `oh_bros_prepare` with:
   - `role="verify_review"`
   - `access="read_only"`
   - `review_target`:
     - `"integration"` — review the integrated total diff across accepted write tasks (recommended default for medium-risk runs);
     - `"workspace_diff"` — review uncommitted/new changes in the main `project_root` (required whenever Antigravity directly edits core source files; automatically excludes the host family plus any integrated implementer families);
     - `"<task_id>"` — per-task blind review for high-risk changes.
   - **Sharded review caveat (`review_paths`)**: Passing `review_paths` creates a sharded review that produces a **scoped sub-audit ONLY** (partial coverage for very large diffs). Sharded `review_paths` sub-audits NEVER satisfy the Release Gate `review_ok` requirement on their own — `oh-bros apply` requires a **full unsharded `integration` review** (`review_target="integration"` without `review_paths`) to earn Release Gate `review_ok` (whereas `review_target="workspace_diff"` is for standalone/pre-commit Stop-hook review of direct orchestrator workspace edits).
2. `oh_bros_prepare` automatically generates a **sanitized blind review pack** (stripping implementer `agent_id`, `model`, `family`, and self-reported summary) and automatically populates `exclude_families` with every implementer's true model family.

> **Strong Cross-Family Reviewer Policy**: For `medium` and `high` risk changes, prefer strong flagship cross-family reviewers (or parallel multi-family blind review when independent families are healthy) rather than relying solely on a weaker fast/flash model alone; use a fast/flash reviewer only as a fallback or secondary complement.

3. Keep the first pass strictly blind and diff-first: start with the embedded diff in the pack first, limit exploratory repository file reads to at most 10 files so the review stays focused within budget, and rely only on the observed diff and checks. Discard style preferences without concrete impact. Require `path:line` and one kind per finding (max 10 findings ordered by severity).
   - `counterexample` includes a concrete repro command, input, or execution trace.
   - `gate` identifies a failing check, violated invariant, or contract breach.
   - `missing_evidence` identifies a critical risk or path without observed verification.
4. In `## Summary`, end with `pass` for verified sign-off, `fail` for a refuted sign-off, or `unverified` for missing critical evidence. On `medium` or `high` risk reviews with zero findings, list the paths and invariants inspected and any unverified gaps.
5. **Step 5: Rule 11 Severity-Gated Adjudication**: The orchestrator adjudicates findings strictly by severity using `observed` evidence (consulting `claimed.summary` only at this stage):
   - **`blocker` / `high`**: MUST be fixed and re-verified with observed evidence before delivery; one reproducible in-scope counterexample refutes sign-off regardless of approvals.
   - **`medium`**: MUST be explicitly adjudicated (either fixed and re-verified, or waived with a concrete tracked rationale in the final report).
   - **`low` / style nitpicks**: never block delivery on unverified style preferences; avoid majority voting or direct implementer–reviewer debate, and escalate irreversible trade-offs to the user.
6. **Step 6: Final Report & Recurring-Finding Promotion**: Present the verified review verdict, resolved vs waived findings, and Release Gate `review_ok` status. Whenever the same finding recurs at least twice (`≥2` occurrences), promote it into a deterministic `acceptance_criteria.check` (or `.oh-bros.yaml` gate).
