---
name: bros-review
description: >-
  Run an independent cross-family blind code review via Oh-Bros. Use when reviewing
  candidate diffs, integrated branch diffs, or workspace diffs containing orchestrator
  edits without author anchoring bias. Don't use for open-ended architecture proposals
  or multi-file implementation — redirect those to `bros-orchestrate`. For adversarial
  design/RFC/architecture falsification or verified-only stress-testing without
  release-gate binding, use `bros-interrogate`.
---

# Oh-Bros Cross-Family Blind Review (v0.5 · High-Speed High-Catch Edition)

> **When NOT to Use**: Do not use `bros-review` for greenfield architecture proposals, RFC design debates, or multi-file feature implementation — redirect those to `bros-orchestrate` (read-only architecture falsification / implementation workflows). For adversarial design/RFC/architecture falsification or verified-only stress-testing without release-gate binding, use `bros-interrogate` instead.

1. **Shift-Left Pre-Gate & Target Selection**: First enforce the Shift-Left pre-gate (`should_dispatch_blind_review`) — do NOT dispatch a blind review while deterministic checks are red or while scope, revert, reparse, head-moved, or test-tampering violations remain unresolved. Once deterministic verification is clean (or overlapped with `integrate_batch`), prepare read-only review task(s) via `oh_bros_prepare` with:
   - `role="verify_review"`
   - 准备盲审任务时，在 `summary` 中用 10–30 字的中文短句说明要审查的内容，例如“审查任务重试时的摘要保留逻辑”。
   - `access="read_only"`
   - `review_target`:
     - `"integration"` — review the integrated total diff across accepted write tasks (recommended default, overlapped with batch verification);
     - `"workspace_diff"` — review uncommitted/new changes in the main `project_root` (required whenever Antigravity directly edits core source files; automatically excludes the host family plus any integrated implementer families);
     - `"<task_id>"` — per-task blind review for high-risk or critical changes.
   - **Lane-aware multi-family dispatch (`plan_review_dispatch`)**:
     - `FAST` (`low` risk with checks & localized scope): 1 blocking cross-family flagship reviewer (`delay_s=0`).
     - `STANDARD` (`medium` risk): 1 blocking cross-family flagship primary + 1 hedged cross-family 2nd reviewer (`blocking=False`, `delay_s=15s`).
     - `DEEP` (`high` / `critical` risk): 2 blocking cross-family flagship reviewers in parallel (`delay_s=0`, `xhigh` effort; `critical` is non-waivable).
   - **Sharded review caveat (`review_paths`)**: Passing `review_paths` creates a sharded review that produces a **scoped sub-audit ONLY** (partial coverage for very large diffs). Sharded `review_paths` sub-audits NEVER satisfy the Release Gate `review_ok` requirement on their own — `oh-bros apply` requires a **full unsharded `integration` review** (`review_target="integration"` without `review_paths`) to earn Release Gate `review_ok` (whereas `review_target="workspace_diff"` is for standalone/pre-commit Stop-hook review of direct orchestrator workspace edits).
2. **64KB+64KB Self-Contained Blind Review Pack & Warm ACP Transport**: `oh_bros_prepare` automatically generates a **sanitized blind review pack** (stripping implementer `agent_id`, `model`, `family`, and self-reported summary), automatically populates `exclude_families` with every implementer's true model family, orders diff sections by risk priority (`≤64KB`), and appends a sanitized `## Self-Contained Review Context` (`≤64KB`) with enclosing AST function/class bodies, 1-hop reverse callers, and matching test files. Warm ACP transports (`ACPTransportPool`) reuse the initialized process (`process_warm_hit=True`) while ALWAYS opening a fresh stateless `session/new` (`session_resume_hit=False`) so anti-anchoring independence is never compromised.

> **Strong Cross-Family Flagship Reviewer Policy (`R-IQ`)**: Under v0.5 `R-IQ`, `verify_review` is locked to **`flagship` tier + `≥ high` reasoning effort** across all lanes (`FAST`, `STANDARD`, `DEEP`, and `xhigh` on `high`/`critical`). Always prefer strong flagship cross-family independent reviewers (or parallel multi-family blind review when independent families are healthy) and strictly avoid relying on a weaker fast/flash model alone; NEVER downgrade `verify_review` to a weaker `fast`/`flash` tier — if no cross-family flagship reviewer is healthy, escalate or flag `review_independence: degraded` instead of downgrading review tier.

3. **Diff-First Execution & Bounded Reads**: Keep the first pass strictly blind and diff-first: start with the embedded diff and self-contained context in the pack first, limit exploratory repository file reads to at most 10 files so the review stays focused within budget, and rely only on the observed diff and checks. Discard style preferences without concrete impact. Require `path:line` and one kind per finding (max 10 findings ordered by severity):
   - `counterexample` includes a concrete repro command, input, or execution trace.
   - `gate` identifies a failing check, violated invariant, or contract breach.
   - `missing_evidence` identifies a critical risk or path without observed verification.
4. **Evidence-Gated Verdicts & Early-Stop Protocol**: In `## Summary`, end with `pass` for verified sign-off, `fail` for a refuted sign-off, or `unverified` for missing critical evidence, and list the paths and invariants inspected plus any unverified gaps.
   - **Evidence floor (`evaluate_review_evidence`)**: Any `pass`/`approve` verdict lacking cited inspected paths/invariants — OR issued on a truncated diff with `tool_use_count == 0` — is automatically downgraded to `unverified` and MUST NEVER cancel a running peer.
   - **Early-stop (`evaluate_early_stop`)**: Any completed reviewer with a concrete `blocker`/`high` finding (`path:line` + counterexample/evidence) immediately triggers `cancel_peers_and_fix`. For `high` and `critical` risk, a single `pass` NEVER early-stops — approval requires `≥2` distinct verified cross-family passes.
5. **Step 5: Rule 11 Severity-Gated Adjudication & Stateless Delta Re-Review**: The orchestrator adjudicates findings strictly by severity using `observed` evidence (consulting `claimed.summary` only at this stage):
   - **`blocker` / `high`**: MUST be fixed and re-verified with observed evidence before delivery; one reproducible in-scope counterexample refutes sign-off regardless of approvals.
   - **`medium`**: MUST be explicitly adjudicated (either fixed and re-verified, or waived with a concrete tracked rationale in the final report).
   - **`low` / style nitpicks**: never block delivery on unverified style preferences; avoid majority voting or direct implementer–reviewer debate, and escalate irreversible trade-offs to the user.
   - **Stateless Delta Re-Review (`check_delta_rereview_eligibility`)**: After fixing findings, a fast delta re-review (`session_mode="fresh_stateless"` — never resuming prior reviewer transcript) is eligible ONLY on round 1 when `spec_digest` is unchanged, delta files are a subset of prior files, `delta_loc ≤ 60`, prior review was full unsharded with `≤ 3` findings, risk is not `critical`, AST ratchet emits zero `A1`/`A2`/`A3`/`A5` triggers on the delta, and no new high/blocker appeared (pack includes prior findings + delta diff + enclosing cumulative `base..HEAD` hunks + `red_to_green` proof). Round 2+ or any ineligible delta escalates automatically to `full_cumulative_review` on a different cross-family reviewer.
6. **Step 6: Final Delivery Gate & Recurring-Finding Promotion**: Verify the hard delivery gate (`check_delivery_gate`: `verification_delivered ≥ required_review(risk_effective_final)` across all `S1–S7`, `T1–T7`, and `A1–A6` ratchets), full batch integration verification (`integrate_batch`), and Release Gate `review_ok` status before `oh-bros apply`. Whenever the same finding recurs at least twice (`≥2` occurrences), promote it into a deterministic `acceptance_criteria.check` (or `.oh-bros.yaml` gate).
