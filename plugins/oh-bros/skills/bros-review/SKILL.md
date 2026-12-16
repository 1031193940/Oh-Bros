---
name: bros-review
description: >-
  ONLY activate when the user explicitly invokes `/bros-review` (or explicitly
  requests an Oh-Bros review). Do NOT auto-trigger; without an explicit command,
  handle the request directly with the selected Antigravity model. Review a
  candidate, integrated branch or workspace diff independently across model
  families. Use `bros-orchestrate` for implementation and `bros-interrogate`
  for design challenges.
---

# Oh-Bros blind review

> Run only on explicit `/bros-review` or inside an explicitly invoked Oh-Bros workflow.
> Standalone `/bros-review` is report-only. Allow no edits, write tasks or apply operations. Report failed checks, scope violations or tampering and stop. End standalone reviews at step 4.

1. **Select the target.** Call `oh_bros_discover`, then `oh_bros_prepare` with `role="verify_review"`, `access="read_only"` and `review_target="<task_id>"` for a candidate, `review_target="workspace_diff"` for direct host edits or `review_target="integration"` for an accepted batch. 在 `summary` 中用 10–30 字的中文短句说明审查内容。 A `review_paths` shard is a scoped audit. Only full unsharded integration review counts toward `review_ok`.

2. **Choose reviewers (R-IQ).** Use one independent cross-family flagship at high effort for low/medium/high, two blocking flagships from distinct families at xhigh for critical. Exclude writer families and the host for host edits. Never downgrade to a weaker reviewer. Report `review_independence: degraded` if unavailable. Check receipt family, tier and effort, then execute each reviewer as directed by its receipt.

3. **Read the blind pack.** Start with the supplied diff, sanitized spec and observed checks. Inspect integration proof where applicable. Exclude author identity and self-reports. Limit exploratory reads to 10 files. Read omitted P0/P1 files only in the authorized target tree. If unavailable, list the gaps and report `unverified`. For a truncated spec, read the full criteria and cite each ID with its path on one line, e.g. `criterion: AC-0001 src/app.py:4`.

4. **Report evidence.** Cite inspected changed paths, invariants and gaps in `## Summary`. End it with `Verdict: <pass|fail|unverified>` on its own line. Choose one verdict. Use `unverified` for insufficient evidence. Under `## Findings`, cite `path:line` and a repro, violated contract or missing check per issue, or write only `- none`. Claim a pass only after verifying `review_verdict=pass` and `review_coverage_ok=true` in `result_json` → `observed` via `oh-bros status --run-id <run_id> --json`.

5. **Rule 11 severity and re-review.** In authorized repairs, send blocker/high findings to the writer for fixes and retesting. Fix medium issues or document deferral where permitted. Style and speculation never block. Use `review_mode="auto"` for eligible deltas. Reopen the full diff on contract or risk changes. Stop on `review_convergence_needs_decision` for adjudication. For unsharded integration, `override_reason` permits an extra round only. Verify checks and reviews before `oh-bros apply`. Require confirmation unless explicitly pre-authorized by name with clean Rule 3 gates.
