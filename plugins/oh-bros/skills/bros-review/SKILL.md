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

> **Explicit invocation only**: Use `bros-review` (including `workspace_diff` review) only when explicitly invoked via `/bros-review` or inside an explicitly invoked Oh-Bros workflow.
> **M3.** `review.threat_model` default: `local_trusted_host`.
> Decision 3 halts at 2/3 rounds or 2.5x non-test growth (`review_convergence_needs_decision`).
> Use `override_reason` or `adjudicate_findings`.
> `review_mode="auto"` Delta only when eligible; `"delta"` errors.

1. **Select the target.** Resolve failing deterministic checks and scope or tampering violations. Discover the roster with `oh_bros_discover`, then call `oh_bros_prepare` with `role="verify_review"` and `access="read_only"`. 在 `summary` 中用 10–30 字的中文短句说明审查内容。 Use a task ID for a candidate, `review_target="workspace_diff"` for direct host edits, or `review_target="integration"` for the accepted batch. A `review_paths` shard is a scoped audit. The release gate requires a full unsharded integration review for `review_ok`.

2. **Choose independent families (R-IQ).** For low/medium/high, use one independent cross-family flagship reviewer at high effort. Only critical requires two blocking flagship reviews at xhigh effort from distinct eligible families. Exclude the implementers' actual model families and, for host edits, the host family. Never downgrade to a weaker reviewer. Report `review_independence: degraded` if an independent flagship is unavailable.

3. **Read the blind pack.** Start with the sanitized spec (≤12 KB), prioritized diff (≤64 KB) and modified-file context (≤24 KB). These text budgets count characters. Inspect the included integration proof for an integration review. Keep author identity and self-reported conclusions out of the brief. Inspect omitted hunks when truncation affects a verdict.

4. **Report evidence.** Cite `path:line` and a reproducer, violated contract or missing check for each finding. Prioritize observable bugs, security issues and concrete maintenance costs. End `## Summary` with `pass`, `fail` or `unverified`, recording the inspected paths, invariants and remaining gaps.

5. **Rule 11 severity and re-review.** Fix every blocker/high finding and rerun the affected checks. Prefer a lightweight delta re-review using `git diff <reviewed-commit> <fixed-commit>`, the prior findings and new check results. Reopen the cumulative diff if the fix changes the contract or touches additional risk. Fix medium findings or record a tracked rationale. Low-impact style concerns and speculative extreme edge cases never block delivery or trigger another round. Verify full integration checks and required reviews before seeking user confirmation for `oh-bros apply`.
