---
name: bros-orchestrate
description: >-
  ONLY activate when the user explicitly invokes `/bros-orchestrate` (or explicitly
  requests Oh-Bros orchestration). Do NOT auto-trigger; without an explicit command,
  handle the request directly with the selected Antigravity model. Once invoked,
  coordinate isolated Oh-Bros workers for multi-file changes or medium, high or
  critical risk. Use `bros-review` for a standalone diff review.
---

# Oh-Bros orchestration

> **Explicit invocation required**: Do NOT use this skill unless the user explicitly invokes `/bros-orchestrate` (or explicitly asks to use Oh-Bros). Never auto-trigger or load it on your own; for an ordinary Antigravity conversation, handle the request directly with the conversation's currently selected model.
> **M3.** `review.threat_model` default: `local_trusted_host`.
> Decision 3 halts at 2/3 rounds or 2.5x non-test growth (`review_convergence_needs_decision`).
> Use `override_reason` or `adjudicate_findings`.
> `review_mode="auto"` Delta only when eligible; `"delta"` errors.

## Triage and routing

Call `oh_bros_discover` first. Use its `fam` index to select healthy routes by actual model family. Omit `agent`, `model` and `tier` to use policy defaults across `FAST`, `STANDARD` and `DEEP` lanes. Handle simple lookups directly. Use the Fast Path for trivial low-risk single-file edits of ≤50 lines except for explicitly authorized `/bros-bugfix` repairs, which require orchestration and independent review.

| Role × risk | Low / medium | High | Critical |
| --- | --- | --- | --- |
| `explore` (read-only) | workhorse (medium) | flagship (high) | flagship (xhigh) |
| `design`, `implement`, `verify_review` | flagship (high) | flagship (high) | flagship (xhigh) |
| `verify_ui` | workhorse (default) | flagship (default) | flagship (default) |

Size a lean Michelin squad. Assign one writer per disjoint module. Add an `explore` worker only for a specific missing fact that changes the implementation decision. Reserve `competing_group` for independent solutions to high-uncertainty problems. Use one Stage 0 `contract_stage` when parallel writers depend on a shared interface.

## Contract and dispatch

1. Lock executable `acceptance_criteria`, `frozen_paths` and `non_goals`. Assign each writer a `write_scope` and serialize overlaps with `depends_on`. For a bugfix, reproduce with a frozen `expect_red` test, verify the fix with `red_to_green`, then run the repository's `path_gates`.
2. Start from the compact ContextPack (20 KB default text budget). Use the supplied target files, symbols, callers, checks and baseline excerpts. Read additional source only to fill gaps.
3. Prepare a single worker with `oh_bros_prepare` or a dependency graph with `oh_bros_prepare_dag`. 调用 `oh_bros_prepare` 时，用 10–30 字的中文短句概括任务要做的事，填入 `summary` 供仪表盘展示。调用 `oh_bros_prepare_dag` 时，为 `contract_stage` 和每个切片分别填写。
4. For a CLI worker, run the returned `oh-bros exec <task_id>` in the background and wait for completion. For a native worker, pass the `lease_token`, `expected_attempt` and `expected_revision` from its prepare or continue/reroute receipt into `oh_bros_native_ack`. Keep the replacement credentials from the ack receipt for heartbeats and `oh_bros_report_submit`. Pass `[oh-bros task=<task_id>]` and the allocated `worktree_path` when present, then call `oh_bros_report_submit`. Never invoke external agent CLIs directly or dispatch recursively from workers.
5. Run DAG waves with `oh-bros run <plan_file>` and recover interrupted runs with `oh-bros resume <run_id>`. Autonomous execution operates on isolated branches. Escalate one-way decisions, conflicts and scope or tampering violations before proceeding.

## Inspect and decide

Inspect `oh_bros_status` for observed diffs, check exits, scope violations, open questions and final effective risk. Use `oh_bros_artifact(ref, offset, limit)` for details. On hosts with 12 KB artifact pages and a 16 KB response budget, request 12 KB at a time. With the 2,800-byte default and 4 KiB response cap, expect smaller pages. Follow `next_offset` until null to cover the requested diff.

The `max_tool_calls` baseline defaults to 35 for review/UI, 45 for explore/design and 75 for implement; adaptive mode weights parallel `read`/`grep`/`glob` batches into work units and `.oh-bros.yaml` `tool_budget` selects `adaptive`/`shadow`/`legacy`. Enforcement is live for streaming CLI and ACP turns, buffered for buffered CLI, and observation-only for Generic/Native transports. A read-only budget abort runs one zero-tool fenced wrap-up turn and lands in `NEEDS_DECISION`; write aborts stay `INTERRUPTED` and never salvage. DAG/decide can override `max_tool_calls`, `reset_max_tool_calls`, and return `tool_budget_hint`; the `same_root_cause_x2` gate still applies because a budget-only reroute is not a spec revision. Avoid routinely setting `max_tool_calls=0` (disables the guard). Three recognized sandbox failures before any successful tool call abort the attempt early. Diagnose the sandbox before retrying.

- Use `oh_bros_decide` with `continue` for a scoped fix. Give the failed check and expected change. A supported same-session resume sends a delta only (scope and latest feedback). A fresh session needs the full brief. Stop at `max_continues=2` or after two consecutive identical deterministic failures (`same_cause`).
- Use `reroute` for a channel outage and `rework_reason` for quality rework. Record reversible in-scope choices as `assumption:` under Open Questions. Escalate irreversible changes to the user.
- For `/bros-bugfix` local delivery, use one isolated writer. Skip automatic DAG integration and write-task acceptance, which can create internal commits. Return the candidate to the host for review and delivery.
- For standard integration, accept writes into the integration worktree. The DAG runtime finalizes its batch automatically. `integrate_batch` is NOT a standalone interactive MCP tool. Finalize an interactive deferred wave with a non-deferred final **write-task** `oh_bros_decide(decision="accept", defer_integration_verify=False)` because accepting a read-only task produces no new merge and triggers 0 integration checks per `integrator.py`.

## Review and delivery

Follow `bros-review` for a full unsharded review. Use the writer task ID for the complete uncommitted `/bros-bugfix` candidate, `review_target="integration"` for standard integration, or `review_target="workspace_diff"` for direct host edits inside an explicitly invoked Oh-Bros workflow. Low/medium/high require one independent cross-family flagship review. Critical risk cannot be downgraded and requires two blocking reviews from distinct eligible families at xhigh effort. Verify frozen checks and review coverage against the final effective risk. Present observed changes, check results, open questions and apply status. Obtain explicit user confirmation before running `oh-bros apply`.
