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

> Explicit invocation required. Do not use this workflow unless the user invokes `/bros-orchestrate` or explicitly requests Oh-Bros orchestration.
> `review.threat_model` defaults to `local_trusted_host`. `review_mode="auto"` uses eligible deltas. Explicit `"delta"` fails when ineligible.
> On `review_convergence_needs_decision`, stop, inspect and escalate the trigger. Record adjudications with `oh_bros_decide(adjudicate_findings=...)`. For an approved extra integration round, `override_reason` records why. Verify reviewer family, tier and effort on the receipt.

## Triage and routing

Call `oh_bros_discover` first. Use its `fam` index to select healthy routes by actual model family. Omit `agent`, `model` and `tier` to use policy defaults across `FAST`, `STANDARD` and `DEEP` lanes. Handle simple lookups directly. Use the Fast Path for trivial low-risk single-file edits of ≤50 lines except for explicitly authorized `/bros-bugfix` repairs, which require orchestration and independent review.

| Role × risk | Low / medium | High | Critical |
| --- | --- | --- | --- |
| `explore` (read-only) | workhorse (medium) | flagship (high) | flagship (xhigh) |
| `design`, `implement`, `verify_review` | flagship (high) | flagship (high) | flagship (xhigh) |
| `verify_ui` | workhorse (default) | flagship (default) | flagship (default) |

Keep the Michelin squad lean. Use one writer per disjoint module. Explore only facts that affect the decision. Use Stage 0 `contract_stage` for a shared interface.

## Contract and dispatch

1. Lock executable `acceptance_criteria`, `frozen_paths` and `non_goals`. Assign each writer a `write_scope` and serialize overlaps with `depends_on`. For a bugfix, reproduce with a frozen `expect_red` test, verify the fix with `red_to_green`, then run the repository's `path_gates`.
2. Start with the ContextPack (20 KB default). Read extra source only to fill gaps.
3. For one writer use `oh_bros_prepare(role="implement", access="write")` with `write_scope`. The default is read-only. For a DAG use `oh_bros_prepare_dag`. Stage 0 writes `contract_paths`. Stage 1 defaults to write and alone accepts `frozen_paths`. Both reject unknown fields. Use individual prepares for `non_goals`, `competing_group` alternatives or Stage 0 frozen paths. 每个任务、契约阶段和切片的 `summary` 用 10–30 字中文概括。
4. For a CLI worker, run the returned `oh-bros exec <task_id>` in the background and wait for completion. For a native worker, pass the `lease_token`, `expected_attempt` and `expected_revision` from its prepare or continue/reroute receipt into `oh_bros_native_ack`. Keep the replacement credentials from the ack receipt for heartbeats and `oh_bros_report_submit`. Pass `[oh-bros task=<task_id>]` and the allocated `worktree_path` when present, then call `oh_bros_report_submit`. Never invoke external agent CLIs directly or dispatch recursively from workers.
5. Run DAG waves with `oh-bros run <plan_file>` and recover interrupted runs with `oh-bros resume <run_id>`. Autonomous execution operates on isolated branches. Apply Rule 3 to one-way decisions. Escalate conflicts and scope or tampering violations.

## Inspect and decide

Inspect `oh_bros_status` for risk, issues and refs. Page `oh_bros_artifact` until `next_offset` is null. In `oh-bros status --run-id <run_id> --json`, parse the finished task's `result_json`. Match task ID and attempt. Check `observed.checks` for `mode`, `exit_code` and `passed`. A nonzero exit can pass `expect_red`.

`max_tool_calls` defaults to 35 for review/UI, 45 for explore/design and 75 for implement. In `.oh-bros.yaml`, `tool_budget` selects `adaptive` (weights parallel reads), `shadow` or `legacy`. Enforcement is live for streaming CLI/ACP, buffered for buffered CLI and observational for Generic/Native. Budget aborts give read-only tasks one zero-tool wrap-up and `NEEDS_DECISION`. Writes stay `INTERRUPTED` without salvage. DAG and decide support `max_tool_calls` overrides. Use `reset_max_tool_calls` on decide to restore defaults. Check `tool_budget_hint` before retrying. Budget changes alone cannot clear `same_root_cause_x2`. Avoid `max_tool_calls=0` (guard disabled). Three sandbox failures before any tool success abort early. Diagnose before retrying.

- Use `oh_bros_decide` with `continue` for a scoped fix. Give the failed check and expected change. A supported same-session resume sends a delta only (scope and latest feedback). A fresh session needs the full brief. Stop at `max_continues=2` or after two consecutive identical deterministic failures (`same_cause`).
- Use `reroute` for a channel outage and `rework_reason` for quality rework. Record reversible in-scope choices as `assumption:` under Open Questions. Escalate irreversible or uncontracted changes per Rule 3.
- For `/bros-bugfix` local delivery, use one isolated writer. Skip automatic DAG integration and write-task acceptance, which can create internal commits. Return the candidate to the host for review and delivery.
- For standard integration, DAG batches finalize automatically. `integrate_batch` is NOT a standalone interactive MCP tool. For one interactive write or the last merge of a deferred wave, use a non-deferred final **write-task** `oh_bros_decide(decision="accept", defer_integration_verify=False, verify_scope="full")` with the run ID, task ID and current revision. A read-only accept without a new merge runs no checks.
- Before integration review, confirm no `integration_error`, the task in `integration.merged`, no conflicts or pending dependencies, `verification_level="full"`, `verification_passed=true` and `verification_runs_count>0` when checks are required. If evidence is missing, stop and inspect the run. Never replay a committed accept.

## Review and delivery

Use `bros-review` for full unsharded review. Target the writer task ID for the full uncommitted `/bros-bugfix` candidate, `review_target="integration"` for integration or `review_target="workspace_diff"` for direct host edits. Final low/medium/high risk requires one independent cross-family flagship review. Critical needs two blocking reviews from distinct eligible families at xhigh. Never downgrade.

Require passing checks, intact frozen paths, blind reviews (`pass`, full coverage, 0 open blocker/high) and release gates (`allowed=true`, no `override_reason`). Stop and escalate failures, conflicts, scope/tampering flags, halts, unexpected risk ratchets, anomalies or uncontracted impacts. By default, show diff, checks, open questions and apply status for explicit user confirmation before `oh-bros apply` or other one-way acts. Run only explicitly pre-authorized named acts without reconfirming. Then report full results per Rule 3.
