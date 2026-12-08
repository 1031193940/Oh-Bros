---
name: oh-bros-orchestrate
description: >-
  Orchestrate multi-agent software engineering tasks via Oh-Bros. Use whenever a
  task benefits from discovering available coding agents (Claude Code, Codex,
  DeepSeek Harness, native subagents), splitting work by agent strengths, running
  isolated parallel workers, and synthesizing evidence-backed decisions. Don't use
  for trivial single-file edits (<=50 lines, low risk), pure Q&A, or standalone
  diff review (use `oh-bros-review`).
---

# Oh-Bros Orchestration Procedure (v0.3 · Player-Coach Edition)

## When NOT to Use
- **Don't use** for trivial single-file glue/config tweaks (`≤50` lines, low risk) — take the Fast Path directly.
- **Don't use** for standalone code review of an existing diff or branch — use `oh-bros-review`.
- **Don't use** for pure conceptual Q&A or read-only lookups that require no multi-agent coordination.

## 1. Discover Available Agents
Call `oh_bros_discover()` to obtain the live roster (`<200ms` incremental scan of newly installed, upgraded, or uninstalled agents, plus 3-state circuit breakers, true model families, and raw scorecards).
- Each agent lists `tiers` (`flagship` / `workhorse` / `fast` → one representative slug + count) and `channels` (`provider_channel → ok|open|nocred|down`). The top-level `fam` index maps each TRUE model family (`anthropic`, `openai`, `deepseek`, `google`, …) to healthy `agent@provider_channel` routes — e.g. Claude served via DSH's `github-copilot` channel counts as `anthropic`.
- The payload is capped at 4 KiB (`truncated: true` when degraded); page the full catalog via `oh_bros_artifact(roster_ref)`.
- If a breaker is `open` (`auth_expired` / `quota_exhausted`), surface its remediation hint and route along the ordered fallback chain.
- If the user just re-authenticated or topped up quota, call `oh_bros_discover(refresh=true, reset_breaker="<agent>")`.
- When the user wants to watch or steer the work visually, call `oh_bros_dashboard()` (optionally `run_id`). It opens the Oh-Bros MCP App in the Antigravity sidebar or side pane and returns only a short summary. Its `oh_bros_ui_*` tools are app-only, so don't call them yourself. Decisions the user makes in the app are recorded in the ledger. Re-read `oh_bros_status` before you decide.

## 2. Player-Coach Triage & Michelin-Squad Sizing

| Scope & Nature of Work | Owner | Rule |
| :--- | :--- | :--- |
| Quick targeted lookups (1–2 files), problem framing, env verification, API/AC contracts, final adjudication | **Antigravity (Orchestrator)** | Own directly so architecture & acceptance stay crystal clear |
| Tiny single-file glue/config tweak (`≤50` lines, low risk) | **Antigravity (Fast Path)** | Direct edit allowed; reserve Fast Path strictly for trivial tasks |
| Feature implementation / refactor (`≥2` files or medium/high risk) | **Delegate via Oh-Bros** | Split non-overlapping `write_scope`; parallelize across strong agents at high/max reasoning effort |
| Non-trivial bug hunting/root-cause investigation, multi-module research/audits, optimization/architecture design proposals | **Delegate via Oh-Bros** | Fan out parallel read-only `explore`/`design` workers by subsystem or hypothesis; cross-check key findings with cross-family `verify_review` |
| Independent / adversarial test authoring | **Delegate via Oh-Bros** | Assign to a strong external agent (prefer cross-family from implementer) |
| Any direct core-source edits made by Antigravity (`≥2` files or `>50` lines) | **External Blind Review** | Treated as host-family code; run `review_target="workspace_diff"` before delivery |

### Michelin-Squad Sizing
- **Default to a lean Michelin squad**: assign ONE strong writer per disjoint module/track + ONE independent cross-family spec/review pass rather than spawning redundant overlapping workers.
- **Reserve `competing_group` Best-of-N** strictly for high-uncertainty core modules (tricky algorithms, subtle concurrency, or ambiguous design trade-offs) where comparing independent cross-family solutions justifies extra cost.

### 3-Stage Bugfix Workflow
For non-trivial bugfix work, run a disciplined three-stage loop:
1. **`expect_red`**: author or lock a minimal failing regression test in `frozen_paths` (`mode="expect_red"`) proving the bug reproduces deterministically before any production fix.
2. **`red_to_green`**: delegate the minimal scoped production fix (`mode="red_to_green"`) with the regression test frozen so it turns green without test tampering.
3. **`path_gates`**: run the repository's `.oh-bros.yaml` `path_gates` and an independent cross-family blind review before integration/apply.

### When NOT to Parallelize
- Clarify an undefined problem or unsettled requirements with one task or the user before starting parallel implementation.
- Freeze cross-module semantic or interface contracts in one `design` task or Architect step before dispatching writers with disjoint `write_scope`.
- If a failure stems from missing facts, dispatch `explore` to gather evidence before retrying or rerouting.
- Merge tiny subtasks or use the Fast Path when coordination and review would cost more than the work.
- In a new repo without automated checks, start with at most two parallel writers until deterministic checks exist.

## 3. Contracts & Scope Isolation
1. Explore in parallel (`role="explore"`, `access="read_only"`, preferring `native:research` + external read-only agent).
2. Lock executable `acceptance_criteria`, `frozen_paths` (anti-test-tampering), and explicit `non_goals` before writing code.
3. Decompose write tasks with **non-overlapping `write_scope`**, or serialize overlapping scopes via `depends_on` (enforced deterministically by `oh_bros_prepare`).

## 4. Prepare & Execute (Zero-Polling Wakeup)
1. Call `oh_bros_prepare(run_id, request_id, project_root, goal, role, risk, access, write_scope, depends_on, frozen_paths, ...)`.
2. If `executor == "cli"`, execute the exact returned `exec_command` (`oh-bros exec <task_id>`) using background `run_command` (`WaitMsBeforeAsync: 500`). Stop calling tools to let the host wake you automatically with zero polling tokens.
3. If `executor == "native"`, call `oh_bros_native_ack(run_id, task_id)` to transition `prepared → running` and acquire its live lease, include `[oh-bros task=<task_id>]` and the allocated `worktree_path` when invoking the built-in subagent, then submit its results via `oh_bros_report_submit(...)` so verification, telemetry, and `MISSION.md` stay unified.

### Multi-Model Tier Routing (`role × risk → tier`)

Read the compact `policy` in discover and use `roster_ref` for full settings. `fam` filters routes by the global floors and deny list. The `tiers` inventory includes blocked models. A policy `err` blocks prepare and reroute. Run `oh-bros doctor` for the full error, blocked tiers and role warnings, or `oh-bros doctor --probe` to check channel credentials.

- Configure `routing: {preset: flagship}` in `preferences.yaml`. Presets are `default` (fast, no effort floor), `no_fast` (workhorse/high) and `flagship` (flagship/high). Explicit `min_tier` and `min_effort` win. Under `per_role`, a role may override either floor or its action.
- `on_tier_floor_unmet: fail|fallback` controls lower-tier selection. A high-risk downgrade requires `allow_tier_downgrade=true`. Under `fail`, automatic downgrade requires both that flag and a nonblank, audited `override_reason`. An explicit model pin with a reason may bypass `denied_models` (case-insensitive slugs or globs). Inspect `policy_override` and `degraded` in prepare.
- `on_effort_floor_unmet: clamp_max|strict` selects the highest available effort or rejects the option if it falls short. `native_policy: exempt_specialized` exempts browser/research from tier floors and all native executors from effort floors. Use `exempt_all` or `enforce` to exempt or enforce both floors for every native executor.

| Role \ Risk | low | medium | high |
| :--- | :--- | :--- | :--- |
| `explore` | fast | fast | **flagship** |
| `design` | flagship | flagship | flagship |
| `implement` / `verify_review` | fast | workhorse | flagship |

- **Default: omit `agent` / `model` / `tier`** → the router picks the tier, then the healthiest channel offering it. The response echoes `tier` + `provider_channel`.
- **Pin only with a reason** (`agent`, `model`, `tier`, `provider_channel`): `pin_mode="strict"` (default) fails if the pin is unavailable or breaker-open; `pin_mode="prefer"` falls back and reports `degraded`.
- `risk="high"` never silently downgrades below its tier unless you pass `allow_tier_downgrade=true`.
- **Quality rework** (wrong/incomplete result): `oh_bros_decide(decision="reroute", rework_reason="…")` (or `escalate_tier=true`) escalates `fast → workhorse → flagship`.
- **Channel / liveness outage** (`quota_exhausted` / `rate_limited` / `auth_expired` / `idle_timeout` / `timeout`): plain `reroute` (no `rework_reason` blame) recovers at the SAME tier — never escalate for outages, `lease_timeout`, or liveness timeouts (`idle_timeout` / `timeout` also never permanently exclude the previous model family from `brief.exclude_families`).

### Elastic 1–N Concurrency
- Dispatch **1 to `max_global`** (default 6; tune `concurrency: {max_global, max_per_account, per_channel}` in `preferences.yaml`) independent tasks with **non-overlapping `write_scope`**, spreading them across distinct provider quota buckets (`bedrock`, `openai`, `github-copilot`, `deepseek-official`, `google`) — the `fam` index shows which routes exist.
- Extra `oh-bros exec` calls wait in a FIFO shared-pool queue (task state `queued`) and start when a slot frees. If a waiter ends as `interrupted` / `lease_timeout`, recover at the same tier.
- `cross_run_warning` in the prepare response means ANOTHER run is writing an overlapping scope of the same repo: worktrees stay isolated, but expect merge conflicts at `apply` — serialize or narrow scopes.

## 5. Adjudicate on Observed Evidence
When woken up:
1. Call `oh_bros_status(run_id)` to inspect digests, `reverted` out-of-scope edits, `test_tampering` alerts, and `open_questions`.
2. Use `oh_bros_artifact(ref, offset, limit)` to inspect diffs or detailed reports on demand.
3. Call `oh_bros_decide(run_id, task_id, revision, decision, feedback, handoff_mode)`:
   - `accept`: releases write-scope lease and **automatically merges into the run's integration worktree in topological order** (returning conflict diagnostics if merge conflicts occur).
   - `continue`: minor fix needed; resumes same `(session_id, cwd)` (max 2 continues).
   - `reroute`: agent failed or hit quota/auth interruption; defaults to safe `handoff_mode="clean_base"` (or `"carry_diff"` if explicitly desired) with a structured handoff pack. Add `rework_reason` only for quality rework (tier escalation).
   - `cancel`: task is obsolete; immediately releases leases.

- **`needs_decision`** releases the execution lease and retains `scope_leases`. Resolve a two-way door with `oh_bros_decide(decision="continue", feedback=...)`. Escalate a one-way door to the user, then update the affected briefs and acceptance criteria and re-verify stale outputs after approval.
- **Retry halts** apply on the second consecutive identical deterministic failure (`halt="same_cause"`) or a third verbatim `continue` (`max_continues=2`). Revise the brief, acceptance criteria, or scope, reroute to a higher tier with `rework_reason`, split the task, or cancel. Infrastructure and liveness interruptions (`quota_exhausted`, `lease_timeout`, `idle_timeout`, `timeout`) are exempt — recover at the same tier without `rework_reason` blame or permanent family exclusion.

## 6. Integration-Layer / Workspace Blind Review & Safe Delivery
- For `medium` risk: after write tasks are accepted and integrated, run ONE cross-family blind review over the integrated diff via `oh_bros_prepare(role="verify_review", review_target="integration", ...)` (automatically strips author/summary and excludes all implementer families).
- If Antigravity directly modified core source files in the main workspace, run `oh_bros_prepare(role="verify_review", review_target="workspace_diff", ...)` (automatically excludes the host family + any integrated families).
- Follow `oh-bros-review` efficiency and independence rules: reviewers start with the embedded diff first (limiting exploratory repository file reads to at most 10 files), and for `medium`/`high` risk prefer strong flagship cross-family reviewers (or parallel multi-family blind review) rather than relying solely on a weaker fast/flash model alone.
- When finishing or stopping on a block, report accepted and verified artifacts (including frozen-test results and current apply status), remaining blockers, open disagreements or unverified areas, and evidence that would trigger reconsideration.
- Only run `oh-bros apply <run_id> --mode branch|patch|apply` after explicit user confirmation.

## 7. Read-Only Architecture Falsification (High-Risk Decisions)

Use only for high-risk or one-way-door research, architecture, or selection tasks without deterministic tests.

1. Pre-register decision criteria and falsification conditions before viewing conclusions.
2. Dispatch two independent cross-family, read-only `explore` or `design` tasks. Keep their initial outputs out of each other's briefs.
3. Optionally dispatch one cross-family `verify_review` to make the strongest case for each position, produce the strongest counterexample, verify primary sources, and state what evidence would overturn the conclusion. Avoid agreement polls and majority votes.
4. Tag claims `supported | refuted | undetermined`. Claims without independent evidence stay `undetermined`. Mark figures without source data or a formula as `estimate`.
5. Limit credibility to the weakest essential link. Cap substantive challenge rounds at two and stop early if no new evidence emerges. Report unresolved disagreements, minority views, and reconsideration conditions. Sanity-check unanimous conclusions on complex trade-offs.
