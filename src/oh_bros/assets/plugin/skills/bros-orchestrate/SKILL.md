---
name: bros-orchestrate
description: >-
  Orchestrate multi-agent software engineering tasks via Oh-Bros. Use whenever a
  task benefits from discovering available coding agents (Claude Code, Codex,
  DeepSeek Harness, Kimi Code, Oh My Pi (`omp`), Grok Build (Cursor Agent), native subagents),
  splitting work by agent strengths, running isolated parallel workers or autonomous DAGs, and
  synthesizing evidence-backed decisions. Don't use for trivial single-file edits
  (<=50 lines, low risk), pure Q&A, standalone diff review (use `bros-review`),
  historical rationale / commit & PR background (use `bros-why`), system
  architecture / runtime walkthrough / placement questions (use `bros-how`),
  multi-agent competing bakeoff & graft (use `bros-arena`), or adversarial
  design/change falsification & verified-only audit (use `bros-interrogate`).
---

# Oh-Bros Orchestration Procedure (v0.5 · Lossless Speed & Fail-High Edition)

## When NOT to Use
- **Don't use** for trivial single-file glue/config tweaks (`≤50` lines, low risk) — take the Fast Path directly.
- **Don't use** for standalone code review of an existing diff or branch — use `bros-review`.
- **Don't use** for historical rationale or commit & PR background — use `bros-why`.
- **Don't use** for system architecture, runtime walkthrough, or placement questions — use `bros-how`.
- **Don't use** for a multi-agent competing bakeoff & graft — use `bros-arena`.
- **Don't use** for adversarial design/change falsification & verified-only audit — use `bros-interrogate`.
- **Don't use** for pure conceptual Q&A or read-only lookups that require no multi-agent coordination.

## 1. Discover Available Agents
Call `oh_bros_discover()` to obtain the live roster (`<200ms` incremental scan of newly installed, upgraded, or uninstalled agents, plus 3-state circuit breakers, true model families, and raw scorecards). `oh_bros_prepare` caches quick discovery for 30s (invalidated on `refresh=true`, `reset_breaker`, or `oh_bros_decide`).
- Each agent lists `tiers` (`flagship` / `workhorse` / `fast` → one representative slug + count) and `channels` (`provider_channel → ok|open|nocred|down`). The top-level `fam` index maps each TRUE model family (`anthropic`, `openai`, `deepseek`, `moonshot`, `google`, …) to healthy `agent@provider_channel` routes — e.g. Claude served via DSH's `github-copilot` channel counts as `anthropic`.
- The payload is capped at 4 KiB (`truncated: true` when degraded); page the full catalog via `oh_bros_artifact(roster_ref)`.
- If a breaker is `open` (`auth_expired` / `quota_exhausted`), surface its remediation hint and route along the ordered fallback chain.
- If the user just re-authenticated or topped up quota, call `oh_bros_discover(refresh=true, reset_breaker="<agent>")`.
- When the user wants to watch or steer the work visually, call `oh_bros_dashboard()` (optionally `run_id`). It opens the Oh-Bros MCP App with phase-timing flame bars (`phase_timings`), `lane`/`risk_effective` badges, `ratchet_events`, and `depends_on` DAG links. Its `oh_bros_ui_*` tools are app-only, so don't call them yourself; re-read `oh_bros_status` before deciding.

## 2. Player-Coach Triage, Process Lanes & Michelin-Squad Sizing

| Scope & Nature of Work | Owner | Rule |
| :--- | :--- | :--- |
| Quick targeted lookups (1–2 files), problem framing, env verification, API/AC contracts, final adjudication | **Antigravity (Orchestrator)** | Own directly so architecture & acceptance stay crystal clear |
| Tiny single-file glue/config tweak (`≤50` lines, low risk) | **Antigravity (Fast Path)** | Direct edit allowed; reserve Fast Path strictly for trivial tasks |
| Feature implementation / refactor (`≥2` files or medium/high/critical risk) | **Delegate via Oh-Bros** | Split non-overlapping `write_scope` (or `oh_bros_prepare_dag`); parallelize across flagship agents at `≥high` effort |
| Non-trivial bug hunting/root-cause investigation, multi-module research/audits, optimization/architecture design proposals | **Delegate via Oh-Bros** | Fan out parallel read-only `explore`/`design` workers by subsystem or hypothesis; cross-check key findings with cross-family `verify_review` |
| Independent / adversarial test authoring | **Delegate via Oh-Bros** | Assign to a flagship external agent (prefer cross-family from implementer) |
| Any direct core-source edits made by Antigravity (`≥2` files or `>50` lines) | **External Blind Review** | Treated as host-family code; run `review_target="workspace_diff"` before delivery |

### v0.5 Fail-High Risk Engine, Process Lanes (`FAST` / `STANDARD` / `DEEP`) & `R-IQ` Hard Floor
- **`R-IQ` Flagship IQ Hard Floor**: All deliverable roles (`design`, `implement`, `verify_review`) are locked to **`flagship` tier + `≥ high` reasoning effort** across ALL lanes (`FAST`, `STANDARD`, `DEEP`). Automatic risk-coupled model downgrades are abolished; only non-high-risk read-only `explore` and `verify_ui` may use `workhorse`.
- **`RiskLevel.CRITICAL`**: Formal fourth risk level (`low | medium | high | critical`). `CRITICAL` is **never downgradable** (even with `safety_override_reason` or `allow_tier_downgrade=true`) and mandates `flagship + xhigh`, 2 blocking cross-family reviews, and full verification.
- **Process Lanes** strip only provably lossless friction (echoed via `friction_removed` in `oh_bros_prepare`) and NEVER weaken tier/effort floors, `exclude_families`, frozen-test anti-tampering, write-scope locks, or `oh-bros apply` gates (honors `routing.min_lane` as an upward-only floor):
  - **`FAST`** (`low` risk with verified checks and localized scope `≤3` files, no `**`): `allow_explore_fanout=0`, 1 blocking cross-family flagship review, `ContextPack` + warm pool + parallel verification.
  - **`STANDARD`** (`medium` risk, or `low` without checks/wide scope): `allow_explore_fanout=2`, 1 blocking flagship review + hedged cross-family 2nd reviewer (`delay_s=15s`).
  - **`DEEP`** (`high` / `critical` risk): `allow_explore_fanout=3`, 2 blocking cross-family flagship reviews in parallel (`xhigh` effort).
- **Fail-High Pre-Triage (`S1–S7`) & Upward-Only Runtime / `<20ms` AST Ratchet (`T1–T7`, `A1–A6`)**:
  - `oh_bros_prepare` evaluates `S1–S7` (sensitive paths, API/dependency changes, concurrency, blast radius, missing checks, new unbaselined module, destructive/security-boundary ops → `requires_needs_decision`) and persists upward escalations to `risk_ratchet`.
  - Post-execution `runner.py` evaluates runtime signals `T1–T7` (scope/line/file/heal/regression violations; `T6` reparse/head-moved → `≥high`; `T7` `test_tampering_detected` → immediate `critical`) and `<20ms` pure-Python post-diff AST triggers `A1–A6` (public API, concurrency/SQL, security/shell surface, error erosion, test weakening, high fan-in). Effective risk NEVER downgrades; delivery enforces `verification_delivered ≥ required_review(risk_effective_final)`.

### Michelin-Squad Sizing
- **Default to a lean Michelin squad**: assign ONE flagship writer per disjoint module/track + independent cross-family spec/review pass rather than spawning redundant overlapping workers.
- **Reserve `competing_group` Best-of-N** strictly for high-uncertainty core modules (tricky algorithms, subtle concurrency, or ambiguous design trade-offs) where comparing independent cross-family solutions justifies extra cost.

### 3-Stage Bugfix Workflow
For non-trivial bugfix work, run a disciplined three-stage loop:
1. **`expect_red`**: author or lock a minimal failing regression test in `frozen_paths` (`mode="expect_red"`) proving the bug reproduces deterministically before any production fix.
2. **`red_to_green`**: delegate the minimal scoped production fix (`mode="red_to_green"`) with the regression test frozen so it turns green without test tampering.
3. **`path_gates`**: run the repository's `.oh-bros.yaml` `path_gates` and an independent cross-family blind review before integration/apply.

### When NOT to Parallelize
- Clarify an undefined problem or unsettled requirements with one task or the user before starting parallel implementation.
- Freeze cross-module semantic or interface contracts in one Stage 0 `design` / `contract_stage` task before dispatching parallel writers with disjoint `write_scope`.
- If a failure stems from missing facts, dispatch `explore` to gather evidence before retrying or rerouting.
- Merge tiny subtasks or use the Fast Path when coordination and review would cost more than the work.
- In a new repo without automated checks, start with at most two parallel writers until deterministic checks exist.

## 3. Contracts, `ContextPack`, Warm `WorktreePool` & `SelfCheckPortal`
1. Explore in parallel (`role="explore"`, `access="read_only"`, preferring `native:research` + external read-only agent; read-only Git worktrees with zero checks skip hydration automatically).
2. Lock executable `acceptance_criteria`, `frozen_paths` (anti-test-tampering), and explicit `non_goals` before writing code.
3. Decompose write tasks with **non-overlapping `write_scope`**, or serialize overlapping scopes via `depends_on` (enforced deterministically by `oh_bros_prepare` and `oh_bros_prepare_dag`).
4. **High-FPY Engine (automatic on every task)**:
   - **`ContextPack` pre-hydration**: deterministic, content-addressed, secret-filtered pack automatically generated and cached for non-review tasks, embedding target file bodies, AST symbol definitions, 1-hop reverse callers, effective grading checks (including frozen/path gates), and baseline failure excerpts so workers skip redundant discovery loops.
   - **Fixed-Path Warm `WorktreePool` & Lease Decoupling**: write tasks acquire task-scoped persistent slots retaining `.venv` across runs (`uv_sync:warm_hit` via `.oh-bros-hydrate.stamp`); scarce model-channel quota leases are acquired right before inference and released immediately after agent exit (never held during checkout, hydration, ContextPack build, or post-checks).
   - **`SelfCheckPortal`**: write tasks default to `max_inner_heal=2` and allow workers to request host-executed frozen-overlay verification via `SELFCHECK_REQUEST` → `selfcheck_result.json` (zero MCP recursion, bounded `max_requests=4`).

## 4. Prepare, Autonomous DAGs & Execute (Zero-Polling Wakeup)

调用 `oh_bros_prepare` 时，用 10–30 字的中文短句概括任务要做的事，填入 `summary` 供仪表盘展示。调用 `oh_bros_prepare_dag` 时，为 `contract_stage` 和每个切片分别填写，例如“修复任务重试时摘要被覆盖的问题”。

1. **Single-task path**: call `oh_bros_prepare(run_id, request_id, project_root, goal, role, risk, access, write_scope, depends_on, frozen_paths, ...)` — echoes `lane`, `risk_static`, `risk_effective`, `ratchet_events`, and `friction_removed`.
   - If `executor == "cli"`, execute the exact returned `exec_command` (`oh-bros exec <task_id>`) using background `run_command` (`WaitMsBeforeAsync: 500`). Stop calling tools to let the host wake you automatically with zero polling tokens.
   - If `executor == "native"`, call `oh_bros_native_ack(run_id, task_id)` to transition `prepared → running` and acquire its live lease, include `[oh-bros task=<task_id>]` and the allocated `worktree_path` when invoking the built-in subagent, then submit its results via `oh_bros_report_submit(...)` so verification, telemetry, and `MISSION.md` stay unified.
2. **Contract-First Multi-Module DAG path (`oh_bros_prepare_dag` + `oh-bros run` / `oh-bros resume`)**:
   - Validate module slices (and optional Stage 0 `contract_stage`) and prepare the entire DAG in **one MCP round-trip** via `oh_bros_prepare_dag(run_id, project_root, objective, slices, contract_stage=...)` — rejects cycles (`dag_cycle_detected`) and parallel write-scope overlaps (`overlapping_write_scope`) fail-closed before creating any task.
   - Execute reversible isolated-branch waves autonomously with `oh-bros run <plan_file> [--wait] [--max-workers N] [--json]`, and recover cleanly across crashes/restarts with `oh-bros resume <run_id> [--wait] [--max-workers N] [--json]` (crash-recoverable checkpoint at `<run_dir>/runtime_state.json`).
   - **Hard One-Way-Door Boundary**: `oh-bros run` / `resume` NEVER writes to the main workspace (`auto_apply=True` raises `one_way_door_forbidden`) and deterministically hard-interrupts to Host/User on `needs_decision`, uncontracted API/security ratchets (`S7`/`A1`/`A3`), `merge_conflict`, `scope_or_tampering_violation`, and `same_cause_halt`.

### Multi-Model Tier Routing (`R-IQ`: `role × risk → tier` & effort)

Read the compact `policy` in discover and use `roster_ref` for full settings. `fam` filters routes by global floors and deny list. A policy `err` blocks prepare and reroute. Run `oh-bros doctor` for full diagnostics or `oh-bros doctor --probe` to check channel credentials.

- Configure `routing: {preset: flagship, min_lane: standard}` in `preferences.yaml`. Explicit `min_tier`, `min_effort`, and `min_lane` (upward-only) win. Under `per_role`, a role may raise floors or set `on_tier_floor_unmet` / `on_effort_floor_unmet`.
- `on_tier_floor_unmet: fail|fallback` controls lower-tier selection. High-risk downgrades require `allow_tier_downgrade=true` + nonblank audited `override_reason`; **`critical` is NEVER downgradable** under any flag or override.
- `on_effort_floor_unmet: clamp_max|strict` selects the highest available effort or fails closed. `native_policy: exempt_specialized` exempts browser/research from tier floors and native executors from effort floors (`exempt_all` / `enforce` also supported).

| Role \ Risk | low | medium | high | critical |
| :--- | :--- | :--- | :--- | :--- |
| `explore` / `verify_ui` | workhorse (`medium`/`default`) | workhorse (`medium`/`default`) | **flagship** (`high`/`default`) | **flagship** (`xhigh`/`default`) |
| `design` | **flagship** (`high`) | **flagship** (`high`) | **flagship** (`xhigh`) | **flagship** (`xhigh`) |
| `implement` | **flagship** (`high`) | **flagship** (`high`) | **flagship** (`xhigh`) | **flagship** (`xhigh`) |
| `verify_review` | **flagship** (`high`) | **flagship** (`high`) | **flagship** (`xhigh`) | **flagship** (`xhigh`) |

- **Default: omit `agent` / `model` / `tier`** → the router enforces `R-IQ` and picks the healthiest channel offering the required flagship/effort floor.
- **Pin only with a reason** (`agent`, `model`, `tier`, `provider_channel`): `pin_mode="strict"` (default) fails if unavailable or breaker-open; `pin_mode="prefer"` falls back and reports `degraded`.
- **Warm ACP Transport Pool (`ACPTransportPool`)**: Kimi ACP reuses initialized transports (`process_warm_hit=True`) isolated by `(binary, work_dir, env_digest, access_mode, sandbox_mode, disable_shell_tools)` while ALWAYS opening fresh `session/new` (`session_resume_hit=False`) unless explicit `resume_session_id` is passed.
- **Quality rework** vs **outages**: pass `rework_reason="…"` (or `escalate_tier=true`) only for quality rework. For channel/liveness outages (`quota_exhausted` / `rate_limited` / `auth_expired` / `idle_timeout` / `timeout`), plain `reroute` recovers at the SAME tier without permanent family exclusion.

### Elastic 1–N Concurrency
- Dispatch **1 to `max_global`** (default 6; tune `concurrency: {max_global, max_per_account, per_channel}` in `preferences.yaml`) independent tasks with **non-overlapping `write_scope`**, spreading them across distinct provider quota buckets (`bedrock`, `openai`, `github-copilot`, `deepseek-official`, `moonshot`, `google`).
- Extra `oh-bros exec` calls wait in a FIFO shared-pool queue (task state `queued`) and start when a slot frees.
- `cross_run_warning` in prepare means ANOTHER run writes an overlapping scope of the same repo: serialize or narrow scopes to avoid `apply` merge conflicts.

## 5. Adjudicate on Observed Evidence & Batched Topological Integration
When woken up:
1. Call `oh_bros_status(run_id)` to inspect digests, `lane`, `risk_effective`, `ratchet_events`, `phase_timings`, `reverted` out-of-scope edits, `test_tampering` alerts, and `open_questions`.
2. Use `oh_bros_artifact(ref, offset, limit)` to inspect diffs or detailed reports on demand.
3. Call `oh_bros_decide(run_id, task_id, revision, decision, feedback, handoff_mode, defer_integration_verify=...)`:
   - `accept`: releases write-scope lease and merges topologically into the run's integration worktree. Pass `defer_integration_verify=True` across a multi-task wave to skip redundant per-accept checks (fail-closed: `oh-bros apply` stays blocked until verified), then finalize with **`integrate_batch`** which runs **ONE** Two-Tier parallel verification pass (`max_parallel_checks=4` with isolated per-slot temp/coverage dirs, hybrid affected-test selection with shadow full-suite quarantine guard, and warm `dmypy` fallback) **overlapped concurrently** with cross-family blind review. `integrate_batch` is NOT a standalone interactive MCP tool you can call yourself: the autonomous DAG runtime (`oh-bros run` / `oh-bros resume`) invokes it automatically. On the interactive path you finalize a deferred wave with a non-deferred final **write-task** `oh_bros_decide(decision="accept", defer_integration_verify=False)`; accepting a read-only task produces no new merge and triggers 0 integration checks per `integrator.py`, so target a write task (or run the wave via `oh-bros run` / `oh-bros resume`).
   - `continue`: minor fix needed; resumes same `(session_id, cwd)` (`max_continues=2`).
   - `reroute`: supports `handoff_mode="clean_base"` (default), `"carry_diff"`, or `"auto"` (selects `"carry_diff"` only when prior diff is non-empty with zero tampering, reparse, head-moved, or revert violations; otherwise falls back safely to `"clean_base"`).
   - `cancel`: task is obsolete; immediately releases leases and fixed-path pool slots.

- **`needs_decision`** releases the execution lease and retains `scope_leases`. Resolve a two-way door with `oh_bros_decide(decision="continue", feedback=...)`. Escalate a one-way door to the user, then update affected briefs/ACs and re-verify stale outputs after approval.
- **Retry halts** apply on the second consecutive identical deterministic failure (`halt="same_cause"`) or a third verbatim `continue` (`max_continues=2`). Revise the brief, acceptance criteria, or scope, reroute with `rework_reason`, split the task, or cancel. Infrastructure and liveness interruptions are exempt.

## 6. Integration-Layer / Workspace Blind Review & Safe Delivery
- Follow `bros-review` for lane-aware blind review: Shift-Left pre-gate skips review on failing checks/tampering; `FAST` runs 1 blocking flagship cross-family reviewer, `STANDARD` adds a hedged 2nd cross-family reviewer, and `DEEP` (`high`/`critical`) runs 2 blocking cross-family flagships in parallel over 64KB+64KB self-contained packs (with evidence-gated early stop and stateless round-1 delta re-review).
- For integrated multi-task runs, run full unsharded `review_target="integration"` (overlapped with `integrate_batch` verification); for direct Antigravity core-source edits in the main workspace, run `review_target="workspace_diff"`.
- Verify the hard delivery gate (`verification_delivered ≥ required_review(risk_effective_final)`) and report accepted/verified artifacts, full batch frozen-test results, open questions, and current apply status.
- Only run `oh-bros apply <run_id> --mode branch|patch|apply` after explicit user confirmation.

## 7. Read-Only Architecture Falsification (High-Risk Decisions)

Use only for high-risk or one-way-door research, architecture, or selection tasks without deterministic tests. For multi-agent adversarial falsification of designs/decisions, `bros-interrogate` is the dedicated command/workflow — prefer it as the structured entry point, and keep the invariants below whenever such falsification runs inside an orchestrated wave.

1. Pre-register decision criteria and falsification conditions before viewing conclusions.
2. Dispatch two independent cross-family, read-only `explore` or `design` tasks. Keep their initial outputs out of each other's briefs.
3. Optionally dispatch one cross-family `verify_review` to make the strongest case for each position, produce the strongest counterexample, verify primary sources, and state what evidence would overturn the conclusion. Avoid agreement polls and majority votes.
4. Tag claims `supported | refuted | undetermined`. Claims without independent evidence stay `undetermined`. Mark figures without source data or a formula as `estimate`.
5. Limit credibility to the weakest essential link. Cap substantive challenge rounds at two and stop early if no new evidence emerges. Report unresolved disagreements, minority views, and reconsideration conditions. Sanity-check unanimous conclusions on complex trade-offs.
