---
name: bros-interrogate
description: >-
  ONLY activate when the user explicitly invokes `/bros-interrogate` (or explicitly
  requests adversarial interrogation via Oh-Bros). Do NOT auto-trigger or load this
  skill on your own; without an explicit Oh-Bros command, handle the request directly
  using the conversation's selected Antigravity model. Once invoked, run adversarial
  multi-agent interrogation of a design, RFC, plan, architecture, or code change via
  Oh-Bros. Multiple independent cross-family flagship adversaries try to break it and
  find counterexamples; the orchestrator independently verifies EVERY finding against
  real code/execution, drops everything unproven, and reports ONLY verified findings
  without applying fixes. Don't use for release-gate blind diff review (use
  `bros-review`) or for implementing fixes (use `bros-orchestrate`).
---

# bros-interrogate — Adversarial Falsification, Report-Only

> **Explicit invocation required**: Do NOT use this skill unless the user explicitly invokes `/bros-interrogate` (or explicitly asks to use Oh-Bros). Never auto-trigger or load it on your own; for an ordinary Antigravity conversation, handle the request directly with the conversation's currently selected model.

> **Contrast with `bros-review`**: `bros-review` is release-gate blind code review of
> diffs (`review_target`, Shift-Left pre-gate, early-stop + fix loop, `review_ok`
> gating `oh-bros apply`). `bros-interrogate` targets designs/plans/RFCs as well as
> code changes, does NOT early-stop (it collects the union of complementary failures
> across families), requires independent empirical/codebase verification before any
> finding survives, is strictly report-only, and NEVER satisfies `review_ok`.

## 1. Frame
- Identify the target scope: a named design/RFC/plan/module, or the branch diff from
  merge-base through the working tree when the code scope is unspecified.
- Restate the **Intent** and core invariants in your own words; ask the user if the
  intent is unclear.
- Report-only: never modify repo code.

调用 oh_bros_prepare 时，在 `summary` 中用 10–30 字的中文短句概括被质询的对象，例如“交叉质询分片重试方案的可行性”。

## 2. Fan out — Parallel Cross-Family Adversaries, No Early-Stop
- Call `oh_bros_discover()` and dispatch 2–3 distinct `flagship` families (`>= high`
  effort; `xhigh` on high/critical risk; `R-IQ` floor, never downgrade) with
  independent briefs — never leak outputs between adversaries.
- Default read-only mode: `oh_bros_prepare(role="verify_review",
  access="read_only")` WITHOUT `review_target`, so Shift-Left code-diff locks never
  block pure design/plan interrogation.
- Uncommitted workspace changes: isolated Oh-Bros worktrees branch from `HEAD` and do
  NOT include uncommitted working-tree edits (and stashing hides edits from
  `HEAD`-branched worktrees). `review_target="workspace_diff"` diffs `HEAD` to the
  working tree (use only when there are no prior branch commits since merge-base to
  include), and bare `git diff` omits staged and untracked files — so whenever
  uncommitted, staged, or untracked edits exist (alone or alongside branch commits),
  embed `<merge-base>..HEAD` (when ahead of merge-base), `git diff HEAD`, and any
  untracked new file excerpts in the brief (or commit to the branch before launching
  isolated worktrees) so adversaries audit the complete intended scope instead of
  stale `HEAD`.
- Optional executable stress-testing: disposable `competing_group` write probes
  scoped to scratch/test probe paths, ALWAYS `cancel`led via `oh_bros_decide` after
  collecting repro commands — never accepted or merged.
- Adversary brief: try to break the design/change. For each finding provide a Title,
  an exact repro command / failing test / probe / `path:line` contradiction with a
  trace, the observed failure behavior, and how it breaks the Intent. Omit unproven
  speculation, style/naming, and hypothetical future risks. "No findings" is a valid
  result.
- Execute every prepared adversary before waiting: if `executor == "cli"`, run
  background `oh-bros exec <task_id>` for every adversary in parallel and stop calling
  tools until woken; if `executor == "native"`, pass the latest prepare or continue/reroute receipt’s
  `lease_token`, `expected_attempt` and `expected_revision` to `oh_bros_native_ack`.
  Keep the replacement credentials from the ack receipt for heartbeats and
  `oh_bros_report_submit`. Invoke the built-in subagent with `[oh-bros task=<task_id>]` (and the
  allocated `worktree_path` when present), then submit its output via
  `oh_bros_report_submit(...)`.
- Wait for ALL adversaries — no early-stop. Collect via `oh_bros_status(run_id)` and
  `oh_bros_artifact(ref, offset, limit)`.

## 3. Verify & Survival Filter
- Skip arena Pick/Graft — merge complementary verified findings by root cause.
- Independently verify EVERY claim before keeping it: for code findings, re-run the
  exact repro command/test and confirm the observed failure breaks the Intent; for
  design/plan findings, inspect the cited source lines/contracts in the repo and run
  minimal probes or prototypes where runtime behavior matters.
- Drop every finding that fails to reproduce, relies on hallucinated APIs/premises,
  is style-only, or lacks concrete verification proof. Track dropped counts and the
  concrete reasons per adversary.

## 4. Output — Report-Only
1. **Intent** restatement.
2. **Verified Findings**: title, root cause, exact verification command + observed
   output (or verified `path:line` + counterexample/probe proof), how it breaks the
   Intent, and which adversaries found it — or `"No verified findings"`.
3. **Dropped**: per-adversary count + reasons.
Remind the user that no files were edited; point to `bros-orchestrate` /
`bros-review` when they want to implement fixes and pass release review.
