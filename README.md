# Oh-Bros

**Oh-Bros** (`oh-bros` / `oh-bros-mcp`) is a cross-platform, zero-daemon multi-agent orchestration toolkit (MCP Server + CLI + Antigravity Plugin) that enables a primary orchestrator (such as Antigravity) to dynamically discover, route, supervise, verify, and collaborate with heterogeneous local & remote coding agents (**Claude Code**, **Codex**, **DeepSeek Harness**, **Kimi Code**, **Grok Build (`cursor-agent`)**, **Oh My Pi (`omp`)** with GLM / Zhipu (`zhipu`), native subagents, and custom CLI/ACP adapters).

## Quick Install & Setup

### Windows One-Click Scripts (`.bat`)

Double-click or run from a terminal. Each script supports `--help` and `--no-pause`.

- **Install** ([install.bat](scripts/install.bat)). Installs `uv` if needed, installs Oh-Bros, and registers the plugin and hooks. Uses a local checkout when available. Pass `--remote` for the latest GitHub Release, `--local` for local source, `--version <tag>` for a specific GitHub tag, or `--probe` to run the L3 probe after setup.
- **Upgrade** ([upgrade.bat](scripts/upgrade.bat)). Checks the latest GitHub Release, releases the Windows MCP binary lock, and refreshes the plugin and hooks in place. Existing configuration, the ledger, and pending worktrees are preserved. Use `--force` to reinstall the current release, `--local` or `--version <tag>` to select the source, and `--probe` to run the L3 probe after setup.
- **Uninstall** ([uninstall.bat](scripts/uninstall.bat)). Use `--scope project` to remove only the project plugin, `--scope global` for the global plugin, or `--scope all` for both (the default). Use `--project-dir <path>` to select the project. Global and all scopes also remove the uv-managed CLI and use the Oh-Bros CLI to clean shared worktrees when available. Standard uninstall preserves global configuration and the ledger. In global and all scopes, `--purge` also removes global configuration, the ledger, and cache. Purge prompts for Y/N confirmation unless `-y` or `--yes` is supplied. Use `--keep-config` to select standard uninstall directly.

Install and upgrade use the wheel from the latest release when available, or that release's Git tag when it has no wheel. If the release API query fails, check your network or API rate limit, set `GITHUB_TOKEN`, or select `--version <tag>` or `--local`.

### Manual CLI (Windows / macOS / Linux)

```bash
# Install directly from GitHub via uv
uv tool install git+https://github.com/1031193940/Oh-Bros.git

# Or install from a local clone
uv tool install .

# Register Antigravity plugin, cross-platform Python hooks, and run health doctor
oh-bros setup

# Inspect discovered agents, versions, auth state, and sandbox probe matrix
oh-bros doctor --probe
```

## Core Architecture

- **Zero-Daemon Host-Supervised Execution**: Stateless 10-tool MCP server (`oh_bros_discover`, `oh_bros_prepare`, `oh_bros_prepare_dag`, `oh_bros_status`, `oh_bros_decide`, `oh_bros_artifact`, `oh_bros_report_submit`, `oh_bros_native_ack`, `oh_bros_queue`, `oh_bros_arena_result`) plus the `oh_bros_dashboard` MCP App backed by SQLite WAL (Schema v7) + Fencing Token leases + atomic `lease_queue` with foreground priority and aging; execution runs as native host-supervised background `oh-bros exec <task_id>` with cross-platform process-tree cleanup (Win32 nested Job Object / POSIX process groups).
- **4-Layer Orthogonal Multi-Model & Multi-Channel Architecture**: Strictly decouples **Harness / Adapter** (`claude-code`, `codex`, `deepseek-harness`, `cursor-agent`, `generic_cli`, `native`), **Provider Channel** (canonical `channel_key` shared across channel/model circuit breakers, quota buckets, and FIFO concurrency limits), **ModelOption** (version-agnostic 3-layer `flagship | workhorse | fast` Tier routing + true model `family` for cross-family blind review), and **Worker Pool** (configurable `max_global` / `max_per_account` / `per_channel` concurrency).
- **Declarative Extensibility**: Reuse built-in adapters in `~/.oh-bros/config/custom_agents.yaml` (`adapter: claude-code | codex | deepseek-harness | omp | cursor-agent | generic_cli` with fail-closed credential isolation & spawn-time `${env:VAR}` injection) and supplement uncached model slugs for any `(agent_id, provider)` via `model_catalog` in `~/.oh-bros/config/preferences.yaml`.
- **M2 Quality, Isolation & Safe Integration Pipeline**: Parallel write-scope locks + cross-run overlap warnings, `.oh-bros.yaml` dependency hydration with Python editable false-green guard, baseline differential verification + frozen-test anti-tampering overlay, out-of-scope auto-archive & revert, topological integration worktree merge, sanitized cross-family blind review (`integration` / `workspace_diff` / `task_id`), `clean_base` / `carry_diff` reroute handoff, explicit user-confirmed `oh-bros apply` / `oh-bros rollback` with cross-process repo lock, and Player-Coach soft lifecycle Hook guardrails.
- **DSH Cordis Isolation**: Per-attempt `--patch <overlay.yml>` isolation with Desktop credential reuse and `oh-bros calibrate dsh` session-resume verification.
- **Explicit-Invocation-Only Activation**: All lifecycle guardrails — Player-Coach triage, `R-IQ` floors, fail-high lanes/ratchets, Rule 11 blind review, and the direct-edit `workspace_diff` review requirement — activate ONLY when the user explicitly invokes an Oh-Bros command (or explicitly asks to use Oh-Bros). Otherwise Antigravity handles the request directly with the model currently selected in the conversation, regardless of file count, diff size, or risk level, with no automatic delegation and no automatic external blind review. Lifecycle hooks detect explicit `/bros-*` / `bros-*` / `/oh-bros` command tokens immediately on turn entry; for natural-language explicit requests to use Oh-Bros, hook guardrails activate as soon as the first validated Oh-Bros task (`oh-bros exec` or managed subagent) runs.

## Plugin Skills (`bros-*`)

`oh-bros setup` bundles nine `bros-*` skills into the plugin. Each requires an explicit command or a direct request to use Oh-Bros. Without one, Antigravity handles the request with the model selected in the conversation, regardless of file count, diff size or risk level. No automatic delegation or external blind review occurs.

- **`bros-orchestrate`** — coordinates isolated workers, verification, blind review and delivery. Trivial low-risk single-file edits of ≤50 lines stay on the Fast Path except for explicitly requested fixes under `/bros-bugfix`.
- **`bros-review`** — independent cross-family blind code review with three distinct targets: candidate diffs (`review_target="<task_id>"`), direct orchestrator workspace edits (`review_target="workspace_diff"`), and integrated branch diffs (`review_target="integration"`); only a full unsharded `review_target="integration"` review earns the `review_ok` release gate for `oh-bros apply`.
- **`bros-why`** — historical record investigation (commits, PRs, docs/ADRs) answering *why* code or a decision looks the way it does; separates the direct record from explicitly labeled inferences.
- **`bros-how`** — strictly read-only runtime architecture walkthroughs and placement/ownership questions, building a senior-engineer mental model (historical rationale redirects to `bros-why`).
- **`bros-arena`** — best-of-N competing synthesis: N cross-family flagship candidates solve one locked brief (`competing_group`), an independent cross-judge scores them against a strictly hidden rubric, and the orchestrator picks a base, grafts the best losing ideas, and verifies.
- **`bros-forge`** — deepens one chosen design from a rough idea, an arena winner or verified interrogation findings. It stays strictly read-only, uses only approved sources and stops after one round unless you request a second round on a specific gap.
- **`bros-interrogate`** — adversarial multi-agent falsification of designs/RFCs/plans/code changes; every finding is independently verified against real code/execution, dropped claims are counted with reasons, and output is strictly report-only (never satisfies `review_ok`; contrasts with `bros-review`).
- **`bros-bugfix`** — starts with read-only diagnosis. Agents independently test competing explanations, trace the regression, compare fixes and challenge the proposed changes. Request a fix explicitly to enable isolated edits, regression checks and independent review until verified in-scope medium, high and blocker findings are clear or a convergence limit stops the run. [Workflow and acceptance criteria](docs/dev/bros-bugfix/spec.md)
- **`bros-crucible`** — compares, challenges and refines designs read-only. It requires at least three distinct families with healthy flagship CLIs that enforce offline execution. With only two eligible non-host families, one process-isolated host-family CLI may compete in Arena. The blind judge must come from a non-host family outside the candidate pool. Interrogate and Forge use only non-host families.

For example, `/bros-bugfix Switching scenes twice drops the active material. How should we fix it?` returns a diagnosis and a plan. Add “Please fix it directly” to the request or follow up on the same diagnosis to authorize local changes. The host coordinates the other skills without additional commands. The final report separates code review from verification of the original failure. By default, changes stay uncommitted on a dedicated Git branch or in a numbered pending Perforce changelist. Submission, push and integration into the original workspace require separate authorization.

On in-place setup/upgrade, obsolete legacy `orchestrate` / `review` skill directories left by older installs are removed automatically (bound to the verified plugin directory; top-level legacy symlink/junction directories are left untouched, and any symlink or junction entry inside a normal legacy directory is unlinked without touching its target).

## Dashboard (MCP App)

`oh_bros_dashboard` opens the native Oh-Bros MCP App (`ui://oh-bros/dashboard.html`) in the Antigravity sidebar (`global` entrypoint) and side pane (`aux_pane`). It shows live workers (phase, active tools, leases, FIFO queue position), runs and tasks with decide/apply/rollback actions, the agent roster with `[blocked]` tiers, probes and breakers, and a preferences/`machine.yaml` editor with a routing dry-run. All arguments are optional (`run_id`, `tab`). The model receives a short text summary, and the app receives the full snapshot.

Use `oh-bros queue add --project-root . "Describe the task"` to enqueue work and `oh-bros queue list --json` to see revisions and blockers. Use `--revision` for candidate changes. The equivalent model tool is `oh_bros_queue`. Run `oh-bros queue verify <item_id>` to check the isolated result and `oh-bros queue merge <item_id>` to deliver it after handoff. Manual release ends cleanup protection. Requeue destroys the running conversation and its isolated work. Both require `--confirm`.

The server exposes 10 app-only `oh_bros_ui_*` tools (`_meta.ui.visibility: ["app"]`) that the model never sees. Mutating actions require explicit confirmation and are blocked inside workers (`OH_BROS_DEPTH>=1`). Saving config writes a `.bak` backup first. `machine.yaml` edits are refused while an unconfined worker is running, and enabling `worktree_unconfined` requires explicit confirmation. For frontend development, set `OH_BROS_UI_HTML=/path/to/dashboard.html` to serve a local build instead of the packaged bundle.

## Routing preferences

Edit `preferences.yaml` in the `config_dir` printed by `oh-bros doctor`. Model tier and reasoning effort have independent floors. The `default` preset admits every tier with no effort floor. `no_fast` requires at least workhorse/high and `flagship` requires flagship/high. Explicit fields override the preset.

```yaml
routing:
  preset: no_fast
  min_tier: workhorse         # fast | workhorse | flagship
  min_effort: high            # low | medium | high | xhigh | max
  on_tier_floor_unmet: fail   # fail | fallback
  on_effort_floor_unmet: strict   # strict | clamp_max
  native_policy: exempt_specialized   # exempt_specialized | exempt_all | enforce
  per_role:
    verify_review: {min_tier: flagship, min_effort: xhigh}
  denied_models: ["legacy-model", "*-preview"]
```

`fallback` permits a lower tier when the floor is unavailable. High-risk fallback also requires `allow_tier_downgrade=true`. Under the default `fail`, any automatic downgrade below the floor requires both `allow_tier_downgrade=true` and a nonblank `override_reason`. Explicit model pins can use an audited reason to bypass a tier floor or a case-insensitive deny pattern. Prepare records the reason in the brief and reports `policy_override: true` when used.

`clamp_max` (default) uses the highest supported effort if the floor is unreachable. `strict` filters that option. By default, `exempt_specialized` exempts native browser/research from tier floors and all native executors from effort floors. `exempt_all` exempts all native executors from both floors, while `enforce` applies both floors to them.

`oh-bros doctor` marks tiers below the global floor with `[blocked]` and identifies unroutable roles. Map misclassified slugs under top-level `model_tiers:` and use `oh-bros doctor --probe` to check unverified credentials. A configuration error blocks prepare and reroute until corrected.

## Performance rollout and rollback

Schema v7 remains compatible through additive tables, indexes and columns with defaults.
There is no Schema v8 bump. Integration stays synchronous by default (`integration_mode="sync"`).
Keep sync mode whenever writers have mixed capabilities. Before requesting `integration_mode="async"`,
stop old writers and run `oh-bros setup` to register the async integration capability.

All nine `PerfRolloutConfig` switches default to on. Override any switch individually under
`perf_rollout` in `preferences.yaml`. A missing file uses the defaults. Invalid settings produce
a diagnostic and fall back to `PerfRolloutConfig()` defaults, but block new async submissions.

```yaml
perf_rollout:
  usage_v2: true
  async_integration: true
  resource_scheduler: true
  exact_check_sharing: true
  review_observation_reuse: true
  review_plan_v2: true
  selfcheck_receipts: true
  evidence_delivery: true
  context_epoch_enforce: true
```

These runtime preferences are independent of `contract_sha256`. Changing a switch alone preserves
existing proofs for unchanged inputs. Repository opt-in `VerificationConfig.shareable_pytest_subsets`
defaults to `false` and is bound to `contract_sha256` through the project's `verification` section.

For safe rollback, stop new submissions, drain active jobs with `oh-bros integrate <run_id> --drain`,
then check pending reservations and proofs. Resolve outstanding merges and refresh stale proofs
before disabling switches or restoring older writers. Because `evidence_delivery` links delivered
evidence records to `usage_events`, suppressing usage event recording for write tasks requires
disabling both `usage_v2: false` and `evidence_delivery: false`. Resume in sync mode.

`oh-bros bench --suite benchmark_lifecycle --json` checks six injected faults and a clean control offline.
Performance stays unverified until at least three alternating measured pairs each meet the W/T/N limits
(632 minutes, 210,000,000 total tokens, 9,090,000 net tokens) and save at least 50% on each metric.

## Windows Sandbox Configuration (`machine.yaml`)

By default, Oh-Bros **always** runs every worker inside its vendor's `native` OS sandbox and verifies real tool execution with anti-fake-green random nonce probes (`oh-bros doctor --probe`).

On enterprise Windows machines (e.g., Windows Defender / SentinelOne EDR or non-system NTFS drives missing `WRITE_DAC`), restricted-token CLI sandboxes for **Codex CLI** or **DeepSeek Harness** may hang or fail shell execution with `0xC0000142` (`STATUS_DLL_INIT_FAILED`) or `SetNamedSecurityInfoW failed (Win32 5)`:

- **Default Safe Behavior**:
  - `oh-bros doctor --probe` reports accurate mode statuses (`write:OK`, `write:OK(unconfined)`, `write:NO-SHELL`, `write:BROKEN`) along with actionable remediation.
  - **Preferred fix**: coordinate Defender/SentinelOne exclusions for the CLI sandbox or repair NTFS `WRITE_DAC` permissions on your sandbox/worktree paths.
  - When DeepSeek Harness native shell fails while file tools work, Oh-Bros automatically degrades it to file-only editing (`--disable-tools pwsh,bash`) so edits still succeed safely.
- **Explicit Per-Agent Opt-In for Trusted Repositories**:
  If you cannot change corporate EDR/ACL policies and need isolated **write** worktrees to execute shell commands, explicitly opt in per agent in your machine-local `~/.oh-bros/config/machine.yaml`:

  ```yaml
  sandbox:
    per_agent:
      codex: worktree_unconfined
      deepseek-harness: worktree_unconfined
  ```

- **Hard Security Guardrails**:
  1. `read_only` tasks are **always** locked to `native` and never escalated.
  2. Only machine-local `~/.oh-bros/config/machine.yaml` (`sandbox.per_agent.<agent_id>`) is honored — repository `.oh-bros.yaml`, `preferences.yaml`, and global wildcards are ignored.
  3. `worktree_unconfined` is only granted when `cwd` is verified to be an isolated disposable worktree (never `project_root`, overlapping paths, or escaping reparse points).
  4. Before and after every unconfined run, Oh-Bros SHA-256 hashes `.git/config`, `.git/hooks/*`, and `machine.yaml`; any tampering fails immediately with `PERMISSION_BLOCKED` before Git or verification commands run.
  5. **Boundary notice**: a Git worktree isolates files in a working directory, **not** the OS, filesystem outside the worktree, or network. Only enable `worktree_unconfined` for trusted repositories.

## Common Commands

```bash
# Install & register plugin/hooks
uv tool install .
oh-bros setup

# Inspect roster, models_by_tier, auth state & live L0-L3 probe matrix
oh-bros doctor --probe

# Calibrate DeepSeek Harness headless (--patch + --session-id continuity)
oh-bros calibrate dsh

# Explicitly apply or rollback verified integrated changes after user confirmation
oh-bros apply <run_id> --mode branch   # or --mode patch | --mode apply
oh-bros rollback <run_id>
```

## Upgrade & Clean Uninstall

```bash
# Upgrade in place (on Windows, use upgrade.bat to release the MCP binary lock)
uv tool upgrade oh-bros
oh-bros setup

# Complete removal including data, config, cache, and external worktrees
oh-bros uninstall --scope all --purge
uv tool uninstall oh-bros
```
