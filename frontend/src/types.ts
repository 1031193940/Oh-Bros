export type Data = Record<string, any>; // Arbitrary YAML documents and extensible tool result metadata.
export type Tab = "monitor" | "queue" | "agents" | "config" | "ops";
export type Rows = Data[];
export type WorkerBucket = "cli_running" | "native_dispatched" | "prepared_pending";

export type DecisionReceipt = {
  run_id: string;
  task_id: string;
  decision: string;
  revision: number;
  message: string;
};

export type IssueAgentBrief = {
  agent_id: string;
  display_name?: string | null;
  status: string;
  label_zh: string;
  action_kind?: string | null;
};

export type OverviewSummary = {
  running_count: number;
  queued_count: number;
  selected_attention_count: number;
  global_attention_count: number;
  agents_ready: number;
  agents_total: number;
  agents_issue_count: number;
  issue_agents: IssueAgentBrief[];
};

export type AgentStatusCode =
  | "ready"
  | "needs_login"
  | "quota_exhausted"
  | "rate_limited"
  | "breaker_open"
  | "degraded"
  | "disabled"
  | "absent";

export type AgentStatusSummary = {
  status: AgentStatusCode | string;
  severity: "ok" | "warning" | "error" | "muted" | string;
  label_zh: string;
  reason_zh: string;
  secondary_reasons_zh: string[];
  cooldown_until: string | null;
  action_kind: "login" | "configure_auth" | "reset_breaker" | "enable" | "probe" | "refresh" | null | string;
  login_supported: boolean;
  login_command_display: string | null;
  config_guide_zh: string;
  config_paths: string[];
  env_keys: string[];
  is_native: boolean;
  auth_unverified: boolean;
};

export type ReleaseGateView = {
  strict: boolean;
  proof_ok: boolean;
  review_ok: boolean;
  active_failures: string[];
  overridable: boolean;
  blocking_reasons: string[];
  state_id: string | null;
  spec_digest: string;
  apply_override_reason: string;
  modes: {
    apply: { allowed: boolean; needs_override: boolean };
    branch: { allowed: boolean };
    patch: { allowed: boolean };
  };
};

export type RunActionMode = "apply" | "branch" | "patch";

export type ApplyPreview = {
  ok: boolean;
  run_id: string;
  state_id: string | null;
  spec_digest: string;
  diff_stat?: string;
  changed_files?: Array<{ path: string; status: string; file_uri: string | null }>;
  release_gate?: ReleaseGateView | null;
  error?: string;
  retryable?: boolean;
};

export type RunActionArgs = {
  action: "apply_preview" | "apply" | "rollback" | "clean_worktrees";
  run_id?: string | null;
  mode?: RunActionMode;
  project_root?: string | null;
  confirm?: boolean;
  override_reason?: string;
  expected_state_id?: string;
  expected_spec_digest?: string;
};

export type AuditMetrics = {
  total_runs: number;
  total_executed_tasks: number;
  total_write_tasks: number;
  total_review_tasks: number;
  first_pass_yield: number | null;
  retry_heal_rate: number | null;
  review_rejection_rate: number | null;
  budget_exceeded_rate: number | null;
  repeated_finding_count: number;
};

export type AuditPromotionAlert = {
  pattern_key: string;
  norm_project_root: string;
  source: string;
  severity: string;
  category: string;
  occurrences: number;
  summary: string;
  suggested_check: string;
  last_run_id: string;
  advisory_only: boolean;
};

export type AuditReport = {
  ok: boolean;
  db_exists: boolean;
  repo: string | null;
  metrics: AuditMetrics;
  promotion_alerts: AuditPromotionAlert[];
  error: string | null;
};

export type LivenessSnapshot = {
  phase?: string;
  state?: string;
  silent_s?: number;
  tcp_established?: boolean | null;
  cpu_active?: boolean;
  verdict?: string | null;
  attribution?: string | null;
  auto_resumed?: boolean;
};

export type LoginJobState = {
  status:
    | "launching"
    | "running"
    | "verifying"
    | "verified"
    | "exited_unchanged"
    | "still_blocked"
    | "expired"
    | "manual_guide"
    | "error";
  job_id?: string;
  command_display?: string | null;
  message_zh?: string;
  guide_zh?: string;
  config_paths?: string[];
  env_keys?: string[];
  verifying?: boolean;
  verify_note_zh?: string;
  poll_failures?: number;
  poll_error_zh?: string;
};

export type Worker = {
  run_id: string;
  project_root?: string | null;
  run_objective?: string | null;
  task_id: string;
  role?: string | null;
  agent_id: string;
  family: string;
  state: string;
  revision?: number;
  attempt?: number;
  is_native: boolean;
  worker_bucket?: WorkerBucket | string;
  lease_active?: boolean;
  queue_position?: number | null;
  model: string | null;
  tier: string | null;
  effort: string | null;
  sandbox_mode: string;
  goal?: string;
  summary?: string;
  write_scope: string[];
  live_state: (Data & { liveness?: LivenessSnapshot | null }) | null;
};

export type PhaseTimings = {
  prepare_s?: number;
  worktree_s?: number;
  hydrate_s?: number;
  baseline_s?: number;
  spawn_s?: number;
  ttft_s?: number;
  agent_exec_s?: number;
  checks_s?: number;
  integration_s?: number;
  total_s?: number;
  dead_air_s?: number;
  process_warm_hit?: boolean;
  session_resume_hit?: boolean;
  output_buffered?: boolean;
  agent_transport?: string;
  pool_miss_reason?: string;
};

export type RatchetEvent = {
  trigger_id: string;
  old_risk?: string;
  new_risk?: string;
  evidence_ref?: string;
  detail?: string;
};

export type Task = Pick<Worker, "task_id" | "agent_id" | "write_scope"> & {
  goal: string;
  summary?: string;
  role: string;
  state: string;
  model?: string | null;
  effort?: string | null;
  tier?: string | null;
  duration_s?: number | null;
  failure_kind?: string | null;
  revision: number;
  attempt?: number;
  allowed_actions: string[];
  scope_leases: string[];
  lane?: string | null;
  risk?: string | null;
  risk_effective?: string | null;
  ratchet_events?: RatchetEvent[];
  depends_on?: string[];
  phase_timings?: PhaseTimings | null;
};

export type TaskCheck = {
  id: string;
  command: string;
  exit_code: number;
  passed: boolean;
  excerpt: string;
  mode?: string;
  baseline_exit_code?: number | null;
};

export type TaskDetail = {
  ok?: boolean;
  task: Task;
  brief?: Data | null;
  live_state?: Data | null;
  events: Rows;
  last_seq: number;
  files?: Rows;
  checks?: TaskCheck[];
  findings?: Rows;
  open_questions?: string[];
  reverted_files?: string[];
  decisions?: Rows;
  diff?: Data | null;
  report?: Data | null;
  review_verdict?: string | null;
  review_target?: string | null;
  review_independence?: string | null;
  budget_violations?: string[];
  added_lines?: number | null;
  removed_lines?: number | null;
  diff_sha256?: string | null;
  inner_heal_rounds?: number | null;
  input_tokens?: number | null;
  output_tokens?: number | null;
  cost_usd?: number | null;
  liveness_diagnostics?: Data | null;
  task_profile?: string | null;
  competing_group?: string | null;
};

export type Run = {
  run_id: string;
  project_root: string;
  objective: string;
  status: string;
  mission_ref: string;
  updated_at: string;
  integration_branch: string;
  task_counts?: Record<string, number>;
};

export type Agent = {
  agent_id: string;
  display_name: string;
  family: string;
  executor: string;
  health: string;
  auth_state: string;
  version: string | null;
  sandbox_mode: string;
  disabled: boolean;
  probes: Record<string, Data>;
  breakers: Rows;
  tiers: Rows;
  scorecard: Record<string, Data>;
  status_summary?: AgentStatusSummary | null;
  login_job?: Data | null;
};

export type QueueState = "queued" | "deferred" | "running" | "handed_off" | "deleted";
export type QueueCard = {
  item_id: string;
  revision: number;
  state: QueueState;
  sort_key: number;
  norm_project_root: string;
  subdir_hint: string;
  title: string;
  prompt_preview: string;
  truncated: boolean;
  prompt_preview_truncated: boolean;
  blockers: string[];
  blockers_truncated: boolean;
  ignored_blockers: string[];
  defer_reason: string;
  edit_lock_until: string | null;
  edit_owner: string | null;
  dispatch_phase: string;
  conversation_id: string | null;
  run_id: string | null;
  isolation_path: string | null;
  isolation_ref: string | null;
  outcome: "review" | "decision" | "interrupted" | null;
  last_verified_ok: number;
  scope_released: number;
  requeue_requested: number;
  actions: string[];
};
export type QueuePolicy = { paused: boolean; revision: string };
export type QueuePage = {
  global_config: QueuePolicy & { max_concurrent: number; cooldown_until: string | null; cooldown_reason: string };
  workspaces: (QueuePolicy & { norm_project_root: string; binding_ready: boolean })[];
  workspaces_truncated: boolean;
  items: QueueCard[];
  next_cursor: string | null;
};

export type Snapshot = {
  queue_counts?: Record<QueueState, number>;
  initial_tab?: Tab;
  overview_summary?: OverviewSummary | null;
  paths: Record<string, string>;
  policy: Data;
  concurrency: Data;
  summary_counts: Data;
  active_workers: Worker[];
  runs: Run[];
  agents: Agent[];
  telemetry: Data;
  audit?: AuditReport | null;
  selected_run: {
    run: Run;
    tasks: Task[];
    integrations: Rows;
    decisions: Rows;
    can_apply: boolean;
    can_rollback: boolean;
    release_gate?: ReleaseGateView | null;
  } | null;
};

export type Replies = {
  snapshot: Snapshot;
  queue_snapshot: QueuePage;
  queue_mutate: { item?: QueueCard; prompt?: string; receipt?: { change?: string; commit?: string } };
  task_detail: TaskDetail;
  task_decide: Data;
  run_action: Data;
  agent_action: Data;
  config_get: Data;
  config_preview: Data;
  config_save: Data;
};
