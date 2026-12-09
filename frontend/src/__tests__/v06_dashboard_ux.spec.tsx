import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Agent, Data, Snapshot, Task, Worker } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(() => {
  vi.useRealTimers();
  cleanup();
});

const runA = {
  run_id: "run-a",
  objective: "优化调度台界面",
  status: "active",
  project_root: "E:/Git/Oh-Bros",
  mission_ref: "",
  updated_at: "2026-12-10T00:00:00Z",
  integration_branch: "oh-bros/int/run-a",
};

const claudeNeedsLogin: Agent = {
  agent_id: "claude-code",
  display_name: "Claude Code",
  family: "anthropic",
  executor: "cli",
  health: "L2",
  auth_state: "required",
  version: "2.1.0",
  sandbox_mode: "native",
  disabled: false,
  probes: {},
  breakers: [],
  tiers: [],
  scorecard: {},
  status_summary: {
    status: "needs_login",
    severity: "error",
    label_zh: "需要登录",
    reason_zh: "登录凭证已过期或缺失，需要重新认证。",
    secondary_reasons_zh: [],
    cooldown_until: null,
    action_kind: "login",
    login_supported: true,
    login_command_display: "claude auth login",
    config_guide_zh: "请在独立终端运行 claude auth login 完成登录。",
    config_paths: [],
    env_keys: ["ANTHROPIC_API_KEY"],
    is_native: false,
    auth_unverified: false,
  },
};

const codexQuotaOut: Agent = {
  agent_id: "codex",
  display_name: "Codex CLI",
  family: "openai",
  executor: "cli",
  health: "L3",
  auth_state: "verified",
  version: "0.174.0",
  sandbox_mode: "native",
  disabled: false,
  probes: {},
  breakers: [{ key: "account:openai:default", state: "open", failure_kind: "quota_exhausted", reason: "usage limit" }],
  tiers: [
    {
      tier: "flagship",
      blocked: false,
      models: Array.from({ length: 10 }, (_, i) => ({ slug: `gpt-model-${i + 1}`, credential: "verified", denied: false })),
    },
  ],
  scorecard: {},
  status_summary: {
    status: "quota_exhausted",
    severity: "error",
    label_zh: "额度已用尽",
    reason_zh: "API 额度已用尽，等待冷却或重置熔断后恢复。",
    secondary_reasons_zh: [],
    cooldown_until: "2099-01-01T12:00:00Z",
    action_kind: "reset_breaker",
    login_supported: true,
    login_command_display: "codex login",
    config_guide_zh: "请运行 codex login。",
    config_paths: [],
    env_keys: ["OPENAI_API_KEY"],
    is_native: false,
    auth_unverified: false,
  },
};

const kimiReady: Agent = {
  agent_id: "kimi-code",
  display_name: "Kimi Code",
  family: "moonshot",
  executor: "cli",
  health: "L3",
  auth_state: "verified",
  version: "0.42.0",
  sandbox_mode: "native",
  disabled: false,
  probes: {},
  breakers: [],
  tiers: [{ tier: "flagship", blocked: false, models: [{ slug: "kimi-for-coding", credential: "verified", denied: false }] }],
  scorecard: {},
  status_summary: {
    status: "ready",
    severity: "ok",
    label_zh: "可用",
    reason_zh: "状态正常，可直接路由任务。",
    secondary_reasons_zh: [],
    cooldown_until: null,
    action_kind: null,
    login_supported: true,
    login_command_display: "kimi login",
    config_guide_zh: "",
    config_paths: [],
    env_keys: [],
    is_native: false,
    auth_unverified: false,
  },
};

const nativeResearch: Agent = {
  agent_id: "native:research",
  display_name: "Antigravity 调研助手",
  family: "google",
  executor: "native",
  health: "L3",
  auth_state: "verified",
  version: "host-builtin",
  sandbox_mode: "native",
  disabled: false,
  probes: {},
  breakers: [],
  tiers: [],
  scorecard: {},
  status_summary: {
    status: "ready",
    severity: "ok",
    label_zh: "内置可用",
    reason_zh: "状态正常，可直接路由任务。",
    secondary_reasons_zh: [],
    cooldown_until: null,
    action_kind: null,
    login_supported: false,
    login_command_display: null,
    config_guide_zh: "",
    config_paths: [],
    env_keys: [],
    is_native: true,
    auth_unverified: false,
  },
};

const runningWorker: Worker = {
  run_id: "run-a",
  run_objective: "优化调度台界面",
  task_id: "t-run-1",
  role: "implement",
  agent_id: "kimi-code",
  family: "moonshot",
  state: "running",
  is_native: false,
  worker_bucket: "cli_running",
  model: "kimi-for-coding",
  tier: "flagship",
  effort: "high",
  sandbox_mode: "native",
  summary: "重构智能体管理页为单行全宽布局",
  goal: "Long English prompt that should NOT dominate the card",
  write_scope: ["frontend/src/Operations.tsx"],
  live_state: { phase: "running", activity: "正在编写 Operations.tsx", elapsed_s: 28, tool_use_count: 5 },
};

const crossRunWorker: Worker = {
  ...runningWorker,
  run_id: "run-b",
  run_objective: "另一个后台项目",
  task_id: "t-other-1",
  agent_id: "codex",
  model: "gpt-6.2-astra",
  summary: "分析跨项目性能瓶颈",
};

const tasks: Task[] = [
  { task_id: "t-done", agent_id: "kimi-code", model: "kimi-for-coding", role: "design", state: "accepted", summary: "完成交互方案设计", goal: "Design", revision: 2, write_scope: [], allowed_actions: [], scope_leases: [], duration_s: 12 },
  { task_id: "t-queued", agent_id: "codex", model: "gpt-6.2-astra", role: "verify_review", state: "queued", summary: "等待跨家族代码盲审", goal: "Review", revision: 1, write_scope: [], allowed_actions: ["cancel"], scope_leases: [] },
  { task_id: "t-failed", agent_id: "codex", model: "gpt-6.2-astra", role: "implement", state: "failed", summary: "修复样式溢出问题", goal: "Fix CSS", revision: 2, write_scope: [], allowed_actions: ["reroute"], scope_leases: [] },
  { task_id: "t-hitl", agent_id: "kimi-code", model: "kimi-for-coding", role: "design", state: "needs_decision", summary: "确认登录弹窗交互策略", goal: "Confirm login", revision: 2, write_scope: [], allowed_actions: ["continue"], scope_leases: [] },
];

const richSnapshot: Snapshot = {
  paths: { config_dir: "D:/Oh-Bros/config" },
  policy: { full: { preset: "flagship", min_tier: "flagship", min_effort: "high" } },
  concurrency: { active_slots: 2, max_global: 16, queued_count: 1 },
  summary_counts: { running: 2, queued: 1, needs_decision: 1, failed: 1 },
  overview_summary: {
    running_count: 2,
    queued_count: 1,
    selected_attention_count: 2,
    global_attention_count: 2,
    agents_ready: 1,
    agents_total: 3,
    agents_issue_count: 2,
    issue_agents: [
      { agent_id: "claude-code", display_name: "Claude Code", status: "needs_login", label_zh: "需要登录", action_kind: "login" },
      { agent_id: "codex", display_name: "Codex CLI", status: "quota_exhausted", label_zh: "额度已用尽", action_kind: "reset_breaker" },
    ],
  },
  active_workers: [runningWorker, crossRunWorker],
  runs: [runA],
  agents: [kimiReady, nativeResearch, codexQuotaOut, claudeNeedsLogin],
  telemetry: { totals: {}, by_agent: [], worktrees: {} },
  selected_run: { run: runA, tasks, integrations: [], decisions: [], can_apply: false, can_rollback: false },
};

function mount(initial = richSnapshot, replies: Record<string, (args: Data) => Data> = {}) {
  const call = vi.fn(async (name: string, args: Data = {}) => (name === "snapshot" ? initial : replies[name]?.(args) ?? {}));
  render(<Dashboard transport={new MockTransport(call as MockTransport["call"], initial)} />);
  return { call };
}

it("shows clean 3-metric overview without confusing slot ratios, surfaces global alert banner, and jumps to Agents", () => {
  mount();
  expect(screen.queryByText(/并发槽位/)).toBeNull();
  expect(screen.queryByText(/Workers/)).toBeNull();
  expect(screen.getByText("正在执行")).toBeTruthy();
  expect(screen.getByText("等待处理")).toBeTruthy();
  expect(screen.getByText("1 / 3")).toBeTruthy();

  const banner = screen.getByRole("status");
  expect(banner.textContent).toContain("Claude Code（需要登录）");
  expect(banner.textContent).toContain("Codex CLI（额度已用尽）");
  fireEvent.click(within(banner).getByRole("button", { name: /前往处理/ }));
  expect(screen.getByRole("heading", { name: "智能体管理" })).toBeTruthy();
});

it("fuses active worker cards with Chinese summary, model, cross-run badge, no dark/light phase bar, and orders attention strip", () => {
  mount();
  // No cryptic 5-segment .phases bar anywhere
  expect(document.querySelector(".phases")).toBeNull();
  const cards = screen.getAllByRole("article");
  expect(cards).toHaveLength(2);
  expect(within(cards[0]).getByText("重构智能体管理页为单行全宽布局")).toBeTruthy();
  expect(within(cards[0]).getByText("kimi-for-coding")).toBeTruthy();
  expect(within(cards[0]).getByText(/当前阶段：正在执行/)).toBeTruthy();
  expect(within(cards[1]).getByText(/其他运行：另一个后台项目/)).toBeTruthy();

  // Attention strip ordered: needs_decision > failed > queued
  const attention = screen.getByRole("region", { name: "待处理与排期任务" });
  const rows = within(attention).getAllByRole("button");
  expect(rows.map((r) => r.getAttribute("data-state"))).toEqual(["needs_decision", "failed", "queued"]);
  expect(rows[0].textContent).toContain("确认登录弹窗交互策略");
});

it("renders full-width single-row Agents sorted unhealthy-first, collapses >8 models, and completes login -> check -> verified loop", async () => {
  vi.useFakeTimers();
  let checkCalls = 0;
  const { call } = mount(richSnapshot, {
    agent_action: (args) => {
      if (args.action === "launch_login" && args.agent_id === "claude-code") {
        return { ok: true, mode: "launched", job_id: "login-1", agent_id: "claude-code", command_display: "claude auth login", status: "running", message_zh: "已在新窗口打开登录命令。" };
      }
      if (args.action === "check_login" && args.agent_id === "claude-code") {
        checkCalls++;
        return checkCalls === 1
          ? { ok: true, job_id: "login-1", status: "unchanged", message_zh: "等待完成认证" }
          : { ok: true, job_id: "login-1", status: "verified", message_zh: "登录验证通过，已恢复可用。" };
      }
      return { ok: true };
    },
  });

  fireEvent.click(within(screen.getByRole("navigation", { name: "主导航" })).getByRole("button", { name: /智能体/ }));
  const rows = screen.getAllByRole("article");
  // External agents sorted unhealthy-first (claude-code needs_login, codex quota_exhausted, kimi-code ready), then native group
  expect(rows.map((r) => r.querySelector("h3")?.textContent)).toEqual([
    "Claude Code",
    "Codex CLI",
    "Kimi Code",
    "Antigravity 调研助手",
  ]);
  // Native group has no login button
  expect(within(rows[3]).queryByRole("button", { name: /登录/ })).toBeNull();
  // Model pill overflow collapsed cleanly for Codex (10 models -> 8 visible + "+2 个模型")
  expect(within(rows[1]).getByRole("button", { name: "+2 个模型" })).toBeTruthy();
  fireEvent.click(within(rows[1]).getByRole("button", { name: "+2 个模型" }));
  expect(within(rows[1]).getByText("gpt-model-10")).toBeTruthy();

  // Launch login and poll through unchanged -> verified
  fireEvent.click(within(rows[0]).getByRole("button", { name: "去登录" }));
  await act(async () => { await Promise.resolve(); });
  expect(within(rows[0]).getByText(/已在新窗口打开登录命令/)).toBeTruthy();
  await act(async () => { await vi.advanceTimersByTimeAsync(2100); });
  await act(async () => { await vi.advanceTimersByTimeAsync(2100); });
  expect(within(rows[0]).getByText(/登录验证通过/)).toBeTruthy();
  expect(call).toHaveBeenCalledWith("agent_action", { action: "launch_login", agent_id: "claude-code" });
  expect(call).toHaveBeenCalledWith("agent_action", { action: "check_login", agent_id: "claude-code", job_id: "login-1" });
});

it("supports one-click Chinese preset switching with preview gate, exact active detection, and collapsed advanced settings", async () => {
  let savedPreset = "default";
  const presets = {
    default: { min_tier: "fast", min_effort: null },
    no_fast: { min_tier: "workhorse", min_effort: "high" },
    flagship: { min_tier: "flagship", min_effort: "high" },
  };
  const { call } = mount(richSnapshot, {
    config_get: () => ({
      preferences_path: "D:/Oh-Bros/config/preferences.yaml",
      machine_path: "D:/Oh-Bros/config/machine.yaml",
      preferences: {
        parsed: { routing: { preset: savedPreset, per_role: { verify_review: { min_tier: "flagship" } } } },
        raw_yaml: "routing:\n  preset: " + savedPreset,
        raw_sha256: "sha-v1",
        routing_policy: presets[savedPreset as keyof typeof presets],
        error: null,
      },
      machine: { parsed: {}, raw_yaml: "{}", error: null, has_active_unconfined_workers: false, active_unconfined_task_ids: [] },
      presets,
    }),
    config_preview: () => ({
      valid: true,
      routes: [
        { role: "explore", agent_id: "native:research", model: "host-default", tier: "workhorse", ok: true },
        { role: "implement", agent_id: "kimi-code", model: "kimi-for-coding", tier: "flagship", ok: true },
      ],
      warnings: [],
    }),
    config_save: (args) => {
      savedPreset = String(args.preset);
      return { ok: true, raw_sha256: "sha-v2" };
    },
  });

  fireEvent.click(screen.getByRole("button", { name: "策略配置" }));
  const presetGroup = await screen.findByRole("group", { name: "一键策略档位" });
  const defaultBtn = within(presetGroup).getByRole("button", { name: /智能自动（默认）/ });
  const flagshipBtn = within(presetGroup).getByRole("button", { name: /旗舰最高质量/ });
  expect(defaultBtn.getAttribute("aria-pressed")).toBe("true");
  expect(flagshipBtn.getAttribute("aria-pressed")).toBe("false");
  expect(screen.getByText(/已保留 1 项高级覆盖/)).toBeTruthy();

  // Advanced settings collapsed by default
  const adv = document.querySelector("details.advanced-config")!;
  expect(adv.hasAttribute("open")).toBe(false);

  // One-click switch to Flagship runs preview then saves with preset + expected_sha256
  fireEvent.click(flagshipBtn);
  await waitFor(() =>
    expect(call).toHaveBeenCalledWith("config_save", {
      target: "preferences",
      preset: "flagship",
      expected_sha256: "sha-v1",
    }),
  );
  await screen.findByText(/已切换为「旗舰最高质量」/);
  expect(document.querySelectorAll("[style]").length).toBe(0);
});

it("blocks one-click preset switching while unsaved advanced edits exist and reloads on structured conflict", async () => {
  let sha = "sha-a";
  let configGets = 0;
  const presets = {
    default: { min_tier: "fast", min_effort: null },
    no_fast: { min_tier: "workhorse", min_effort: "high" },
    flagship: { min_tier: "flagship", min_effort: "high" },
  };
  const { call } = mount(richSnapshot, {
    config_get: () => {
      configGets++;
      return {
        preferences_path: "D:/Oh-Bros/config/preferences.yaml",
        machine_path: "D:/Oh-Bros/config/machine.yaml",
        preferences: {
          parsed: { routing: { preset: "default" }, concurrency: { max_global: 4 } },
          raw_yaml: "routing:\n  preset: default\nconcurrency:\n  max_global: 4",
          raw_sha256: sha,
          routing_policy: presets.default,
          error: null,
        },
        machine: { parsed: {}, raw_yaml: "{}", error: null, has_active_unconfined_workers: false, active_unconfined_task_ids: [] },
        presets,
      };
    },
    config_preview: () => ({ valid: true, routes: [], warnings: [] }),
    config_save: () => {
      sha = "sha-b";
      throw Object.assign(Error("preferences changed"), { conflict: true });
    },
  });

  fireEvent.click(screen.getByRole("button", { name: "策略配置" }));
  const presetGroup = await screen.findByRole("group", { name: "一键策略档位" });
  const flagshipBtn = within(presetGroup).getByRole("button", { name: /旗舰最高质量/ }) as HTMLButtonElement;
  expect(flagshipBtn.disabled).toBe(false);

  // Edit advanced concurrency -> one-click preset buttons must disable so draft is never silently lost
  fireEvent.click(document.querySelector("details.advanced-config > summary")!);
  fireEvent.change(screen.getByLabelText(/全局最大并发/), { target: { value: "2" } });
  expect(flagshipBtn.disabled).toBe(true);
  expect(screen.getByText(/未保存的高级配置/)).toBeTruthy();

  // Toggling from Form -> Raw YAML must KEEP preset buttons disabled so draft cannot be bypassed
  fireEvent.click(screen.getByRole("button", { name: "Raw YAML" }));
  expect(flagshipBtn.disabled).toBe(true);

  // Discard draft -> one-click preset re-enables; structured conflict triggers reload with new sha
  fireEvent.click(screen.getByRole("button", { name: "放弃更改" }));
  const reloadedGroup = await screen.findByRole("group", { name: "一键策略档位" });
  const reloadedFlagship = within(reloadedGroup).getByRole("button", { name: /旗舰最高质量/ });
  const getsBefore = configGets;
  fireEvent.click(reloadedFlagship);
  await waitFor(() => expect(configGets).toBeGreaterThan(getsBefore));
  expect(call).toHaveBeenCalledWith("config_save", { target: "preferences", preset: "flagship", expected_sha256: "sha-a" });
});

it("syncs machine sandbox agent when agents arrive on a later snapshot poll", async () => {
  let pollCount = 0;
  const emptyAgentsSnapshot: Snapshot = { ...richSnapshot, agents: [], overview_summary: null };
  const call = vi.fn(async (name: string) => {
    if (name === "snapshot") {
      pollCount++;
      return pollCount >= 2 ? { ...emptyAgentsSnapshot, agents: [kimiReady] } : emptyAgentsSnapshot;
    }
    if (name === "config_get") {
      return {
        preferences_path: "p",
        machine_path: "m",
        preferences: { parsed: {}, raw_yaml: "{}", raw_sha256: "s1", routing_policy: {}, error: null },
        machine: { parsed: {}, raw_yaml: "{}", error: null, has_active_unconfined_workers: false, active_unconfined_task_ids: [] },
        presets: { default: { min_tier: "fast", min_effort: null } },
      };
    }
    if (name === "config_preview") return { valid: true, routes: [], warnings: [] };
    return { ok: true };
  });
  render(<Dashboard transport={new MockTransport(call as MockTransport["call"], emptyAgentsSnapshot)} />);
  fireEvent.click(screen.getByRole("button", { name: "策略配置" }));
  await screen.findByText(/高级设置/);
  fireEvent.click(document.querySelector("details.advanced-config > summary")!);
  // Refresh snapshot so kimi-code arrives after initial empty render
  fireEvent.click(screen.getByRole("button", { name: "刷新" }));
  await waitFor(() => {
    const sel = screen.getByRole("combobox", { name: "智能体" }) as HTMLSelectElement;
    expect(sel.value).toBe("kimi-code");
  });
  fireEvent.change(screen.getByLabelText("写入沙箱"), { target: { value: "worktree_unconfined" } });
  expect((screen.getByRole("button", { name: "保存 machine.yaml" }) as HTMLButtonElement).disabled).toBe(false);
  // Pending sandbox draft must also lock one-click preset buttons
  const presetGroup = screen.getByRole("group", { name: "一键策略档位" });
  expect((within(presetGroup).getByRole("button", { name: /智能自动/ }) as HTMLButtonElement).disabled).toBe(true);

  // Saving preferences while a machine sandbox edit is pending must preserve the pending sandbox mode
  fireEvent.change(screen.getByLabelText(/全局最大并发/), { target: { value: "4" } });
  await waitFor(() => expect((screen.getByRole("button", { name: "保存高级配置" }) as HTMLButtonElement).disabled).toBe(false));
  fireEvent.click(screen.getByRole("button", { name: "保存高级配置" }));
  await waitFor(() => expect(call).toHaveBeenCalledWith("config_save", expect.objectContaining({ target: "preferences" })));
  expect((screen.getByLabelText("写入沙箱") as HTMLSelectElement).value).toBe("worktree_unconfined");
});

it("persists login polling across tab switches, survives transient check errors, and keeps polling after manual still_blocked", async () => {
  vi.useFakeTimers();
  let checkCount = 0;
  const { call } = mount(richSnapshot, {
    agent_action: (args) => {
      if (args.action === "launch_login" && args.agent_id === "claude-code") {
        return { ok: true, mode: "launched", job_id: "login-tab-1", agent_id: "claude-code", status: "running", message_zh: "登录窗口已打开" };
      }
      if (args.action === "verify_login" && args.agent_id === "claude-code") {
        return { ok: true, status: "still_blocked", reason_zh: "尚未完成授权" };
      }
      if (args.action === "check_login" && args.agent_id === "claude-code") {
        checkCount++;
        if (checkCount === 1) throw Error("transient network glitch");
        return { ok: true, job_id: "login-tab-1", status: "verified", message_zh: "后台恢复已验证" };
      }
      return { ok: true };
    },
  });

  const nav = screen.getByRole("navigation", { name: "主导航" });
  fireEvent.click(within(nav).getByRole("button", { name: /智能体/ }));
  const claudeRow = screen.getAllByRole("article")[0];
  fireEvent.click(within(claudeRow).getByRole("button", { name: "去登录" }));
  await act(async () => { await Promise.resolve(); });

  // Manual verify while window is open returns still_blocked without killing background polling or passing job_id
  fireEvent.click(within(claudeRow).getByRole("button", { name: "我已登录，立即检测" }));
  await act(async () => { await Promise.resolve(); });
  expect(call).toHaveBeenCalledWith("agent_action", { action: "verify_login", agent_id: "claude-code" });
  expect(within(claudeRow).getByText(/登录窗口仍在自动监听中/)).toBeTruthy();

  // Switch away to Monitor and let 2 polls run (1st throws transient error, 2nd succeeds with verified)
  fireEvent.click(within(nav).getByRole("button", { name: "实时监控" }));
  await act(async () => { await vi.advanceTimersByTimeAsync(2100); });
  await act(async () => { await vi.advanceTimersByTimeAsync(2100); });

  // Switch back to Agents -> verified state is preserved across tab switch!
  fireEvent.click(within(nav).getByRole("button", { name: /智能体/ }));
  expect(within(screen.getAllByRole("article")[0]).getByText(/后台恢复已验证/)).toBeTruthy();
});

it("pins worker revision on quick-cancel and reconciles newer selected task states over stale active_workers", async () => {
  const rangedRun = {
    ...runA,
    mission_ref: "file:////evil-smb/share/MISSION.md",
    task_counts: { accepted: 1, queued: 1, failed: 1, needs_decision: 1, total: 4 },
  };
  const racedSnapshot: Snapshot = {
    ...richSnapshot,
    runs: [rangedRun],
    active_workers: [
      { ...runningWorker, task_id: "t-cancel-race", revision: 7, state: "running", summary: "执行可取消任务" },
      { ...runningWorker, task_id: "t-hitl", revision: 2, state: "queued", summary: "旧状态排队" },
    ],
    selected_run: {
      ...richSnapshot.selected_run!,
      run: rangedRun,
      tasks: [
        { ...tasks[3], task_id: "t-hitl", revision: 2, state: "needs_decision", summary: "确认登录弹窗交互策略" },
        { ...tasks[0], task_id: "t-cancel-race", revision: 7, state: "running", summary: "执行可取消任务", allowed_actions: ["cancel"] },
      ],
    },
  };
  const { call } = mount(racedSnapshot, {
    // Task already retried to revision 8 by the time task_detail returns!
    task_detail: () => ({
      task: { ...tasks[0], task_id: "t-cancel-race", revision: 8, attempt: 2, state: "running", allowed_actions: ["cancel"] },
      events: [],
      last_seq: 0,
      files: [],
      checks: [],
      findings: [],
      open_questions: [],
    }),
    task_decide: () => ({ ok: true }),
  });

  // Attention strip must keep needs_decision (NOT downgraded to queued by stale active_worker)
  const attention = screen.getByRole("region", { name: "待处理与排期任务" });
  expect(within(attention).getByText("待确认")).toBeTruthy();
  expect(within(attention).queryByText("排队中")).toBeNull();

  // History summary uses task_counts.total (4) without double-counting the total key itself
  expect(document.querySelector("details.history > summary")?.textContent).toContain("共 4 项");

  // Quick-cancel pins revision 7 from the card, NOT revision 8 from delayed task_detail
  const cancelCard = screen.getAllByRole("article")[0];
  fireEvent.click(within(cancelCard).getByRole("button", { name: "取消任务" }));
  await screen.findByText(/t-cancel-race · Revision 7/);
  fireEvent.click(screen.getByRole("button", { name: "提交决定" }));
  await waitFor(() =>
    expect(call).toHaveBeenCalledWith("task_decide", {
      run_id: "run-a",
      task_id: "t-cancel-race",
      revision: 7,
      decision: "cancel",
      feedback: "",
    }),
  );

  // Ops tab must suppress remote SMB/UNC file://// MISSION.md links
  const nav = screen.getByRole("navigation", { name: "主导航" });
  fireEvent.click(within(nav).getByRole("button", { name: "运维" }));
  expect(screen.queryByRole("button", { name: "MISSION.md" })).toBeNull();
});


