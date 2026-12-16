import { createContext, useContext, useEffect, useRef, useState, type Dispatch, type ReactNode, type SetStateAction } from "react";
import type { OhBrosTransport } from "./transport";
import type { Agent, AgentStatusSummary, Data, IssueAgentBrief, LoginJobState, OverviewSummary, Rows, Snapshot, Tab } from "./types";

export const Console = createContext<{
  transport: OhBrosTransport;
  snapshot: Snapshot;
  busy: boolean;
  interval: number;
  jump: (id: string) => void;
  goTab: (tab: Tab) => void;
  refreshNow: () => void;
  perform: (work: () => Promise<void>) => void;
  error: (message: string) => void;
  message: string;
  loginJobs: Record<string, LoginJobState>;
  setLoginJobs: Dispatch<SetStateAction<Record<string, LoginJobState>>>;
}>(null!);

export const useConsole = () => useContext(Console);

export function useRead<T>(read: () => Promise<T>, key: string, interval = 0): { value?: T; error?: string } {
  const [result, set] = useState<{ key: string; value?: T; error?: string }>();
  const latest = useRef(read);
  latest.current = read;
  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function fetch() {
      try {
        const value = await latest.current();
        if (active) set({ key, value });
      } catch (error) {
        if (active) set({ key, error: String(error) });
      }
      if (active && interval) timer = setTimeout(fetch, interval);
    }
    if (key) void fetch();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [key, interval]);
  return result?.key === key ? result : {};
}

export const ROLE_ZH: Record<string, string> = {
  explore: "代码调研",
  design: "方案设计",
  implement: "代码实现",
  verify_review: "独立评审",
  verify_ui: "界面验证",
};

export const TASK_STATE_ZH: Record<string, string> = {
  running: "执行中",
  queued: "排队中",
  prepared: "待派发",
  succeeded: "已完成",
  accepted: "已验收",
  failed: "执行失败",
  interrupted: "已中断",
  cancelled: "已取消",
  needs_decision: "待确认",
};

export const PHASE_ZH: Record<string, string> = {
  claiming: "领取任务中",
  worktree: "准备工作空间",
  hydrating: "加载运行环境",
  running: "正在执行",
  verifying: "自动校验中",
  finished: "已完成",
  native: "原生调度中",
  prepared: "等待派发",
  queued: "排队等待中",
};

export const TIER_ZH: Record<string, string> = {
  flagship: "旗舰",
  workhorse: "主力",
  fast: "快速",
};

export const DECISION_ZH: Record<string, string> = {
  accept: "接受通过",
  continue: "继续修正",
  reroute: "改派智能体",
  cancel: "取消任务",
};

export type PresetInfo = {
  key: string;
  name: string;
  tag: string;
  desc: string;
};

export const PRESET_CATALOG: Record<string, PresetInfo> = {
  default: {
    key: "default",
    name: "智能自动（默认）",
    tag: "速度与质量兼顾",
    desc: "简单调研允许使用轻量快速模型节省时间；代码实现、设计与评审仍按风险自动匹配高配模型。",
  },
  no_fast: {
    key: "no_fast",
    name: "稳妥增强",
    tag: "禁用轻量 · 主力起步",
    desc: "所有任务不再降级到轻量模型，最低从主力模型起步并开启高强度推理，输出更稳健。",
  },
  flagship: {
    key: "flagship",
    name: "旗舰最高质量",
    tag: "全员旗舰 · 深度思考",
    desc: "强制所有智能体只使用各家最强旗舰模型与高推理深度，适合复杂核心改动（耗时与额度消耗较高）。",
  },
};

export function presetShortLabel(key?: string | null): string {
  if (!key) return "智能自动";
  if (key === "default") return "智能自动";
  if (key === "no_fast") return "稳妥增强";
  if (key === "flagship") return "旗舰最高质量";
  return key;
}

export function roleLabel(role?: string | null): string {
  if (!role) return "任务执行";
  return ROLE_ZH[role] ?? role;
}

export function taskStateLabel(state?: string | null): string {
  if (!state) return "未知";
  return TASK_STATE_ZH[state] ?? state;
}

export function phaseLabel(phase?: string | null): string {
  if (!phase) return "等待开始";
  return PHASE_ZH[phase] ?? phase;
}

export function tierLabel(tier?: string | null): string {
  if (!tier) return "";
  return TIER_ZH[tier] ?? tier;
}

export function displayTaskSummary(item: { summary?: string | null; goal?: string | null; role?: string | null }): string {
  const explicit = (item.summary ?? "").trim();
  if (explicit) return explicit;
  const rawGoal = (item.goal ?? "").trim();
  if (rawGoal) {
    const first = rawGoal
      .split(/\r?\n/)
      .map((line) => line.replace(/^[\s#>*\-•`]+/, "").replace(/`/g, "").trim())
      .find(Boolean);
    if (first) {
      const collapsed = first.replace(/\s+/g, " ");
      return collapsed.length > 72 ? collapsed.slice(0, 72).trimEnd() + "…" : collapsed;
    }
  }
  return roleLabel(item.role);
}

export function formatDuration(seconds?: number | null): string {
  if (typeof seconds !== "number" || !Number.isFinite(seconds) || seconds < 0) return "";
  const total = Math.round(seconds);
  if (total < 60) return `${total}s`;
  const mins = Math.floor(total / 60);
  const rem = total % 60;
  return rem ? `${mins}分${rem}秒` : `${mins}分钟`;
}

export function formatCooldown(iso?: string | null): string {
  if (!iso) return "";
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return iso;
  const diffMin = Math.ceil((ts - Date.now()) / 60000);
  const dt = new Date(ts);
  const hh = String(dt.getHours()).padStart(2, "0");
  const mm = String(dt.getMinutes()).padStart(2, "0");
  if (diffMin <= 0) return `预计 ${hh}:${mm}（冷却即将结束）`;
  if (diffMin < 60) return `预计 ${hh}:${mm} 恢复（约 ${diffMin} 分钟后）`;
  const hrs = Math.floor(diffMin / 60);
  const rem = diffMin % 60;
  return `预计 ${hh}:${mm} 恢复（约 ${hrs} 小时${rem ? rem + " 分" : ""}后）`;
}

export function isNativeAgent(agent: Pick<Agent, "agent_id" | "executor">): boolean {
  return agent.executor === "native" || agent.agent_id.startsWith("native:");
}

export function deriveAgentStatus(agent: Agent): AgentStatusSummary {
  const native = isNativeAgent(agent);
  const rawSummary = agent.status_summary;
  if (
    rawSummary &&
    typeof rawSummary === "object" &&
    typeof rawSummary.status === "string" &&
    typeof rawSummary.label_zh === "string"
  ) {
    return {
      ...rawSummary,
      severity: typeof rawSummary.severity === "string" ? rawSummary.severity : "muted",
      reason_zh: typeof rawSummary.reason_zh === "string" ? rawSummary.reason_zh : "",
      secondary_reasons_zh: Array.isArray(rawSummary.secondary_reasons_zh) ? rawSummary.secondary_reasons_zh : [],
      cooldown_until: rawSummary.cooldown_until ?? null,
      action_kind: rawSummary.action_kind ?? null,
      login_supported: Boolean(rawSummary.login_supported),
      login_command_display: rawSummary.login_command_display ?? null,
      config_guide_zh: typeof rawSummary.config_guide_zh === "string" ? rawSummary.config_guide_zh : "",
      config_paths: Array.isArray(rawSummary.config_paths) ? rawSummary.config_paths : [],
      env_keys: Array.isArray(rawSummary.env_keys) ? rawSummary.env_keys : [],
      is_native: typeof rawSummary.is_native === "boolean" ? rawSummary.is_native : native,
      auth_unverified: Boolean(rawSummary.auth_unverified),
    };
  }
  const openBreakers = (agent.breakers ?? []).filter((b) => b.state === "open");
  const halfOpen = (agent.breakers ?? []).filter((b) => b.state === "half_open");
  const authBreaker = openBreakers.find((b) => b.failure_kind === "auth_expired");
  const quotaBreaker = openBreakers.find((b) => b.failure_kind === "quota_exhausted");
  const rateBreaker = openBreakers.find((b) => b.failure_kind === "rate_limited");

  if (agent.disabled) {
    return {
      status: "disabled",
      severity: "muted",
      label_zh: "已手动停用",
      reason_zh: "已手动停用，当前不会参与任务分配。",
      secondary_reasons_zh: openBreakers.map((b) => String(b.reason || b.key || "")).filter(Boolean),
      cooldown_until: null,
      action_kind: "enable",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  if (agent.health === "absent") {
    return {
      status: "absent",
      severity: "muted",
      label_zh: "未安装",
      reason_zh: "未在本机检测到该 CLI，安装后可点击刷新状态。",
      secondary_reasons_zh: [],
      cooldown_until: null,
      action_kind: "refresh",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  if (!native && (authBreaker || agent.auth_state === "required" || agent.auth_state === "failed")) {
    const loginSupported = ["claude-code", "codex", "kimi-code", "omp", "cursor-agent", "antigravity"].includes(agent.agent_id);
    return {
      status: "needs_login",
      severity: "error",
      label_zh: loginSupported ? "需要登录" : "需要配置凭证",
      reason_zh: "未检测到有效登录凭证（或登录已过期），完成后即可恢复调度。",
      secondary_reasons_zh: [],
      cooldown_until: authBreaker?.cooldown_until ?? null,
      action_kind: loginSupported ? "login" : "configure_auth",
      login_supported: loginSupported,
      login_command_display:
        agent.agent_id === "claude-code"
          ? "claude auth login"
          : agent.agent_id === "codex"
            ? "codex login"
            : agent.agent_id === "kimi-code"
              ? "kimi login"
              : agent.agent_id === "omp"
                ? "omp login"
                : agent.agent_id === "cursor-agent"
                  ? "cursor-agent login"
                  : agent.agent_id === "antigravity"
                    ? "agy login"
                    : null,
      config_guide_zh: "请完成对应工具的登录或凭证配置后重新检测。",
      config_paths: [],
      env_keys: [],
      is_native: false,
      auth_unverified: false,
    };
  }
  if (quotaBreaker) {
    return {
      status: "quota_exhausted",
      severity: "error",
      label_zh: "额度已用尽",
      reason_zh: "账号额度已用尽，已自动暂停调度；冷却结束或充值后可重置恢复。",
      secondary_reasons_zh: [],
      cooldown_until: quotaBreaker.cooldown_until ?? null,
      action_kind: "reset_breaker",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  if (rateBreaker) {
    return {
      status: "rate_limited",
      severity: "warning",
      label_zh: "限流冷却中",
      reason_zh: "触发频率限制，正在冷却中，稍后将自动恢复。",
      secondary_reasons_zh: [],
      cooldown_until: rateBreaker.cooldown_until ?? null,
      action_kind: "reset_breaker",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  if (openBreakers.length > 0) {
    return {
      status: "breaker_open",
      severity: "error",
      label_zh: "已熔断断开",
      reason_zh: `熔断器打开：${String(openBreakers[0].reason || openBreakers[0].key || "连续执行异常")}`,
      secondary_reasons_zh: openBreakers.slice(1).map((b) => String(b.reason || b.key || "")).filter(Boolean),
      cooldown_until: openBreakers[0].cooldown_until ?? null,
      action_kind: "reset_breaker",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  if (halfOpen.length > 0) {
    return {
      status: "degraded",
      severity: "warning",
      label_zh: "待验证恢复",
      reason_zh: "熔断器处于半开状态，等待探测验证恢复。",
      secondary_reasons_zh: [],
      cooldown_until: halfOpen[0].cooldown_until ?? null,
      action_kind: "reset_breaker",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: native,
      auth_unverified: false,
    };
  }
  const authUnverified = !native && agent.auth_state === "unknown";
  return {
    status: "ready",
    severity: "ok",
    label_zh: native ? "内置可用" : "可用",
    reason_zh: "状态正常，可直接参与任务调度。",
    secondary_reasons_zh: authUnverified ? ["尚未验证凭据，可点击深度检测确认"] : [],
    cooldown_until: null,
    action_kind: null,
    login_supported: false,
    login_command_display: null,
    config_guide_zh: "",
    config_paths: [],
    env_keys: [],
    is_native: native,
    auth_unverified: authUnverified,
  };
}

const ISSUE_STATUS_SET = new Set(["needs_login", "quota_exhausted", "rate_limited", "breaker_open", "degraded"]);

export function deriveOverview(snapshot: Snapshot): OverviewSummary {
  const rawOv = snapshot.overview_summary;
  if (
    rawOv &&
    typeof rawOv === "object" &&
    typeof rawOv.running_count === "number" &&
    typeof rawOv.agents_ready === "number" &&
    typeof rawOv.agents_total === "number"
  ) {
    const issues = Array.isArray(rawOv.issue_agents) ? rawOv.issue_agents : [];
    return {
      running_count: rawOv.running_count,
      queued_count: typeof rawOv.queued_count === "number" ? rawOv.queued_count : 0,
      selected_attention_count: typeof rawOv.selected_attention_count === "number" ? rawOv.selected_attention_count : 0,
      global_attention_count: typeof rawOv.global_attention_count === "number" ? rawOv.global_attention_count : 0,
      agents_ready: rawOv.agents_ready,
      agents_total: rawOv.agents_total,
      agents_issue_count: typeof rawOv.agents_issue_count === "number" ? rawOv.agents_issue_count : issues.length,
      issue_agents: issues,
    };
  }
  const workers = Array.isArray(snapshot.active_workers) ? snapshot.active_workers : [];
  const agents = Array.isArray(snapshot.agents) ? snapshot.agents : [];
  const selectedTasks = snapshot.selected_run?.tasks ?? [];
  const installedCli = agents.filter((a) => !isNativeAgent(a) && a.health !== "absent" && !a.disabled);
  const issueAgents: IssueAgentBrief[] = [];
  let readyCount = 0;
  for (const agent of installedCli) {
    const ss = deriveAgentStatus(agent);
    if (ss.status === "ready") readyCount++;
    else if (ISSUE_STATUS_SET.has(ss.status)) {
      issueAgents.push({
        agent_id: agent.agent_id,
        display_name: agent.display_name,
        status: ss.status,
        label_zh: ss.label_zh,
        action_kind: ss.action_kind,
      });
    }
  }
  const counts = snapshot.summary_counts ?? {};
  const runningCount =
    typeof counts.running === "number" ? counts.running : workers.filter((w) => w.state === "running").length;
  const nativePrepared = workers.filter((w) => w.is_native && w.state === "prepared").length;
  const queuedCount =
    (typeof counts.queued === "number" ? counts.queued : workers.filter((w) => w.state === "queued").length) +
    nativePrepared;
  const selectedAttention = selectedTasks.filter((t) => t.state === "needs_decision" || t.state === "failed").length;
  const globalAttention =
    typeof counts.needs_decision === "number" || typeof counts.failed === "number"
      ? (Number(counts.needs_decision) || 0) + (Number(counts.failed) || 0)
      : selectedAttention;
  return {
    running_count: runningCount,
    queued_count: queuedCount,
    selected_attention_count: selectedAttention,
    global_attention_count: globalAttention,
    agents_ready: readyCount,
    agents_total: installedCli.length,
    agents_issue_count: issueAgents.length,
    issue_agents: issueAgents,
  };
}

export function detectPresetMatch(
  routing: Data | null | undefined,
  presets: Record<string, Data> | null | undefined,
): { matchedPreset: string | null; isCustom: boolean; overrideCount: number } {
  const effective = routing && typeof routing === "object" ? routing : {};
  const catalog = presets && typeof presets === "object" ? presets : {
    default: { min_tier: "fast", min_effort: null },
    no_fast: { min_tier: "workhorse", min_effort: "high" },
    flagship: { min_tier: "flagship", min_effort: "high" },
  };
  const tier = effective.min_tier ?? "fast";
  const effort = effective.min_effort ?? null;

  let matchedPreset: string | null = null;
  for (const [name, vals] of Object.entries(catalog)) {
    const expectedTier = vals?.min_tier ?? "fast";
    const expectedEffort = vals?.min_effort ?? null;
    if (tier === expectedTier && effort === expectedEffort) {
      matchedPreset = name;
      break;
    }
  }
  const perRoleCount = effective.per_role && typeof effective.per_role === "object"
    ? Object.values(effective.per_role).filter((v) => v && typeof v === "object" && Object.values(v as Data).some(Boolean)).length
    : 0;
  const deniedCount = Array.isArray(effective.denied_models) ? effective.denied_models.length : 0;
  const minLaneCount = effective.min_lane ? 1 : 0;
  const overrideCount = perRoleCount + (deniedCount > 0 ? 1 : 0) + minLaneCount;
  return { matchedPreset, isCustom: matchedPreset === null, overrideCount };
}

export const format = (value: unknown): string =>
  value == null ? "—" : typeof value === "object" ? JSON.stringify(value, null, 2) : String(value);

export type ColumnSpec = string | { key: string; label: string };

export function Grid({ rows, columns }: { rows: Rows; columns: ColumnSpec[] }) {
  const normalized = columns.map((col) => (typeof col === "string" ? { key: col, label: col } : col));
  return rows.length ? (
    <div className="scroll">
      <table>
        <thead>
          <tr>
            {normalized.map((col) => (
              <th key={col.key}>{col.label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, index) => (
            <tr key={index}>
              {normalized.map((col) => (
                <td key={col.key}>{format(row[col.key])}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  ) : (
    <small>暂无记录</small>
  );
}

export function Tags({ items }: { items: (string | null | undefined)[] }) {
  const clean = items.filter(Boolean);
  if (!clean.length) return null;
  return (
    <div className="tags">
      {clean.map((item, index) => (
        <span key={index}>{item}</span>
      ))}
    </div>
  );
}

export function FileButton({ uri, children, disabled }: { uri: string; children: ReactNode; disabled?: boolean }) {
  const { transport, error } = useConsole();
  return (
    <button
      disabled={disabled}
      onClick={() =>
        void transport
          .openFile(uri)
          .then((ok) => {
            if (!ok) error("宿主无法打开文件 · " + uri);
          })
          .catch((reason) => error(String(reason)))
      }
    >
      {children}
    </button>
  );
}

export function Dialog({
  title,
  close,
  children,
  drawer,
}: {
  title: string;
  close: () => void;
  children: ReactNode;
  drawer?: boolean;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const { message } = useConsole();
  useEffect(() => {
    const dialog = ref.current!;
    dialog.showModal();
    return () => dialog.close();
  }, []);
  return (
    <dialog
      ref={ref}
      className={drawer ? "drawer" : ""}
      aria-label={title}
      onCancel={(event) => {
        event.preventDefault();
        close();
      }}
    >
      <header>
        <h2>{title}</h2>
        <button aria-label="关闭" onClick={close}>
          ×
        </button>
      </header>
      {message && <p role="alert">{message}</p>}
      {children}
    </dialog>
  );
}

export function Select({
  label,
  value,
  options,
  labels,
  change,
}: {
  label: string;
  value: string;
  options: string[];
  labels?: Record<string, string>;
  change: (value: string) => void;
}) {
  return (
    <label>
      {label}
      <select value={value} onChange={(event) => change(event.target.value)}>
        {options.map((option) => (
          <option key={option} value={option}>
            {labels?.[option] ?? (option || "继承默认")}
          </option>
        ))}
      </select>
    </label>
  );
}

export const entries = (record: Data = {}, name: string) =>
  Object.entries(record).map(([key, value]) => ({ [name]: key, ...value }));
