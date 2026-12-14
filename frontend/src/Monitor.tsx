import { useEffect, useRef, useState } from "react";
import {
  DECISION_ZH,
  Dialog,
  FileButton,
  Grid,
  Select,
  Tags,
  displayTaskSummary,
  format,
  formatDuration,
  phaseLabel,
  roleLabel,
  taskStateLabel,
  useConsole,
  useRead,
} from "./shared";
import type {
  Data,
  DecisionReceipt,
  LivenessSnapshot,
  PhaseTimings,
  ReleaseGateView,
  Rows,
  RunActionMode,
  Task,
  TaskDetail,
  Worker,
} from "./types";

type PreviewBinding = { run_id: string; mode: RunActionMode; state_id: string; spec_digest: string };

function bindPreview(value: Data | undefined, run: string, mode: RunActionMode): PreviewBinding | null {
  if (!value || value.ok === false) return null;
  if (typeof value.state_id !== "string" || value.state_id.length === 0) return null;
  if (typeof value.spec_digest !== "string" || value.spec_digest.length === 0) return null;
  if (value.run_id !== run) return null;
  return { run_id: run, mode, state_id: value.state_id, spec_digest: value.spec_digest };
}

function previewStaleCode(error: unknown, result?: Data): string {
  const payload = (result ?? (error as Data | undefined)?.payload) as Data | undefined;
  const code = String(payload?.error ?? (error instanceof Error ? error.message : error ?? ""));
  if (payload && payload.ok !== false && result == null) return "";
  if (code === "preview_stale" || code === "preview_binding_required") return code;
  return "";
}

const INSPECTOR_PANELS = [
  { key: "timeline", label: "执行过程" },
  { key: "diff", label: "代码变更" },
  { key: "report", label: "报告与诊断" },
  { key: "brief", label: "任务说明" },
] as const;
type PanelKey = (typeof INSPECTOR_PANELS)[number]["key"];

const BUCKET_LABELS: Record<string, string> = {
  cli_running: "CLI 执行中",
  native_dispatched: "原生执行中",
  prepared_pending: "待派发",
};

const FLAME_PHASES: readonly [keyof PhaseTimings, string, string][] = [
  ["worktree_s", "工作树", "worktree"],
  ["hydrate_s", "环境加载", "hydrate"],
  ["baseline_s", "基线校验", "baseline"],
  ["spawn_s", "进程启动", "spawn"],
  ["ttft_s", "首字等待", "ttft"],
  ["agent_exec_s", "模型执行", "agent_exec"],
  ["checks_s", "自动校验", "checks"],
  ["integration_s", "合并集成", "integration"],
  ["dead_air_s", "空等停顿", "dead_air"],
];

const RISK_ZH: Record<string, string> = {
  low: "低风险",
  medium: "中风险",
  high: "高风险",
  critical: "关键风险",
};

const LANE_ZH: Record<string, string> = {
  fast: "快速通道 (fast)",
  standard: "标准通道 (standard)",
  deep: "深度通道 (deep)",
};

type Target = { run_id: string; task_id: string; revision?: number };
type DeliveryNotice = { onDelivery: (receipt: string) => void };
type FlameEntry = { key: keyof PhaseTimings; zh: string; label: string; value: number; title: string };

type AttentionItem = {
  run_id: string;
  task_id: string;
  state: string;
  revision?: number;
  summary: string;
  role?: string | null;
  agent_id?: string | null;
  model?: string | null;
  queue_position?: number | null;
  cross_run_objective?: string | null;
  priority: number;
};

function positiveSeconds(raw: unknown): number {
  return typeof raw === "number" && Number.isFinite(raw) && raw > 0 ? raw : 0;
}

function isBufferedOutput(timings: PhaseTimings): boolean {
  const rawTtft = positiveSeconds(timings.ttft_s);
  const rawExec = positiveSeconds(timings.agent_exec_s);
  return (
    Boolean(timings.output_buffered) ||
    (timings.output_buffered !== false &&
      rawExec >= 5 &&
      rawTtft > 0 &&
      rawTtft / rawExec >= 0.98)
  );
}

function phaseTimingEntries(timings?: PhaseTimings | null): FlameEntry[] {
  if (!timings || typeof timings !== "object") return [];
  const rawTtft = positiveSeconds(timings.ttft_s);
  const rawExec = positiveSeconds(timings.agent_exec_s);
  const rawSpawn = positiveSeconds(timings.spawn_s);
  const isBuffered = isBufferedOutput(timings);
  // spawn_s starts at process spawn, so it is already contained in ttft_s (spawn -> first token)
  // and in agent_exec_s (spawn -> completion). Carve it out of those segments instead of counting it twice.
  const spawnSeg = rawExec > 0 ? Math.min(rawSpawn, rawExec) : rawSpawn;
  const ttftTotal = rawExec > 0 ? Math.min(rawTtft, rawExec) : rawTtft;
  const ttftSeg = isBuffered ? 0 : Math.max(0, ttftTotal - spawnSeg);
  const execSeg = isBuffered
    ? Math.max(0, rawExec - spawnSeg)
    : Math.max(0, rawExec - Math.max(ttftTotal, spawnSeg));
  const items: FlameEntry[] = [];
  for (const [key, zh, label] of FLAME_PHASES) {
    const raw = positiveSeconds(timings[key]);
    if (raw <= 0) continue;
    let value = raw;
    let title = `${zh}: ${raw.toFixed(2)}s`;
    if (key === "spawn_s") {
      value = spawnSeg;
      title = `进程启动: ${spawnSeg.toFixed(2)}s`;
    } else if (key === "ttft_s") {
      if (isBuffered) continue;
      value = ttftSeg;
      title =
        spawnSeg > 0
          ? `首字等待（启动后）: ${ttftSeg.toFixed(2)}s（首字总计 ${ttftTotal.toFixed(2)}s）`
          : `首字等待: ${ttftSeg.toFixed(2)}s`;
    } else if (key === "agent_exec_s") {
      value = execSeg;
      if (isBuffered) {
        title =
          spawnSeg > 0
            ? `模型执行（非流式输出缓冲，不含启动）: ${execSeg.toFixed(2)}s（总执行 ${raw.toFixed(2)}s）`
            : `模型执行（非流式输出缓冲）: ${raw.toFixed(2)}s`;
      } else {
        title =
          ttftSeg > 0
            ? `模型执行（首字后${spawnSeg > 0 ? "，不含启动" : ""}）: ${execSeg.toFixed(2)}s（总执行 ${raw.toFixed(2)}s）`
            : spawnSeg > 0
              ? `模型执行（不含启动）: ${execSeg.toFixed(2)}s（总执行 ${raw.toFixed(2)}s）`
              : `模型执行: ${raw.toFixed(2)}s`;
      }
    }
    if (value <= 0) continue;
    items.push({ key, zh, label, value, title });
  }
  return items;
}

function hasPhaseTimings(timings?: PhaseTimings | null): boolean {
  if (!timings || typeof timings !== "object") return false;
  return (
    phaseTimingEntries(timings).length > 0 ||
    Boolean(timings.process_warm_hit) ||
    Boolean(timings.session_resume_hit) ||
    Boolean(timings.output_buffered) ||
    Boolean(timings.agent_transport)
  );
}

function PhaseFlame({ timings }: { timings?: PhaseTimings | null }) {
  if (!timings || !hasPhaseTimings(timings)) return null;
  const entries = phaseTimingEntries(timings);
  const sum = entries.reduce((acc, item) => acc + item.value, 0);
  const buffered = isBufferedOutput(timings);
  return (
    <div className="flame" data-telemetry="phase_timings">
      {entries.length > 0 && (
        <span className="flame-bar" aria-label="阶段耗时分布">
          {entries.map((item) => {
            const weight = Math.max(1, Math.min(10, Math.round((item.value / (sum || 1)) * 10)));
            return <i key={String(item.key)} data-phase={item.label} data-weight={weight} title={item.title} />;
          })}
        </span>
      )}
      <div className="flame-legend">
        {entries.map((item) => (
          <span
            className="flame-legend-item"
            key={String(item.key)}
            data-phase-legend={item.label}
            title={item.title}
          >
            <i className="flame-swatch" data-phase={item.label} aria-hidden="true" />
            {item.zh} {item.value.toFixed(1)}s
          </span>
        ))}
        {timings.process_warm_hit && (
          <span className="pill pill-warm" data-hit="process_warm_hit">
            热进程复用
          </span>
        )}
        {timings.session_resume_hit && (
          <span className="pill pill-resume" data-hit="session_resume_hit">
            会话续跑
          </span>
        )}
        {buffered && (
          <span className="pill pill-buffered" data-hit="output_buffered">
            非流式缓冲
          </span>
        )}
        {timings.agent_transport && (
          <span
            className="pill pill-transport"
            data-transport={timings.agent_transport}
            title={
              timings.pool_miss_reason === "warm_hit"
                ? `传输: ${timings.agent_transport}（连接池已命中）`
                : timings.pool_miss_reason
                  ? `传输: ${timings.agent_transport}（连接池未命中: ${timings.pool_miss_reason}）`
                  : `传输: ${timings.agent_transport}`
            }
          >
            传输 {timings.agent_transport}
          </span>
        )}
      </div>
    </div>
  );
}

function workerBucket(worker: Worker): string {
  if (worker.worker_bucket) return worker.worker_bucket;
  if (worker.is_native) return worker.state === "running" ? "native_dispatched" : "prepared_pending";
  return "cli_running";
}

function livenessLabel(lv: LivenessSnapshot): string {
  let primary: string;
  if (lv.state === "stalled" || lv.verdict) primary = lv.verdict ? `停滞 · ${lv.verdict}` : "停滞";
  else if (lv.state === "suspect") primary = "疑似卡死";
  else if (lv.phase === "tool_wait") primary = lv.cpu_active ? "本地工具活跃 (CPU/IO)" : "等待工具执行";
  else if (lv.phase === "model_wait") {
    if (lv.tcp_established === true) primary = "远端推理等待 (TCP)";
    else if (lv.tcp_established === false) primary = "远端连接断开 (无 TCP)";
    else primary = "模型推理等待";
  } else primary = lv.state || lv.phase || "活跃";
  const parts = [primary];
  if (typeof lv.silent_s === "number" && lv.silent_s >= 1) parts.push(`静默 ${Math.round(lv.silent_s)}s`);
  if (lv.auto_resumed) parts.push("已自动恢复");
  return parts.join(" · ");
}

function taskStateSeverity(state: string): string {
  if (state === "accepted" || state === "succeeded") return "ok";
  if (state === "failed" || state === "interrupted") return "error";
  if (state === "needs_decision" || state === "queued" || state === "prepared") return "warning";
  if (state === "running") return "info";
  return "muted";
}

function attentionPriority(state: string): number {
  if (state === "needs_decision") return 0;
  if (state === "failed" || state === "interrupted") return 1;
  if (state === "queued") return 2;
  return 3;
}

export function Monitor({
  onDelivery,
  onDecided,
}: DeliveryNotice & { onDecided: (receipt: DecisionReceipt) => void }) {
  const { snapshot, jump } = useConsole();
  const selected = snapshot.selected_run;
  const [target, inspect] = useState<Target>();
  const [filter, setFilter] = useState("全部");
  const [query, search] = useState("");
  const [action, confirm] = useState("");

  const agentNameMap = new Map((snapshot.agents ?? []).map((a) => [a.agent_id, a.display_name || a.agent_id]));
  const displayAgent = (id?: string | null) => (id ? agentNameMap.get(id) || id : "待分配");

  const selectedRunId = selected?.run.run_id ?? "";
  const selectedTasks = selected?.tasks ?? [];
  const taskById = new Map(selectedTasks.map((t) => [t.task_id, t]));

  // Strictly separate actively executing workers (`state === "running"`) from queued/prepared items,
  // reconciling against newer selected-run task rows so state transitions never duplicate cards.
  const runningWorkers = (snapshot.active_workers ?? []).filter((w) => {
    if (w.state !== "running") return false;
    if (w.run_id !== selectedRunId) return true;
    const matched = taskById.get(w.task_id);
    if (!matched || matched.state === "running") return true;
    if (typeof w.revision === "number" && typeof matched.revision === "number") {
      return w.revision > matched.revision;
    }
    return !["needs_decision", "failed", "interrupted", "cancelled"].includes(matched.state);
  });

  // Build deduplicated on-demand attention list: needs_decision > failed/interrupted > queued > prepared
  const attentionMap = new Map<string, AttentionItem>();
  for (const task of selectedTasks) {
    if (["needs_decision", "failed", "interrupted", "queued", "prepared"].includes(task.state)) {
      attentionMap.set(`${selectedRunId}:${task.task_id}`, {
        run_id: selectedRunId,
        task_id: task.task_id,
        state: task.state,
        revision: task.revision,
        summary: displayTaskSummary(task),
        role: task.role,
        agent_id: task.agent_id,
        model: task.model,
        priority: attentionPriority(task.state),
      });
    }
  }
  for (const worker of snapshot.active_workers ?? []) {
    if (worker.state === "queued" || worker.state === "prepared") {
      const key = `${worker.run_id}:${worker.task_id}`;
      const existing = attentionMap.get(key);
      const workerPriority = attentionPriority(worker.state);
      const workerIsStrictlyNewer =
        typeof worker.revision === "number" &&
        typeof existing?.revision === "number" &&
        worker.revision > existing.revision;
      if (existing && !workerIsStrictlyNewer && existing.priority <= workerPriority) {
        // Preserve authoritative higher-priority state (e.g., needs_decision/failed); only enrich missing metadata
        attentionMap.set(key, {
          ...existing,
          queue_position: existing.queue_position ?? (existing.state === "queued" ? worker.queue_position ?? null : null),
          agent_id: existing.agent_id || worker.agent_id,
          model: existing.model ?? worker.model,
        });
        continue;
      }
      attentionMap.set(key, {
        run_id: worker.run_id,
        task_id: worker.task_id,
        state: worker.state,
        revision: worker.revision ?? existing?.revision,
        summary: existing?.summary || displayTaskSummary(worker),
        role: worker.role ?? existing?.role,
        agent_id: worker.agent_id || existing?.agent_id,
        model: worker.model ?? existing?.model,
        queue_position: worker.queue_position ?? null,
        cross_run_objective:
          selectedRunId && worker.run_id !== selectedRunId
            ? worker.run_objective || worker.run_id
            : null,
        priority: workerPriority,
      });
    }
  }
  const attentionItems = Array.from(attentionMap.values()).sort((a, b) => a.priority - b.priority);

  const taskCounts = selected?.run.task_counts;
  const countsTotal = taskCounts
    ? typeof taskCounts.total === "number"
      ? taskCounts.total
      : Object.entries(taskCounts).reduce(
          (sum, [k, n]) => (k !== "total" && typeof n === "number" ? sum + n : sum),
          0,
        )
    : 0;
  const totalTasksCount = countsTotal > 0 ? Math.max(countsTotal, selectedTasks.length) : selectedTasks.length;
  const doneCount =
    countsTotal > 0 && taskCounts
      ? (taskCounts.accepted ?? 0) + (taskCounts.succeeded ?? 0)
      : selectedTasks.filter((t) => t.state === "succeeded" || t.state === "accepted").length;
  const pendingAcceptCount = selectedTasks.filter(
    (t) => t.state === "succeeded" && (t.allowed_actions ?? []).includes("accept"),
  ).length;
  const truncatedTaskCount = Math.max(0, totalTasksCount - selectedTasks.length);
  const stateOptions = ["全部", ...new Set(selectedTasks.map((task) => task.state))];
  const stateLabels: Record<string, string> = { 全部: "全部状态" };
  for (const st of stateOptions) {
    if (st !== "全部") stateLabels[st] = taskStateLabel(st);
  }

  const filteredTasks = selectedTasks.filter((task) => {
    if (filter !== "全部" && task.state !== filter) return false;
    if (!query.trim()) return true;
    const haystack = [
      task.task_id,
      task.summary,
      task.goal,
      task.role,
      roleLabel(task.role),
      task.agent_id,
      displayAgent(task.agent_id),
      task.model,
      task.lane,
      task.risk_effective,
      ...(task.depends_on ?? []),
    ]
      .filter(Boolean)
      .join(" ")
      .toLowerCase();
    return haystack.includes(query.trim().toLowerCase());
  });

  const gate = selected?.release_gate ?? null;

  return (
    <>
      <header>
        <h2>
          正在执行的智能体 <small>{runningWorkers.length}</small>
        </h2>
      </header>

      {runningWorkers.length > 0 ? (
        <div className="worker-list">
          {runningWorkers.map((worker) => {
            const live = worker.live_state;
            const phase = live?.phase || (worker.is_native ? "native" : worker.state);
            const bucket = workerBucket(worker);
            const lv = live?.liveness && typeof live.liveness === "object" ? live.liveness : null;
            const matchedTask = worker.run_id === selectedRunId ? taskById.get(worker.task_id) : undefined;
            const summaryText = displayTaskSummary({
              summary: worker.summary || matchedTask?.summary,
              goal: worker.goal || matchedTask?.goal,
              role: worker.role || matchedTask?.role,
            });
            const isOtherRun = Boolean(selectedRunId && worker.run_id !== selectedRunId);
            const dotSeverity =
              lv?.state === "stalled" ? "error" : lv?.state === "suspect" ? "warning" : "ok";

            return (
              <article
                className="worker-card"
                key={worker.run_id + ":" + worker.task_id}
                data-liveness-card={lv?.state || "active"}
              >
                <div className="worker-head">
                  <div className="worker-identity">
                    <span className="dot" data-severity={dotSeverity} aria-hidden="true" />
                    <h3>{displayAgent(worker.agent_id)}</h3>
                    {worker.model && <span className="badge model-pill-primary">{worker.model}</span>}
                    {(worker.role || matchedTask?.role) && (
                      <span className="badge" data-severity="muted">
                        {roleLabel(worker.role || matchedTask?.role)}
                      </span>
                    )}
                    <span className="bucket" data-bucket={bucket}>
                      {BUCKET_LABELS[bucket] ?? bucket}
                    </span>
                  </div>
                  {isOtherRun && (
                    <button
                      type="button"
                      className="link-btn"
                      title={`该任务属于另一运行：${worker.run_objective || worker.run_id}`}
                      onClick={() => jump(worker.run_id)}
                    >
                      其他运行：{worker.run_objective ? worker.run_objective.slice(0, 18) : worker.run_id} ↗
                    </button>
                  )}
                </div>

                <p className="worker-summary">{summaryText}</p>

                <div className="worker-stage">
                  <small>当前阶段：{phaseLabel(phase)}</small>
                  {lv && (
                    <span className="liveness" data-liveness-state={lv.state || "active"}>
                      {livenessLabel(lv)}
                    </span>
                  )}
                </div>

                <p className="worker-activity">{live?.activity || "等待活动更新…"}</p>

                <div className="worker-foot">
                  <small>
                    已运行 {formatDuration(live?.elapsed_s ?? 0) || "0s"} · 已调用 {live?.tool_use_count ?? 0} 次工具
                  </small>
                  <div className="row-actions">
                    <button
                      className="primary"
                      onClick={() => inspect({ run_id: worker.run_id, task_id: worker.task_id })}
                    >
                      查看详情
                    </button>
                    <button
                      onClick={() => {
                        inspect({
                          run_id: worker.run_id,
                          task_id: worker.task_id,
                          revision: worker.revision ?? matchedTask?.revision,
                        });
                        confirm("cancel");
                      }}
                    >
                      取消任务
                    </button>
                  </div>
                </div>
              </article>
            );
          })}
        </div>
      ) : (
        <div className="empty">
          <span>
            当前没有正在执行的智能体
            {attentionItems.length > 0 ? ` · 下方有 ${attentionItems.length} 项待处理或排队任务` : ""}
          </span>
        </div>
      )}

      {attentionItems.length > 0 && (
        <section className="attention-section" aria-label="待处理与排期任务">
          <header>
            <h2>
              需要关注与排队中 <small>{attentionItems.length}</small>
            </h2>
          </header>
          <div className="attention-list">
            {attentionItems.map((item) => {
              const needsAction = item.state === "needs_decision" || item.state === "failed" || item.state === "interrupted";
              return (
                <div className="attention-entry" key={`${item.run_id}:${item.task_id}`}>
                  <button
                    type="button"
                    className="attention-row"
                    data-state={item.state}
                    onClick={() => inspect({ run_id: item.run_id, task_id: item.task_id })}
                  >
                    <div className="attention-main">
                      <div className="meta-inline">
                        <span className="badge" data-severity={taskStateSeverity(item.state)}>
                          {taskStateLabel(item.state)}
                          {item.state === "queued" && item.queue_position ? ` #${item.queue_position}` : ""}
                        </span>
                        {item.role && (
                          <span className="badge" data-severity="muted">
                            {roleLabel(item.role)}
                          </span>
                        )}
                        {item.cross_run_objective && (
                          <span className="badge" data-severity="info">
                            其他运行：{item.cross_run_objective.slice(0, 16)}
                          </span>
                        )}
                      </div>
                      <span className="attention-title">{item.summary}</span>
                      <small>
                        {displayAgent(item.agent_id)}
                        {item.model ? ` · ${item.model}` : ""}
                      </small>
                    </div>
                    <span className="badge" data-severity={needsAction ? "warning" : "muted"}>
                      {needsAction ? "立即处理 ›" : "查看详情 ›"}
                    </span>
                  </button>
                  {item.cross_run_objective && (
                    <button
                      type="button"
                      className="link-btn attention-jump"
                      title={`切换到运行：${item.cross_run_objective}`}
                      onClick={() => jump(item.run_id)}
                    >
                      切换运行 ↗
                    </button>
                  )}
                </div>
              );
            })}
          </div>
        </section>
      )}

      {selected && (
        <>
          <details className="history">
            <summary>
              <span>
                全部任务记录（已完成 {doneCount} / 共 {totalTasksCount} 项
                {pendingAcceptCount > 0 ? ` · ${pendingAcceptCount} 项待验收` : ""}
                {truncatedTaskCount > 0 ? ` · 仅展示最近 ${selectedTasks.length} 条` : ""}）
              </span>
              <small>点击展开查看</small>
            </summary>

            <div className="history-controls">
              <input
                aria-label="搜索任务"
                placeholder="搜索任务简介、角色、智能体或模型"
                value={query}
                onChange={(e) => search(e.target.value)}
              />
              <Select
                label="状态筛选"
                value={filter}
                options={stateOptions}
                labels={stateLabels}
                change={setFilter}
              />
            </div>

            {filteredTasks.length === 0 ? (
              <small>没有符合条件的任务记录</small>
            ) : (
              filteredTasks.map((task) => (
                <button
                  type="button"
                  className="task"
                  key={task.task_id}
                  onClick={() => inspect({ run_id: selected.run.run_id, task_id: task.task_id })}
                >
                  <span className="task-main">
                    <span className="task-summary">{displayTaskSummary(task)}</span>
                    <span className="task-meta">
                      <span>{roleLabel(task.role)}</span>
                      <span>· {displayAgent(task.agent_id)}</span>
                      {task.model && <span className="badge model-pill-primary">{task.model}</span>}
                      {task.duration_s != null && <span>· {formatDuration(task.duration_s)}</span>}
                    </span>
                  </span>
                  <span className="task-end">
                    <span className="badge" data-severity={taskStateSeverity(task.state)}>
                      {taskStateLabel(task.state)}
                    </span>
                    <span aria-hidden="true">›</span>
                  </span>
                </button>
              ))
            )}
          </details>

          <section className="delivery-section" aria-label="集成与交付">
            <div className="delivery-bar">
              <div className="delivery-info">
                <div className="meta-inline">
                  <strong>集成与交付</strong>
                  {gate && (
                    <span
                      className="badge"
                      data-severity={
                        gate.modes.apply.allowed
                          ? "ok"
                          : gate.modes.apply.needs_override
                            ? "warning"
                            : "error"
                      }
                    >
                      {gate.modes.apply.allowed
                        ? "门禁已通过"
                        : gate.modes.apply.needs_override
                          ? "需复核说明"
                          : "门禁已阻断"}
                    </span>
                  )}
                </div>
                <small>
                  {selected.run.integration_branch
                    ? `工作分支：${selected.run.integration_branch}`
                    : "尚未生成集成分支"}
                </small>
              </div>
              <div className="row-actions">
                <button
                  className={selected.can_apply ? "primary" : ""}
                  disabled={!selected.can_apply}
                  onClick={() => confirm("apply")}
                >
                  预览应用
                </button>
                <button disabled={!selected.can_rollback} onClick={() => confirm("rollback")}>
                  回滚
                </button>
              </div>
            </div>

            {selected.integrations.length > 0 && (
              <details className="delivery-details">
                <summary>查看集成提交记录（{selected.integrations.length} 条）</summary>
                <Grid
                  rows={selected.integrations}
                  columns={[
                    { key: "seq", label: "序号" },
                    { key: "task_id", label: "任务 ID" },
                    { key: "status", label: "状态" },
                    { key: "commit_sha", label: "提交 SHA" },
                    { key: "detail", label: "说明" },
                  ]}
                />
              </details>
            )}
          </section>
        </>
      )}

      {target && (
        <Inspector
          key={JSON.stringify([target.run_id, target.task_id])}
          target={target}
          cancel={action === "cancel"}
          onDecided={onDecided}
          close={() => {
            inspect(undefined);
            confirm("");
          }}
        />
      )}

      {selected && ["apply", "rollback"].includes(action) && (
        <RunModal
          key={selected.run.run_id + ":" + action}
          run={selected.run.run_id}
          action={action}
          close={() => confirm("")}
          onDelivery={onDelivery}
        />
      )}
    </>
  );
}

function RunModal({
  run,
  action,
  close,
  onDelivery,
}: { run: string; action: string; close: () => void } & DeliveryNotice) {
  const { snapshot, transport, perform, busy } = useConsole();
  const [mode, setMode] = useState<RunActionMode>("apply");
  const [overrideReason, setOverrideReason] = useState("");
  const [binding, setBinding] = useState<PreviewBinding | null>(null);
  const [previewEpoch, setPreviewEpoch] = useState(0);
  const [staleNotice, setStaleNotice] = useState("");
  const previewKey = run + ":" + action + ":" + previewEpoch;
  const preview = useRead(
    () => (action === "apply" ? transport.call("run_action", { action: "apply_preview", run_id: run }) : Promise.resolve<Data>({})),
    previewKey,
  );
  useEffect(() => {
    setBinding(null);
  }, [run, previewKey]);
  useEffect(() => {
    if (action !== "apply") {
      setBinding(null);
      return;
    }
    if (preview.error || !preview.value) {
      setBinding(null);
      return;
    }
    const next = bindPreview(preview.value, run, mode);
    setBinding(next);
    if (next) setStaleNotice("");
  }, [action, mode, preview.error, preview.value, run]);
  const gate = (preview.value?.release_gate ?? snapshot.selected_run?.release_gate ?? null) as ReleaseGateView | null;
  const applyBlocked =
    action === "apply" &&
    mode === "apply" &&
    gate !== null &&
    !gate.modes.apply.allowed &&
    (gate.overridable === false || !gate.modes.apply.needs_override);
  const needsOverride = Boolean(action === "apply" && mode === "apply" && gate?.overridable !== false && gate?.modes.apply.needs_override);
  const applyReady = binding !== null && binding.run_id === run && preview.value?.ok !== false && !applyBlocked;
  const changeMode = (next: string) => {
    const modeNext = next as RunActionMode;
    setMode(modeNext);
    setBinding((prev) => (prev ? { ...prev, mode: modeNext } : prev));
  };
  const recoverPreview = (code: string) => {
    setBinding(null);
    setStaleNotice(
      code === "preview_binding_required"
        ? "确认缺少预览绑定，已丢弃旧密钥。请等待重新预览后再确认，不会自动重试应用。"
        : "预览已过期（工作树或规格已变化），已丢弃旧绑定。请等待重新预览后再确认，不会自动重试应用。",
    );
    setPreviewEpoch((value) => value + 1);
  };
  const deliver = () =>
    perform(async () => {
      const trimmed = overrideReason.trim();
      if (needsOverride && !trimmed) {
        throw Error("当前门禁要求填写覆盖原因（override_reason）后才可直接应用。");
      }
      let args: Data;
      if (action === "apply") {
        if (!binding || binding.run_id !== run) {
          throw Error("预览绑定缺失，请重新预览后再确认。");
        }
        args = {
          action: "apply",
          run_id: binding.run_id,
          mode: binding.mode,
          confirm: true,
          expected_state_id: binding.state_id,
          expected_spec_digest: binding.spec_digest,
          ...(binding.mode === "apply" && trimmed ? { override_reason: trimmed } : {}),
        };
      } else {
        args = { action: "rollback", run_id: run, confirm: true };
      }
      try {
        const result = await transport.call("run_action", args);
        const stale = previewStaleCode(undefined, result);
        if (stale) {
          recoverPreview(stale);
          return;
        }
        const fields = [
          "branch",
          "patch",
          "manifest",
          "snapshot",
          "applied_branch",
          "rollback_ref",
          "restored_commit",
          "restored_files",
        ];
        const lines = fields.filter((key) => result[key] != null).map((key) => key + " · " + result[key]);
        onDelivery([run + " · " + (action === "apply" ? (args.mode as string) : action) + " 已完成", ...lines].join("\n"));
        close();
      } catch (error) {
        const stale = previewStaleCode(error);
        if (stale) {
          recoverPreview(stale);
          return;
        }
        throw error;
      }
    });

  return (
    <Dialog title={action === "apply" ? "应用预览" : "确认回滚"} close={close}>
      <p>{run}</p>
      {action === "apply" && (
        <>
          <Select
            label="交付模式"
            value={mode}
            change={changeMode}
            options={["apply", "branch", "patch"]}
            labels={{ apply: "apply（直接应用到工作区）", branch: "branch（导出为新分支）", patch: "patch（导出补丁文件）" }}
          />
          {staleNotice && <p role="status">{staleNotice}</p>}
          {gate && (
            <section className="gate">
              <h3>
                发布门禁 ·{" "}
                {gate.modes.apply.allowed
                  ? "通过"
                  : gate.modes.apply.needs_override
                    ? "需要覆盖原因"
                    : "已阻断（不可覆盖）"}
              </h3>
              <Tags
                items={[
                  `严格模式=${gate.strict ? "开启" : "关闭"}`,
                  `集成校验=${gate.proof_ok ? "通过" : "缺失"}`,
                  `独立评审=${gate.review_ok ? "通过" : "缺失"}`,
                ]}
              />
              {gate.blocking_reasons.length > 0 && (
                <ul>
                  {gate.blocking_reasons.map((item, index) => (
                    <li key={index}>{item}</li>
                  ))}
                </ul>
              )}
              {gate.apply_override_reason && <small>历史覆盖原因 · {gate.apply_override_reason}</small>}
            </section>
          )}
          {mode === "apply" && gate?.overridable !== false && (
            <label>
              覆盖原因 override_reason{needsOverride ? "（必填）" : ""}
              <input
                type="text"
                value={overrideReason}
                onChange={(e) => setOverrideReason(e.target.value)}
                placeholder={needsOverride ? "必填：请填写人工复核豁免原因" : "可选：人工复核豁免原因"}
              />
            </label>
          )}
          <pre>{preview.error || preview.value?.diff_stat || "等待读取差异…"}</pre>
          {preview.value && (
            <dl>
              {[
                ["project_root", "项目路径"],
                ["integration_branch", "集成分支"],
                ["base_commit", "基线提交"],
                ["workspace_clean", "工作区干净"],
                ["apply_lock_holder", "应用锁持有者"],
              ].map(([key, label]) => (
                <div key={key}>
                  <dt>{label}</dt>
                  <dd>{format(preview.value![key])}</dd>
                </div>
              ))}
            </dl>
          )}
          {preview.value?.changed_files?.map((file: Data) => (
            <FileButton key={file.path} uri={file.file_uri} disabled={!file.file_uri}>
              {file.status} {file.path}
            </FileButton>
          ))}
        </>
      )}
      {action === "rollback" && <p>将撤销此运行已应用的变更。</p>}
      <footer>
        <button onClick={close}>返回</button>
        <button
          className="primary"
          disabled={busy || !preview.value || applyBlocked || (action === "apply" && !applyReady)}
          onClick={deliver}
        >
          确认{action === "apply" ? "应用" : "回滚"}
        </button>
      </footer>
    </Dialog>
  );
}

function Inspector({
  target,
  cancel,
  onDecided,
  close,
}: {
  target: Target;
  cancel: boolean;
  onDecided: (receipt: DecisionReceipt) => void;
  close: () => void;
}) {
  const { transport, interval, perform, busy } = useConsole();
  const [panel, setPanel] = useState<PanelKey>("timeline");
  const [refresh, reload] = useState(0);
  const [filter, setFilter] = useState("");
  const [diffOffsets, setDiffOffsets] = useState([0]);
  const offset = diffOffsets[diffOffsets.length - 1];
  const [decision, choose] = useState(cancel ? "cancel" : "");
  const [revision, pin] = useState<number | undefined>(cancel ? target.revision : undefined);
  const [feedback, setFeedback] = useState("");
  const [agent, setAgent] = useState("");
  const timeline = useRef({ attempt: 0, seq: 0, events: [] as Rows });
  const [detail, setDetail] = useState<TaskDetail>();
  const [error, setError] = useState("");

  useEffect(() => {
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const previous = timeline.current;
        const read = (since_seq: number) =>
          transport.call("task_detail", {
            run_id: target.run_id,
            task_id: target.task_id,
            since_seq,
            include_diff: panel === "diff",
            include_report: panel === "report",
            diff_offset: offset,
            diff_limit: 8192,
          });
        let data = await read(previous.seq);
        const attempt = data.task.attempt ?? 0;
        if (active && previous.seq > 0 && previous.attempt !== attempt && data.last_seq >= previous.seq) {
          data = await read(0);
        }
        if (active) {
          const finalAttempt = data.task.attempt ?? 0;
          if (cancel) pin((pinned) => pinned ?? data.task.revision);
          const reset = previous.attempt !== finalAttempt || data.last_seq < previous.seq;
          timeline.current = {
            attempt: finalAttempt,
            seq: data.last_seq,
            events: reset
              ? data.events
              : [...previous.events, ...data.events.filter((event: Data) => event.seq > previous.seq)],
          };
          setDetail(data);
          setError("");
        }
      } catch (reason) {
        if (active) setError(String(reason));
      }
      if (active && interval) timer = setTimeout(load, interval);
    }
    void load();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [transport, target, panel, offset, interval, cancel, refresh]);

  const task = detail?.task;
  const diff = detail?.diff;
  const budgetViolations: string[] = Array.isArray(detail?.budget_violations) ? detail.budget_violations : [];
  const livenessItems: [string, string][] = [];
  if (detail?.liveness_diagnostics && typeof detail.liveness_diagnostics === "object") {
    const ld = detail.liveness_diagnostics;
    if (ld.verdict) livenessItems.push(["活性判定", String(ld.verdict)]);
    if (ld.attribution) livenessItems.push(["异常归因", String(ld.attribution)]);
    if (ld.phase) livenessItems.push(["停顿阶段", String(ld.phase)]);
    if (ld.silent_s != null) livenessItems.push(["静默时长", `${String(ld.silent_s)}s`]);
    if (ld.tcp_established != null) livenessItems.push(["TCP 连接", String(ld.tcp_established)]);
    if (ld.auto_resumed) livenessItems.push(["自动恢复", "true"]);
    if (ld.stop_reason) livenessItems.push(["停止原因", String(ld.stop_reason)]);
    if (ld.context_used != null) livenessItems.push(["已用上下文", String(ld.context_used)]);
    if (ld.context_size != null) livenessItems.push(["上下文上限", String(ld.context_size)]);
    if (ld.acp_fallback_to_cli) livenessItems.push(["ACP 回退 CLI", String(ld.acp_fallback_to_cli)]);
  }
  const taskRatchets = Array.isArray(task?.ratchet_events) ? task.ratchet_events : [];
  const taskDeps = Array.isArray(task?.depends_on) ? task.depends_on : [];
  const taskHasTimings = hasPhaseTimings(task?.phase_timings);
  const hasTaskTelemetry = Boolean(
    task && (task.lane || task.risk_effective || taskRatchets.length > 0 || taskDeps.length > 0 || taskHasTimings),
  );
  const hasGovernance = Boolean(
    hasTaskTelemetry ||
      (detail &&
        (detail.review_verdict ||
          detail.review_target ||
          detail.review_independence ||
          budgetViolations.length ||
          detail.diff_sha256 ||
          detail.inner_heal_rounds != null ||
          detail.input_tokens != null ||
          detail.output_tokens != null ||
          detail.cost_usd != null ||
          livenessItems.length > 0)),
  );

  const drawerTitle = task ? `${displayTaskSummary(task)} · ${target.task_id}` : target.task_id;

  return (
    <Dialog drawer title={drawerTitle} close={close}>
      <header>
        <div className="meta-inline">
          {task && (
            <>
              <span className="badge" data-severity={taskStateSeverity(task.state)}>
                {taskStateLabel(task.state)}
              </span>
              <span className="badge" data-severity="muted">
                {roleLabel(task.role)}
              </span>
              {task.agent_id && <span className="badge">{task.agent_id}</span>}
              {task.model && <span className="badge model-pill-primary">{task.model}</span>}
            </>
          )}
        </div>
        <button onClick={() => reload((value) => value + 1)}>刷新详情</button>
      </header>

      <nav aria-label="详情页签">
        {INSPECTOR_PANELS.map((item) => (
          <button
            key={item.key}
            aria-current={panel === item.key ? "page" : undefined}
            onClick={() => setPanel(item.key)}
          >
            {item.label}
          </button>
        ))}
      </nav>

      {error && <p role="alert">{error}</p>}

      {panel === "timeline" && (
        <>
          <input
            aria-label="过滤事件"
            placeholder="过滤执行事件…"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
          <Grid
            rows={timeline.current.events.filter((event) =>
              JSON.stringify(event).toLowerCase().includes(filter.toLowerCase()),
            )}
            columns={[
              { key: "seq", label: "序号" },
              { key: "ts", label: "时间" },
              { key: "kind", label: "类型" },
              { key: "tool", label: "工具" },
              { key: "summary", label: "摘要" },
              { key: "detail", label: "详情" },
            ]}
          />
        </>
      )}

      {panel === "diff" && (
        <>
          {(detail?.diff_sha256 || detail?.added_lines != null || detail?.removed_lines != null) && (
            <dl className="meta">
              {detail?.diff_sha256 && (
                <div>
                  <dt>差异校验 (SHA-256)</dt>
                  <dd>{detail.diff_sha256}</dd>
                </div>
              )}
              {(detail?.added_lines != null || detail?.removed_lines != null) && (
                <div>
                  <dt>变更行数</dt>
                  <dd>
                    +{detail?.added_lines ?? 0} / -{detail?.removed_lines ?? 0}
                  </dd>
                </div>
              )}
            </dl>
          )}
          <div className="row-actions">
            {(detail?.files ?? []).map((file: Data) => (
              <FileButton key={file.path} uri={file.file_uri} disabled={!file.exists || !file.file_uri}>
                {file.path}
              </FileButton>
            ))}
          </div>
          {diff?.error ? (
            <p role="alert">{diff.error}</p>
          ) : (
            <pre>
              {diff?.text.split("\n").map((line: string, index: number) => (
                <div key={index} className={line.startsWith("+") ? "added" : line.startsWith("-") ? "removed" : ""}>
                  {line || " "}
                </div>
              ))}
            </pre>
          )}
          <footer>
            <button disabled={diffOffsets.length === 1} onClick={() => setDiffOffsets(diffOffsets.slice(0, -1))}>
              上一页
            </button>
            <small>
              {offset} / {diff?.total_bytes ?? 0} B
            </small>
            <button
              disabled={!diff?.has_more || diff.offset !== offset}
              onClick={() => setDiffOffsets([...diffOffsets, diff?.next_offset ?? offset + 8192])}
            >
              下一页
            </button>
          </footer>
        </>
      )}

      {panel === "report" && (
        <>
          {hasGovernance && (
            <dl className="meta">
              {task?.lane && (
                <div>
                  <dt>流程通道</dt>
                  <dd data-lane={task.lane}>{LANE_ZH[task.lane] ?? task.lane}</dd>
                </div>
              )}
              {task?.risk_effective && (
                <div>
                  <dt>生效风险</dt>
                  <dd data-risk-effective={task.risk_effective}>
                    {RISK_ZH[task.risk_effective] ?? task.risk_effective}
                  </dd>
                </div>
              )}
              {taskRatchets.length > 0 && (
                <div>
                  <dt>风险升级记录</dt>
                  <dd>{taskRatchets.map((item) => item.trigger_id).join(", ")}</dd>
                </div>
              )}
              {taskDeps.length > 0 && (
                <div>
                  <dt>前置依赖</dt>
                  <dd data-depends-on={taskDeps.join(",")}>{taskDeps.join(", ")}</dd>
                </div>
              )}
              {taskHasTimings && (
                <div className="meta-wide">
                  <dt>阶段耗时分布</dt>
                  <dd>
                    <PhaseFlame timings={task?.phase_timings} />
                  </dd>
                </div>
              )}
              {detail?.review_verdict && (
                <div>
                  <dt>评审结论</dt>
                  <dd>{detail.review_verdict}</dd>
                </div>
              )}
              {detail?.review_target && (
                <div>
                  <dt>评审目标</dt>
                  <dd>{detail.review_target}</dd>
                </div>
              )}
              {detail?.review_independence && (
                <div>
                  <dt>评审独立性</dt>
                  <dd>{detail.review_independence}</dd>
                </div>
              )}
              {budgetViolations.length > 0 && (
                <div>
                  <dt>预算超限</dt>
                  <dd>{budgetViolations.join(", ")}</dd>
                </div>
              )}
              {detail?.diff_sha256 && (
                <div>
                  <dt>差异校验</dt>
                  <dd>{detail.diff_sha256}</dd>
                </div>
              )}
              {detail?.inner_heal_rounds != null && (
                <div>
                  <dt>内部自愈轮次</dt>
                  <dd>{detail.inner_heal_rounds}</dd>
                </div>
              )}
              {(detail?.input_tokens != null || detail?.output_tokens != null) && (
                <div>
                  <dt>Token 用量</dt>
                  <dd>
                    输入 {detail?.input_tokens ?? 0} / 输出 {detail?.output_tokens ?? 0}
                  </dd>
                </div>
              )}
              {detail?.cost_usd != null && (
                <div>
                  <dt>估算费用</dt>
                  <dd>${detail.cost_usd}</dd>
                </div>
              )}
              {livenessItems.map(([key, value]) => (
                <div key={key}>
                  <dt>{key}</dt>
                  <dd>{value}</dd>
                </div>
              ))}
            </dl>
          )}
          {detail?.report?.error ? <p role="alert">{detail.report.error}</p> : <pre>{detail?.report?.text || "暂无执行报告"}</pre>}
          <h3>审查发现</h3>
          <Grid
            rows={detail?.findings || []}
            columns={[
              { key: "severity", label: "级别" },
              { key: "location", label: "位置" },
              { key: "message", label: "说明" },
            ]}
          />
          <h3>待确认事项</h3>
          <pre>{(detail?.open_questions ?? []).join("\n") || "无"}</pre>
          <h3>自动校验结果</h3>
          <Grid
            rows={detail?.checks || []}
            columns={[
              { key: "command", label: "校验命令" },
              { key: "mode", label: "模式" },
              { key: "baseline_exit_code", label: "基线退出码" },
              { key: "passed", label: "通过" },
              { key: "excerpt", label: "输出摘录" },
            ]}
          />
        </>
      )}

      {panel === "brief" && (
        <>
          <h3>任务目标</h3>
          <pre>{detail?.brief?.goal || task?.goal || "暂无任务目标"}</pre>
          {(detail?.task_profile || detail?.competing_group) && (
            <Tags
              items={[
                detail?.task_profile ? `画像=${detail.task_profile}` : null,
                detail?.competing_group ? `竞争组=${detail.competing_group}` : null,
              ]}
            />
          )}
          {taskDeps.length > 0 && (
            <>
              <h3>前置依赖 (DAG)</h3>
              <Tags items={taskDeps} />
            </>
          )}
          {taskRatchets.length > 0 && (
            <>
              <h3>风险升级事件</h3>
              <Grid
                rows={taskRatchets}
                columns={[
                  { key: "trigger_id", label: "触发规则" },
                  { key: "old_risk", label: "原风险" },
                  { key: "new_risk", label: "新风险" },
                  { key: "detail", label: "说明" },
                ]}
              />
            </>
          )}
          <h3>允许写入范围与租约</h3>
          <Tags items={[...(task?.write_scope || []), ...(task?.scope_leases || [])]} />
          <details>
            <summary>查看完整原始任务指令 (JSON)</summary>
            <pre>{format(detail?.brief)}</pre>
          </details>
        </>
      )}

      {task && (
        <footer className="decisions">
          <small>版本 Revision {task.revision}</small>
          {task.allowed_actions.map((name: string) => (
            <button
              key={name}
              className={name === "accept" ? "primary" : name === "cancel" ? "btn-danger" : ""}
              onClick={() => {
                pin(task.revision);
                choose(name);
              }}
            >
              {DECISION_ZH[name] ?? name}
            </button>
          ))}
        </footer>
      )}

      {decision && task && (
        <Dialog title={`确认${DECISION_ZH[decision] ?? decision}`} close={() => choose("")}>
          <p>
            {target.task_id} · Revision {revision ?? task.revision}
          </p>
          <form
            key={decision}
            onSubmit={(event) => {
              event.preventDefault();
              if (busy || !task.allowed_actions.includes(decision)) return;
              const fields = new FormData(event.currentTarget);
              const rev = revision ?? task.revision;
              const fb = fields.get("feedback");
              const args: Data = {
                run_id: target.run_id,
                task_id: target.task_id,
                revision: rev,
                decision,
                feedback: fb,
              };
              for (const key of ["override_reason", "reroute_agent", "rework_reason"]) {
                const value = fields.get(key)?.toString().trim();
                if (value) args[key] = value;
              }
              if (fields.has("escalate_tier")) args.escalate_tier = true;
              perform(async () => {
                await transport.call("task_decide", args);
                const summary = `[Oh-Bros HITL] Task ${target.task_id} (run ${target.run_id}, rev ${rev}): decision=${decision} recorded.${typeof fb === "string" && fb.trim() ? ` Feedback: ${fb.trim()}` : ""}`;
                onDecided({ run_id: target.run_id, task_id: target.task_id, decision, revision: rev, message: summary });
                close();
              });
            }}
          >
            <label>
              补充反馈
              <textarea name="feedback" value={feedback} onChange={(e) => setFeedback(e.target.value)} />
            </label>
            {["accept", "continue", "reroute"].includes(decision) && (
              <label>
                审计覆盖原因 override_reason
                <input name="override_reason" placeholder="越过门禁或连续失败限制时必填" />
              </label>
            )}
            {decision === "reroute" && (
              <>
                <label>
                  目标智能体
                  <input name="reroute_agent" value={agent} onChange={(e) => setAgent(e.target.value)} />
                </label>
                <label>
                  返工原因 rework_reason
                  <input name="rework_reason" />
                </label>
                <label>
                  <input type="checkbox" name="escalate_tier" /> 升档重试 escalate_tier
                </label>
              </>
            )}
            <footer>
              <button type="button" onClick={() => choose("")}>
                取消
              </button>
              <button className="primary" disabled={busy || !task.allowed_actions.includes(decision)}>
                提交决定
              </button>
            </footer>
          </form>
        </Dialog>
      )}
    </Dialog>
  );
}
