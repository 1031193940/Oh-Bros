import { useEffect, useState } from "react";
import {
  Dialog,
  FileButton,
  Grid,
  deriveAgentStatus,
  entries,
  formatCooldown,
  isNativeAgent,
  tierLabel,
  useConsole,
} from "./shared";
import type { Agent, Data } from "./types";

const STATUS_PRIORITY: Record<string, number> = {
  needs_login: 0,
  quota_exhausted: 1,
  breaker_open: 2,
  rate_limited: 3,
  degraded: 4,
  ready: 5,
  disabled: 6,
  absent: 7,
};

const MAX_VISIBLE_MODELS = 8;

function missionUri(path: string): string {
  const trimmed = path.trim();
  if (!trimmed) return "";
  if (/^file:\/\//i.test(trimmed)) {
    // Strictly allow local file:/// or file://localhost/ URIs; block SMB/UNC extra-slash or backslash bypasses.
    if (trimmed.includes("\\") || /^file:\/\/\/\//i.test(trimmed)) return "";
    try {
      const parsed = new URL(trimmed);
      if (parsed.protocol !== "file:") return "";
      if (parsed.hostname && parsed.hostname.toLowerCase() !== "localhost") return "";
      if (!parsed.pathname || parsed.pathname.startsWith("//") || /%5c/i.test(parsed.pathname)) return "";
      return trimmed;
    } catch {
      return "";
    }
  }
  if (trimmed.startsWith("\\\\") || trimmed.startsWith("//")) return "";
  const normalized = trimmed.replaceAll("\\", "/");
  if (normalized.startsWith("//")) return "";
  const encoded = normalized
    .split("/")
    .map((part) => (/^[a-z]:$/i.test(part) ? part : encodeURIComponent(part)))
    .join("/");
  return "file://" + (normalized.startsWith("/") ? "" : "/") + encoded;
}

export function Agents() {
  const { snapshot, transport, perform, refreshNow, busy, error, loginJobs, setLoginJobs } = useConsole();
  const [probeJob, setProbeJob] = useState("");
  const [probeFinished, finishProbe] = useState("");
  const [probeStatus, reportProbe] = useState<Data>({});
  const [expandedModels, setExpandedModels] = useState<Record<string, boolean>>({});
  const [openGuides, setOpenGuides] = useState<Record<string, boolean>>({});

  useEffect(() => {
    if (!probeJob) return;
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    reportProbe({ status: "running" });
    async function poll() {
      try {
        const next = await transport.call("agent_action", { action: "poll_job", job_id: probeJob });
        if (!active) return;
        reportProbe(next);
        if (next.status === "running") timer = setTimeout(poll, 1000);
        else {
          finishProbe(probeJob);
          refreshNow();
        }
      } catch (reason) {
        if (active) {
          reportProbe({ error: String(reason) });
          finishProbe(probeJob);
        }
      }
    }
    void poll();
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [transport, probeJob, refreshNow]);

  const runAction = (name: string, agent_id?: string) =>
    perform(async () => {
      const result = await transport.call("agent_action", {
        action: name,
        ...(agent_id ? { agent_id } : {}),
      });
      if (name === "start_probe" && result.job_id) setProbeJob(result.job_id);
    });

  async function triggerLogin(agentId: string) {
    error("");
    setLoginJobs((prev) => ({
      ...prev,
      [agentId]: { status: "launching", message_zh: "正在打开独立登录窗口…" },
    }));
    try {
      const res = await transport.call("agent_action", { action: "launch_login", agent_id: agentId });
      if (res.mode === "manual_guide") {
        setLoginJobs((prev) => ({
          ...prev,
          [agentId]: {
            status: "manual_guide",
            guide_zh: res.guide_zh || "请按提示配置凭证后点击重新检测。",
            command_display: res.command_display ?? null,
            config_paths: Array.isArray(res.config_paths) ? res.config_paths : [],
            env_keys: Array.isArray(res.env_keys) ? res.env_keys : [],
          },
        }));
      } else {
        setLoginJobs((prev) => ({
          ...prev,
          [agentId]: {
            status: "running",
            job_id: res.job_id,
            command_display: res.command_display ?? null,
            message_zh: res.message_zh || "已在新窗口打开登录命令，等待完成认证…",
          },
        }));
      }
    } catch (reason) {
      setLoginJobs((prev) => ({
        ...prev,
        [agentId]: { status: "error", message_zh: String(reason) },
      }));
    }
  }

  async function verifyLoginNow(agentId: string) {
    error("");
    const prevJob = loginJobs[agentId];
    const wasRunning = prevJob?.status === "running";
    setLoginJobs((prev) => ({
      ...prev,
      [agentId]: wasRunning
        ? { ...prev[agentId], verifying: true, verify_note_zh: "正在验证最新登录凭据…" }
        : {
            ...prev[agentId],
            status: "verifying",
            verifying: true,
            verify_note_zh: undefined,
            message_zh: "正在验证最新登录凭据…",
          },
    }));
    try {
      // Omit job_id on manual verification so live backend login-window tracking is never prematurely closed.
      const res = await transport.call("agent_action", {
        action: "verify_login",
        agent_id: agentId,
      });
      if (res.status === "verified") {
        setLoginJobs((prev) => ({
          ...prev,
          [agentId]: {
            ...prev[agentId],
            status: "verified",
            verifying: false,
            verify_note_zh: undefined,
            poll_error_zh: undefined,
            poll_failures: 0,
            message_zh: res.message_zh || "登录验证通过，已恢复可用。",
          },
        }));
        refreshNow();
      } else {
        const note = res.reason_zh || res.message_zh || "尚未检测到有效登录，请完成授权后再试。";
        setLoginJobs((prev) => {
          const cur = prev[agentId];
          if (cur?.status === "running") {
            return {
              ...prev,
              [agentId]: {
                ...cur,
                verifying: false,
                verify_note_zh: `${note}（登录窗口仍在自动监听中）`,
              },
            };
          }
          return {
            ...prev,
            [agentId]: {
              ...cur,
              status: res.status === "expired" ? "expired" : "still_blocked",
              verifying: false,
              verify_note_zh: undefined,
              message_zh: note,
            },
          };
        });
      }
    } catch (reason) {
      setLoginJobs((prev) => {
        const cur = prev[agentId];
        if (cur?.status === "running") {
          return {
            ...prev,
            [agentId]: {
              ...cur,
              verifying: false,
              verify_note_zh: `手动检测请求异常：${String(reason)}（后台仍继续监听登录窗口）`,
            },
          };
        }
        return {
          ...prev,
          [agentId]: {
            ...cur,
            status: "error",
            verifying: false,
            verify_note_zh: undefined,
            message_zh: String(reason),
          },
        };
      });
    }
  }

  const allAgents = snapshot.agents ?? [];
  const externalAgents = allAgents
    .filter((a) => !isNativeAgent(a))
    .slice()
    .sort((a, b) => {
      const sa = STATUS_PRIORITY[deriveAgentStatus(a).status] ?? 99;
      const sb = STATUS_PRIORITY[deriveAgentStatus(b).status] ?? 99;
      return sa !== sb ? sa - sb : a.agent_id.localeCompare(b.agent_id);
    });
  const nativeAgents = allAgents.filter((a) => isNativeAgent(a));

  const renderAgentRow = (agent: Agent) => {
    const ss = deriveAgentStatus(agent);
    const loginJob = loginJobs[agent.agent_id];
    const isBusyLogin =
      loginJob?.status === "launching" || loginJob?.status === "verifying" || Boolean(loginJob?.verifying);
    const guideOpen = Boolean(openGuides[agent.agent_id]);
    const guideId = `guide-${agent.agent_id}`;

    // Flatten available models into crisp single-row pills while preserving channel/family/tier_src metadata
    const flatModels: {
      slug: string;
      tier: string;
      blocked: boolean;
      denied: boolean;
      credential?: string;
      channel?: string;
      family?: string;
      tier_src?: string;
    }[] = [];
    for (const tierGroup of agent.tiers ?? []) {
      const tierName = String(tierGroup.tier || "");
      const tierBlocked = Boolean(tierGroup.blocked);
      for (const m of tierGroup.models ?? []) {
        flatModels.push({
          slug: String(m.slug || ""),
          tier: tierName,
          blocked: tierBlocked,
          denied: Boolean(m.denied),
          credential: m.credential ? String(m.credential) : undefined,
          channel: m.channel ? String(m.channel) : undefined,
          family: m.family ? String(m.family) : undefined,
          tier_src: m.tier_src ? String(m.tier_src) : undefined,
        });
      }
    }
    const slugCounts = new Map<string, number>();
    for (const m of flatModels) {
      const k = `${m.tier}:${m.slug}`;
      slugCounts.set(k, (slugCounts.get(k) ?? 0) + 1);
    }
    const showAllModels = Boolean(expandedModels[agent.agent_id]);
    const visibleModels = showAllModels ? flatModels : flatModels.slice(0, MAX_VISIBLE_MODELS);
    const hiddenModelCount = Math.max(0, flatModels.length - visibleModels.length);

    const cooldownText = formatCooldown(ss.cooldown_until);
    const showReasonBanner =
      ss.status !== "ready" || ss.secondary_reasons_zh.length > 0 || ss.auth_unverified;

    return (
      <article className="agent-row" key={agent.agent_id} data-severity={ss.severity} data-status={ss.status}>
        <div className="agent-row-top">
          <div className="agent-id-block">
            <span className="dot" data-severity={ss.severity} aria-hidden="true" />
            <h3>{agent.display_name || agent.agent_id}</h3>
            <small>{agent.agent_id}</small>
            <span className="badge" data-severity={ss.severity}>
              {ss.label_zh}
            </span>
            {agent.version && <small>v{agent.version}</small>}
          </div>

          <div className="row-actions">
            {!ss.is_native && ss.action_kind === "login" && (
              <button
                className="primary"
                disabled={isBusyLogin || loginJob?.status === "running"}
                onClick={() => void triggerLogin(agent.agent_id)}
              >
                {loginJob?.status === "running"
                  ? "登录窗口已打开…"
                  : loginJob?.status === "launching"
                    ? "正在启动…"
                    : "去登录"}
              </button>
            )}

            {!ss.is_native && ss.action_kind === "configure_auth" && (
              <button
                className="primary"
                aria-expanded={guideOpen}
                aria-controls={guideId}
                onClick={() =>
                  setOpenGuides((prev) => ({ ...prev, [agent.agent_id]: !prev[agent.agent_id] }))
                }
              >
                {guideOpen ? "收起配置指引" : "查看配置指引"}
              </button>
            )}

            {!ss.is_native && (ss.action_kind === "reset_breaker" || (agent.breakers?.length ?? 0) > 0) && (
              <button
                className={ss.action_kind === "reset_breaker" ? "btn-warn" : ""}
                disabled={busy}
                onClick={() => runAction("reset_breaker", agent.agent_id)}
              >
                重置熔断
              </button>
            )}

            {!ss.is_native && ss.status === "absent" && (
              <button disabled={busy} onClick={() => runAction("refresh")}>
                重新扫描
              </button>
            )}

            <button
              className={agent.disabled ? "primary" : ""}
              disabled={busy}
              onClick={() => runAction("toggle_disabled", agent.agent_id)}
            >
              {agent.disabled ? "启用" : "停用"}
            </button>
          </div>
        </div>

        {showReasonBanner && (
          <div className="agent-reason" data-severity={ss.severity === "ok" ? "warning" : ss.severity}>
            <p>
              <b>{ss.status === "ready" ? "提示：" : "状态说明："}</b>
              {ss.status === "ready" && ss.secondary_reasons_zh.length > 0
                ? ss.secondary_reasons_zh[0]
                : ss.reason_zh}
              {cooldownText ? `（${cooldownText}）` : ""}
            </p>
            {ss.secondary_reasons_zh
              .filter((_, i) => !(ss.status === "ready" && i === 0))
              .map((note, idx) => (
                <p key={idx}>
                  <small>附加说明：{note}</small>
                </p>
              ))}
          </div>
        )}

        {loginJob && (
          <div className="agent-login-box" role="status" data-login-state={loginJob.status}>
            <p>
              <b>
                {loginJob.status === "verified"
                  ? "登录已恢复："
                  : loginJob.status === "manual_guide"
                    ? "手动配置指引："
                    : "登录进度："}
              </b>
              {loginJob.message_zh || loginJob.guide_zh}
            </p>
            {loginJob.command_display && (
              <p>
                <small>
                  登录命令：<code>{loginJob.command_display}</code>
                </small>
              </p>
            )}
            {loginJob.env_keys && loginJob.env_keys.length > 0 && (
              <p>
                <small>相关环境变量：{loginJob.env_keys.join("、")}</small>
              </p>
            )}
            {loginJob.config_paths && loginJob.config_paths.length > 0 && (
              <p>
                <small>凭据文件位置：{loginJob.config_paths.join("、")}</small>
              </p>
            )}
            {loginJob.verify_note_zh && (
              <p>
                <small>{loginJob.verify_note_zh}</small>
              </p>
            )}
            {loginJob.poll_error_zh && (
              <p>
                <small className="warn">{loginJob.poll_error_zh}</small>
              </p>
            )}
            <div className="row-actions">
              {(loginJob.status === "running" ||
                loginJob.status === "verifying" ||
                loginJob.status === "exited_unchanged" ||
                loginJob.status === "still_blocked" ||
                loginJob.status === "manual_guide" ||
                loginJob.status === "expired" ||
                loginJob.status === "error") && (
                <button
                  className="primary"
                  disabled={isBusyLogin}
                  onClick={() => void verifyLoginNow(agent.agent_id)}
                >
                  {isBusyLogin ? "正在检测…" : "我已登录，立即检测"}
                </button>
              )}
              {(loginJob.status === "exited_unchanged" ||
                loginJob.status === "still_blocked" ||
                loginJob.status === "expired" ||
                loginJob.status === "error") &&
                ss.login_supported && (
                  <button disabled={isBusyLogin} onClick={() => void triggerLogin(agent.agent_id)}>
                    重新打开登录
                  </button>
                )}
            </div>
          </div>
        )}

        {guideOpen && (
          <div id={guideId} className="agent-login-box" data-login-state="manual_guide">
            <p>
              <b>配置步骤：</b>
              {ss.config_guide_zh || "请先配置对应工具的登录凭据或环境变量，然后点击立即检测。"}
            </p>
            {ss.env_keys.length > 0 && (
              <p>
                <small>环境变量名：{ss.env_keys.join("、")}</small>
              </p>
            )}
            {ss.config_paths.length > 0 && (
              <p>
                <small>配置文件路径：{ss.config_paths.join("、")}</small>
              </p>
            )}
            <div className="row-actions">
              <button className="primary" disabled={isBusyLogin} onClick={() => void verifyLoginNow(agent.agent_id)}>
                {isBusyLogin ? "正在检测…" : "配置完成后立即检测"}
              </button>
            </div>
          </div>
        )}

        <div className="agent-models" aria-label="可用模型">
          <small>可用模型：</small>
          {flatModels.length === 0 ? (
            <small>{ss.status === "needs_login" ? "登录后自动识别" : "暂无可用模型"}</small>
          ) : (
            <>
              {visibleModels.map((model, idx) => {
                const dup = (slugCounts.get(`${model.tier}:${model.slug}`) ?? 0) > 1;
                return (
                  <span
                    className="model-chip"
                    key={`${model.tier}:${model.channel || ""}:${model.slug}:${idx}`}
                    data-blocked={model.blocked}
                    data-denied={model.denied}
                    title={[
                      `档位：${tierLabel(model.tier)}`,
                      model.channel ? `渠道：${model.channel}` : "",
                      model.family ? `家族：${model.family}` : "",
                      model.tier_src ? `档位来源：${model.tier_src}` : "",
                      model.credential ? `凭据：${model.credential}` : "",
                      model.blocked ? "低于当前策略档位下限" : "",
                      model.denied ? "已被策略禁用" : "",
                    ]
                      .filter(Boolean)
                      .join(" · ")}
                  >
                    <span className="model-tier-tag">{tierLabel(model.tier)}</span>
                    <span>{model.slug}</span>
                    {dup && model.channel && <small>@{model.channel}</small>}
                    {model.blocked && <small>（策略过滤）</small>}
                    {model.denied && <small>（已禁用）</small>}
                  </span>
                );
              })}
              {hiddenModelCount > 0 && (
                <button
                  type="button"
                  className="link-btn"
                  onClick={() => setExpandedModels((prev) => ({ ...prev, [agent.agent_id]: true }))}
                >
                  +{hiddenModelCount} 个模型
                </button>
              )}
              {showAllModels && flatModels.length > MAX_VISIBLE_MODELS && (
                <button
                  type="button"
                  className="link-btn"
                  onClick={() => setExpandedModels((prev) => ({ ...prev, [agent.agent_id]: false }))}
                >
                  收起
                </button>
              )}
            </>
          )}
        </div>

        <details className="agent-details">
          <summary>查看探测详情与运行统计</summary>
          <dl className="meta">
            <div>
              <dt>模型家族</dt>
              <dd>{agent.family}</dd>
            </div>
            <div>
              <dt>健康等级</dt>
              <dd>{agent.health}</dd>
            </div>
            <div>
              <dt>认证状态</dt>
              <dd>{agent.auth_state}</dd>
            </div>
            <div>
              <dt>写入沙箱</dt>
              <dd>{agent.sandbox_mode === "worktree_unconfined" ? "工作树非受限" : "原生沙箱"}</dd>
            </div>
          </dl>
          <h4>模式探测</h4>
          <Grid
            rows={entries(agent.probes, "mode")}
            columns={[
              { key: "mode", label: "模式" },
              { key: "status", label: "状态" },
              { key: "sandbox_mode", label: "沙箱" },
              { key: "reason", label: "原因" },
              { key: "remediation", label: "修复建议" },
            ]}
          />
          <h4>历史战绩</h4>
          <Grid
            rows={entries(agent.scorecard, "role")}
            columns={[
              { key: "role", label: "职责" },
              { key: "passed", label: "通过" },
              { key: "total", label: "总计" },
              { key: "avg_duration_s", label: "平均耗时(s)" },
            ]}
          />
          <h4>熔断记录</h4>
          <Grid
            rows={agent.breakers}
            columns={[
              { key: "key", label: "熔断键" },
              { key: "state", label: "状态" },
              { key: "reason", label: "原因" },
              { key: "cooldown_until", label: "冷却至" },
              { key: "remediation", label: "修复建议" },
            ]}
          />
        </details>
      </article>
    );
  };

  return (
    <>
      <header>
        <h2>智能体管理</h2>
        <div className="toolbar">
          <button disabled={busy} onClick={() => runAction("refresh")}>
            刷新状态
          </button>
          <button disabled={busy || (Boolean(probeJob) && probeJob !== probeFinished)} onClick={() => runAction("start_probe")}>
            深度检测
          </button>
          <button disabled={busy} onClick={() => runAction("reset_breaker")}>
            重置全部熔断
          </button>
        </div>
      </header>

      {probeJob && (
        <div className="toast-ok" role="status">
          <span>
            深度检测 · {probeStatus.status === "running" ? "探测中…" : probeStatus.status === "done" ? "已完成" : probeStatus.error || probeStatus.status}
          </span>
          {probeStatus.result && (
            <details>
              <summary>查看探测明细</summary>
              <pre>{JSON.stringify(probeStatus.result, null, 2)}</pre>
            </details>
          )}
        </div>
      )}

      {allAgents.length === 0 ? (
        <div className="empty">当前尚未发现任何智能体，可点击“刷新状态”重新扫描。</div>
      ) : (
        <>
          {externalAgents.length > 0 && (
            <>
              <h3 className="agent-group-title">外部智能体（CLI）</h3>
              <div className="agent-list">{externalAgents.map(renderAgentRow)}</div>
            </>
          )}

          {nativeAgents.length > 0 && (
            <>
              <h3 className="agent-group-title">内置原生助手（宿主内置 · 无需登录）</h3>
              <div className="agent-list">{nativeAgents.map(renderAgentRow)}</div>
            </>
          )}
        </>
      )}
    </>
  );
}

export function Ops() {
  const { snapshot, transport, busy, perform, jump } = useConsole();
  const [clean, confirm] = useState<{ projectRoot?: string }>();
  const { telemetry, audit } = snapshot;
  const projectRoot = snapshot.selected_run?.run.project_root;

  return (
    <>
      <h2>跨项目运行</h2>
      {snapshot.runs.length === 0 ? (
        <div className="empty">暂无运行记录</div>
      ) : (
        <div className="agent-list">
          {snapshot.runs.map((run) => (
            <article className="agent-row" key={run.run_id}>
              <small>
                {run.project_root} · {run.updated_at}
              </small>
              <h3>{run.objective || run.run_id}</h3>
              <footer>
                <button className="primary" onClick={() => jump(run.run_id)}>
                  查看运行（{run.status}）
                </button>
                {run.mission_ref && missionUri(run.mission_ref) && (
                  <FileButton uri={missionUri(run.mission_ref)}>MISSION.md</FileButton>
                )}
              </footer>
            </article>
          ))}
        </div>
      )}

      <section>
        <h2>运行统计</h2>
        <Grid
          rows={telemetry?.totals ? [telemetry.totals] : []}
          columns={[
            { key: "count", label: "总任务数" },
            { key: "succeeded", label: "成功数" },
            { key: "avg_duration_s", label: "平均耗时(s)" },
          ]}
        />
        <h4>按智能体统计</h4>
        <Grid
          rows={telemetry?.by_agent ?? []}
          columns={[
            { key: "agent_id", label: "智能体" },
            { key: "family", label: "家族" },
            { key: "count", label: "执行数" },
            { key: "succeeded", label: "成功数" },
            { key: "avg_duration_s", label: "平均耗时(s)" },
          ]}
        />
      </section>

      <section>
        <h2>
          质量审计与晋升建议 <small>只读参考</small>
        </h2>
        {!audit ? (
          <small>审计数据暂不可用</small>
        ) : !audit.ok ? (
          <p role="alert">{audit.error || "审计读取失败"}</p>
        ) : (
          <>
            {audit.repo && <small>统计范围 · {audit.repo}</small>}
            <Grid
              rows={[audit.metrics]}
              columns={[
                { key: "total_runs", label: "总运行数" },
                { key: "total_executed_tasks", label: "总执行任务" },
                { key: "total_write_tasks", label: "写入任务" },
                { key: "total_review_tasks", label: "评审任务" },
                { key: "first_pass_yield", label: "首轮通过率" },
                { key: "retry_heal_rate", label: "自愈率" },
                { key: "review_rejection_rate", label: "评审打回率" },
                { key: "budget_exceeded_rate", label: "超预算率" },
                { key: "repeated_finding_count", label: "重复问题数" },
              ]}
            />
            <h4>规则晋升建议</h4>
            <Grid
              rows={audit.promotion_alerts}
              columns={[
                { key: "pattern_key", label: "模式键" },
                { key: "severity", label: "级别" },
                { key: "category", label: "分类" },
                { key: "occurrences", label: "出现次数" },
                { key: "summary", label: "问题摘要" },
                { key: "suggested_check", label: "建议校验" },
                { key: "source", label: "来源" },
                { key: "last_run_id", label: "最近运行" },
              ]}
            />
          </>
        )}
      </section>

      <section>
        <h2>工作树空间</h2>
        <Grid
          rows={telemetry?.worktrees ? [telemetry.worktrees] : []}
          columns={[
            { key: "root", label: "根目录" },
            { key: "count", label: "总数" },
            { key: "cleanable_count", label: "可清理数" },
            { key: "approx_mb", label: "估算占用(MB)" },
          ]}
        />
        <footer>
          <button
            disabled={!telemetry?.worktrees?.cleanable_count && !projectRoot}
            onClick={() => confirm({ projectRoot })}
          >
            清理工作树
          </button>
        </footer>
      </section>

      <section>
        <h2>环境路径</h2>
        <dl>
          {Object.entries(snapshot.paths ?? {}).map(([key, value]) => (
            <div key={key}>
              <dt>{key}</dt>
              <dd>{value}</dd>
            </div>
          ))}
        </dl>
      </section>

      {clean && (
        <Dialog title="确认清理工作树" close={() => confirm(undefined)}>
          {telemetry?.worktrees?.root ? (
            <p>
              默认工作树目录 {telemetry.worktrees.root} · {telemetry.worktrees.cleanable_count ?? 0} 个可清理工作树
            </p>
          ) : (
            <p>未读取到默认工作树目录统计，将仅清理受控工作树。</p>
          )}
          {clean.projectRoot && <p>同时清理项目 {clean.projectRoot} 对应的工作树目录。</p>}
          <footer>
            <button onClick={() => confirm(undefined)}>取消</button>
            <button
              className="primary"
              disabled={busy}
              onClick={() =>
                perform(async () => {
                  await transport.call("run_action", {
                    action: "clean_worktrees",
                    confirm: true,
                    project_root: clean.projectRoot,
                  });
                  confirm(undefined);
                })
              }
            >
              确认清理
            </button>
          </footer>
        </Dialog>
      )}
    </>
  );
}
