import { useCallback, useEffect, useRef, useState } from "react";
import {
  Console,
  deriveOverview,
  detectPresetMatch,
  presetShortLabel,
} from "./shared";
import type { OhBrosTransport } from "./transport";
import type { DecisionReceipt, LoginJobState, Snapshot, Tab } from "./types";
import { Monitor } from "./Monitor";
import { Queue } from "./Queue";
import { Agents, Ops } from "./Operations";
import { Config } from "./Config";

const tabs: Record<Tab, string> = {
  monitor: "实时监控",
  queue: "任务队列",
  agents: "智能体",
  config: "策略配置",
  ops: "运维",
};

export function Dashboard({ transport }: { transport: OhBrosTransport }) {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [ready, setReady] = useState(false);
  const [run, selectRun] = useState("");
  const [tab, setTab] = useState<Tab>("monitor");
  const [paused, pause] = useState(false);
  const [refresh, requestRefresh] = useState(0);
  const [message, error] = useState("");
  const [busy, setBusy] = useState(false);
  const [receipt, setReceipt] = useState("");
  const [dismissedIssues, setDismissedIssues] = useState("");
  const [loginJobs, setLoginJobs] = useState<Record<string, LoginJobState>>({});
  const [decisionReceipt, setDecisionReceipt] = useState<DecisionReceipt | null>(null);
  const [notifyState, setNotifyState] = useState<"idle" | "sending" | "sent" | "failed">("idle");
  const [notifyNotice, setNotifyNotice] = useState("");

  const lastSnapshotRequest = useRef("");
  const sequence = useRef(0);
  const locked = useRef(false);
  const choice = useRef<string | undefined>(undefined);
  const receiptSeq = useRef(0);
  const sendingReceipt = useRef(0);
  const pollingLoginAgents = useRef<Set<string>>(new Set());
  const mounted = useRef(true);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);

  const select = (id: string) => {
    sequence.current++;
    choice.current = id;
    selectRun(id);
  };

  const refreshNow = useCallback(() => {
    requestRefresh((value) => value + 1);
  }, []);

  const recordDecision = useCallback((next: DecisionReceipt) => {
    receiptSeq.current++;
    sendingReceipt.current = 0;
    setDecisionReceipt(next);
    setNotifyState("idle");
    setNotifyNotice("");
  }, []);

  const dismissDecision = useCallback(() => {
    receiptSeq.current++;
    sendingReceipt.current = 0;
    setDecisionReceipt(null);
    setNotifyState("idle");
    setNotifyNotice("");
  }, []);

  async function notifyOrchestrator() {
    const token = receiptSeq.current;
    if (!decisionReceipt || notifyState === "sending" || notifyState === "sent" || sendingReceipt.current === token) return;
    sendingReceipt.current = token;
    setNotifyState("sending");
    try {
      const ok = await transport.sendMessage(decisionReceipt.message);
      if (receiptSeq.current !== token) return;
      if (ok) {
        setNotifyState("sent");
        setNotifyNotice("已通知编排器继续推进任务。");
      } else {
        setNotifyState("failed");
        setNotifyNotice("宿主当前不支持直接消息通知；决定已保存，可手动通知编排器或点击重试。");
      }
    } catch (reason) {
      if (receiptSeq.current !== token) return;
      setNotifyState("failed");
      setNotifyNotice(`通知编排器失败（${String(reason)}）；决定已保存，可仅重试通知。`);
    } finally {
      if (sendingReceipt.current === token) sendingReceipt.current = 0;
    }
  }

  useEffect(() => {
    let active = true;
    transport
      .connect({
        input: (args) => {
          if (active) {
            if (args.run_id) select(args.run_id);
            if (Object.hasOwn(tabs, args.tab)) setTab(args.tab);
          }
        },
        snapshot: (value) => {
          if (active && (!choice.current || value.selected_run?.run.run_id === choice.current)) {
            sequence.current++;
            setSnapshot(value);
            if (value.initial_tab && Object.hasOwn(tabs, value.initial_tab)) setTab(value.initial_tab);
          }
        },
        error: (text) => {
          if (active) error(text);
        },
      })
      .then(() => {
        if (active) setReady(true);
      })
      .catch((reason) => {
        if (active) error(String(reason));
      });
    return () => {
      active = false;
      receiptSeq.current++;
      sendingReceipt.current = 0;
      transport.close();
    };
  }, [transport]);

  const interval = paused
    ? 0
    : snapshot?.active_workers.length || snapshot?.concurrency?.queued_count
      ? 1500
      : 8000;

  useEffect(() => {
    if (!ready) return;
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      const current = ++sequence.current;
      try {
        const value = await transport.call("snapshot", run ? { run_id: run } : {});
        if (active && current === sequence.current) setSnapshot(value);
      } catch (reason) {
        if (active && current === sequence.current) error(String(reason));
      }
      if (active && interval) timer = setTimeout(poll, interval);
    }
    const key = JSON.stringify([run, refresh]);
    if (interval || key !== lastSnapshotRequest.current) {
      lastSnapshotRequest.current = key;
      void poll();
    }
    return () => {
      active = false;
      clearTimeout(timer);
    };
  }, [transport, run, ready, interval, refresh]);

  const perform = useCallback(async (work: () => Promise<void>) => {
    if (locked.current) return;
    locked.current = true;
    setBusy(true);
    error("");
    try {
      await work();
      requestRefresh((value) => value + 1);
    } catch (reason) {
      error(String(reason));
    } finally {
      locked.current = false;
      setBusy(false);
    }
  }, []);

  const jump = useCallback((id: string) => {
    select(id);
    setTab("monitor");
  }, []);

  const goTab = useCallback((next: Tab) => {
    setTab(next);
  }, []);

  const overview = snapshot ? deriveOverview(snapshot) : null;
  const counts = snapshot?.queue_counts;
  const issueAgents = overview?.issue_agents ?? [];
  const issueSignature = [...issueAgents]
    .map((item) => `${item.agent_id}:${item.status}`)
    .sort()
    .join(",");

  useEffect(() => {
    if (!issueSignature && dismissedIssues) setDismissedIssues("");
  }, [issueSignature, dismissedIssues]);

  // Hydrate any server-reported running login_job from snapshots (e.g. after remount/reload)
  useEffect(() => {
    const agents = snapshot?.agents;
    if (!agents?.length) return;
    setLoginJobs((prev) => {
      let changed = false;
      const next = { ...prev };
      for (const agent of agents) {
        const snapJob = agent.login_job;
        if (snapJob && typeof snapJob === "object" && snapJob.status === "running" && snapJob.job_id) {
          const existing = next[agent.agent_id];
          if (!existing || (existing.job_id !== snapJob.job_id && existing.status !== "launching")) {
            next[agent.agent_id] = {
              status: "running",
              job_id: String(snapJob.job_id),
              command_display: snapJob.command_display ?? null,
              message_zh: snapJob.message_zh || "已在新窗口打开登录命令，等待完成认证…",
            };
            changed = true;
          }
        }
      }
      return changed ? next : prev;
    });
  }, [snapshot?.agents]);

  // Persistent per-agent background polling for running login windows (survives tab switches)
  const activeLoginKey = Object.entries(loginJobs)
    .filter(([, job]) => job.status === "running" && job.job_id)
    .map(([id, job]) => `${id}:${job.job_id}`)
    .sort()
    .join("|");

  useEffect(() => {
    if (!activeLoginKey) return;
    const pairs = activeLoginKey.split("|").map((pair) => {
      const idx = pair.indexOf(":");
      return [pair.slice(0, idx), pair.slice(idx + 1)] as const;
    });

    const timer = setInterval(() => {
      for (const [agentId, jobId] of pairs) {
        if (pollingLoginAgents.current.has(agentId)) continue;
        pollingLoginAgents.current.add(agentId);
        void transport
          .call("agent_action", { action: "check_login", agent_id: agentId, job_id: jobId })
          .then((res) => {
            if (!mounted.current) return;
            const st = String(res.status || "");
            if (st === "unchanged" || st === "running") {
              setLoginJobs((prev) => {
                const cur = prev[agentId];
                if (!cur || cur.job_id !== jobId || (!cur.poll_failures && !cur.poll_error_zh)) return prev;
                return { ...prev, [agentId]: { ...cur, poll_failures: 0, poll_error_zh: undefined } };
              });
              return;
            }
            if (st === "verified") {
              setLoginJobs((prev) => {
                const cur = prev[agentId];
                if (!cur || cur.job_id !== jobId) return prev;
                return {
                  ...prev,
                  [agentId]: {
                    ...cur,
                    status: "verified",
                    verifying: false,
                    verify_note_zh: undefined,
                    poll_failures: 0,
                    poll_error_zh: undefined,
                    message_zh: res.message_zh || "登录验证通过，已自动恢复可用。",
                  },
                };
              });
              refreshNow();
            } else if (st === "exited_unchanged" || st === "expired" || st === "still_blocked") {
              setLoginJobs((prev) => {
                const cur = prev[agentId];
                if (!cur || cur.job_id !== jobId) return prev;
                return {
                  ...prev,
                  [agentId]: {
                    ...cur,
                    status: st,
                    verifying: false,
                    poll_failures: 0,
                    poll_error_zh: undefined,
                    message_zh: res.reason_zh || res.message_zh || "登录未生效，请检查后重试。",
                  },
                };
              });
            }
          })
          .catch((reason) => {
            if (!mounted.current) return;
            setLoginJobs((prev) => {
              const cur = prev[agentId];
              if (!cur || cur.job_id !== jobId || cur.status !== "running") return prev;
              const failures = (cur.poll_failures ?? 0) + 1;
              if (failures >= 5) {
                return {
                  ...prev,
                  [agentId]: {
                    ...cur,
                    status: "error",
                    poll_failures: failures,
                    poll_error_zh: undefined,
                    message_zh: `连续检测登录状态失败：${String(reason)}`,
                  },
                };
              }
              return {
                ...prev,
                [agentId]: {
                  ...cur,
                  poll_failures: failures,
                  poll_error_zh: `暂时无法检测登录状态（第 ${failures} 次，将自动重试）：${String(reason)}`,
                },
              };
            });
          })
          .finally(() => {
            pollingLoginAgents.current.delete(agentId);
          });
      }
    }, 2000);

    return () => {
      clearInterval(timer);
    };
  }, [activeLoginKey, transport, refreshNow]);

  const showIssueBanner = Boolean(issueAgents.length > 0 && dismissedIssues !== issueSignature);
  const waitingTotal = (overview?.queued_count ?? 0) + (overview?.selected_attention_count ?? 0);

  const policyLabel = (() => {
    if (!snapshot?.policy) return "策略配置";
    if (snapshot.policy.error) return "配置错误";
    if (snapshot.policy.full) {
      const match = detectPresetMatch(snapshot.policy.full, undefined);
      if (match.matchedPreset) return presetShortLabel(match.matchedPreset);
      return "自定义策略";
    }
    return presetShortLabel(snapshot.policy.full?.preset);
  })();

  const hasErrorIssue = issueAgents.some((a) =>
    ["needs_login", "quota_exhausted", "breaker_open"].includes(a.status),
  );

  return (
    <>
      <header className="mast">
        <div className="brand">
          <b>OB</b>
          <h1>
            Oh-Bros <small>调度台</small>
          </h1>
        </div>
        {snapshot && (
          <button
            className={snapshot.policy?.error ? "danger" : "policy"}
            title={snapshot.policy?.error || "点击切换模型档位或调整策略"}
            onClick={() => setTab("config")}
          >
            {policyLabel} ↗
          </button>
        )}
      </header>

      {message && (
        <aside role="alert">
          {message}
          <button onClick={() => error("")} aria-label="关闭提示">
            ×
          </button>
        </aside>
      )}

      {receipt && (
        <section role="status">
          <header>
            <h2>交付回执</h2>
            <button aria-label="关闭回执" onClick={() => setReceipt("")}>
              ×
            </button>
          </header>
          <pre>{receipt}</pre>
        </section>
      )}

      {decisionReceipt && (
        <section className="hitl" aria-live="polite">
          <header>
            <h3>
              决定已保存 · {decisionReceipt.run_id} / {decisionReceipt.task_id} ({decisionReceipt.decision})
            </h3>
            <button aria-label="关闭决策提示" onClick={dismissDecision}>
              ×
            </button>
          </header>
          {notifyNotice && <p className={notifyState === "failed" ? "warn" : ""}>{notifyNotice}</p>}
          <footer>
            <button
              disabled={notifyState === "sending" || notifyState === "sent"}
              onClick={() => void notifyOrchestrator()}
            >
              {notifyState === "sent"
                ? "已通知编排器"
                : notifyState === "failed"
                  ? "重试通知编排器"
                  : "通知编排器"}
            </button>
          </footer>
        </section>
      )}

      {!snapshot || !overview ? (
        <p role="status">{ready ? "正在读取运行状态…" : "正在连接宿主…"}</p>
      ) : (
        <Console.Provider
          value={{
            transport,
            snapshot,
            busy,
            interval,
            jump,
            goTab,
            refreshNow,
            perform,
            error,
            message,
            loginJobs,
            setLoginJobs,
          }}
        >
          {showIssueBanner && (
            <div
              className="alert-banner"
              role="status"
              data-severity={hasErrorIssue ? "error" : "warning"}
            >
              <div className="alert-banner-text">
                <b>{issueAgents.length} 个智能体当前需要处理：</b>
                <span>
                  {issueAgents
                    .slice(0, 4)
                    .map((item) => `${item.display_name || item.agent_id}（${item.label_zh}）`)
                    .join("、")}
                  {issueAgents.length > 4 ? ` 等 ${issueAgents.length} 个` : ""}
                </span>
              </div>
              <div className="alert-banner-actions">
                <button className="primary" onClick={() => setTab("agents")}>
                  前往处理 →
                </button>
                <button aria-label="暂时收起异常提示" onClick={() => setDismissedIssues(issueSignature)}>
                  ×
                </button>
              </div>
            </div>
          )}

          <section className="overview" aria-label="当前运行概览">
            <div>
              <small>正在执行</small>
              <strong>{overview.running_count}</strong>
              <span className="metric-sub" data-severity={overview.running_count > 0 ? "ok" : "muted"}>
                {overview.running_count > 0 ? "个任务工作中" : "当前空闲"}
              </span>
            </div>
            <div>
              <small>等待处理</small>
              <strong>{waitingTotal}</strong>
              <span
                className="metric-sub"
                data-severity={
                  overview.selected_attention_count > 0
                    ? "warning"
                    : overview.queued_count > 0
                      ? "ok"
                      : "muted"
                }
              >
                {waitingTotal === 0
                  ? "无待办任务"
                  : [
                      overview.selected_attention_count > 0 ? `待确认 ${overview.selected_attention_count}` : "",
                      overview.queued_count > 0 ? `排队 ${overview.queued_count}` : "",
                    ]
                      .filter(Boolean)
                      .join(" · ")}
              </span>
            </div>
            <button type="button" onClick={() => setTab("agents")} aria-label="查看智能体状态">
              <small>智能体可用</small>
              <strong>
                {overview.agents_total > 0 ? `${overview.agents_ready} / ${overview.agents_total}` : "—"}
              </strong>
              <span
                className="metric-sub"
                data-severity={
                  overview.agents_issue_count > 0
                    ? hasErrorIssue
                      ? "error"
                      : "warning"
                    : overview.agents_total > 0
                      ? "ok"
                      : "muted"
                }
              >
                {overview.agents_issue_count > 0
                  ? `${overview.agents_issue_count} 个异常 · 点击处理`
                  : overview.agents_total > 0
                    ? "全部正常"
                    : "暂无外部智能体"}
              </span>
            </button>
          </section>

          <div className="toolbar">
            <select
              aria-label="选择运行"
              value={run || snapshot.selected_run?.run.run_id || ""}
              onChange={(event) => select(event.target.value)}
            >
              <option value="">最近运行</option>
              {snapshot.runs.map((item) => (
                <option key={item.run_id} value={item.run_id}>
                  {item.objective || item.run_id}
                </option>
              ))}
            </select>
            <button onClick={() => pause(!paused)}>
              {paused ? "恢复自动刷新" : `暂停 · ${interval / 1000}s`}
            </button>
            <button onClick={refreshNow}>刷新</button>
          </div>

          <nav aria-label="主导航">
            {(Object.entries(tabs) as [Tab, string][]).map(([key, label]) => (
              <button
                aria-current={key === tab ? "page" : undefined}
                key={key}
                onClick={() => setTab(key)}
              >
                {label}
                {key === "queue" && counts && (
                  <span className="badge queue-counts" title="运行中 / 排队 / 缓发 / 已移交">
                    运行中 {counts.running} · 排队 {counts.queued} · 缓发 {counts.deferred} · 已移交 {counts.handed_off}
                  </span>
                )}
                {key === "agents" && overview.agents_issue_count > 0 && (
                  <span className="nav-badge" aria-label={`${overview.agents_issue_count} 个智能体异常`}>
                    {overview.agents_issue_count}
                  </span>
                )}
              </button>
            ))}
          </nav>

          {tab === "monitor" ? (
            run && snapshot.selected_run?.run.run_id !== run ? (
              <p role="status">正在切换运行…</p>
            ) : (
              <Monitor
                key={run || snapshot.selected_run?.run.run_id}
                onDelivery={setReceipt}
                onDecided={recordDecision}
              />
            )
          ) : tab === "queue" ? (
            <Queue refresh={refresh} />
          ) : tab === "agents" ? (
            <Agents />
          ) : tab === "config" ? (
            <Config />
          ) : (
            <Ops />
          )}
        </Console.Provider>
      )}
    </>
  );
}
