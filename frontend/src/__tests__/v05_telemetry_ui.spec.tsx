import { afterEach, beforeAll, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, Snapshot, Task, TaskDetail } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const run = {
  run_id: "r-v05",
  objective: "Phase 3 telemetry",
  status: "active",
  project_root: "/repo",
  mission_ref: "",
  updated_at: "now",
  integration_branch: "delivery",
};

const richTask: Task = {
  task_id: "t-v05",
  agent_id: "kimi-code",
  model: "kimi-for-coding",
  summary: "实现热 ACP 连接池",
  goal: "Ship warm ACP pool",
  role: "implement",
  state: "succeeded",
  revision: 2,
  attempt: 1,
  write_scope: ["src/oh_bros/execution/acp_bridge.py"],
  allowed_actions: ["accept"],
  scope_leases: [],
  lane: "deep",
  risk_effective: "high",
  ratchet_events: [{ trigger_id: "A3", old_risk: "low", new_risk: "high", detail: "process execution surface" }],
  depends_on: ["parent-1"],
  phase_timings: {
    worktree_s: 1,
    hydrate_s: 2,
    ttft_s: 3,
    agent_exec_s: 4,
    checks_s: 5,
    integration_s: 6,
    dead_air_s: 0.1,
    process_warm_hit: true,
    session_resume_hit: false,
  },
};

const snapshot: Snapshot = {
  paths: {},
  policy: {},
  concurrency: {},
  summary_counts: { queued: 0 },
  runs: [run],
  active_workers: [],
  agents: [],
  telemetry: {},
  selected_run: {
    run,
    tasks: [richTask],
    integrations: [],
    decisions: [],
    can_apply: false,
    can_rollback: false,
  },
};

const detail: TaskDetail = {
  task: richTask,
  events: [],
  last_seq: 0,
  report: { text: "Telemetry report" },
};

function mount() {
  const call = async (name: string, _args?: Data) => {
    if (name === "snapshot") return snapshot;
    if (name === "task_detail") return detail;
    throw Error(`Unexpected tool call: ${name}`);
  };
  render(<Dashboard transport={new MockTransport(call as MockTransport["call"], snapshot)} />);
}

it("keeps history list clean of rainbow flame bars while rendering full strict-CSP telemetry in Inspector", async () => {
  mount();
  // History is collapsed by default; expand to click the completed task row
  const details = document.querySelector("details.history")!;
  expect(details.hasAttribute("open")).toBe(false);
  fireEvent.click(details.querySelector("summary")!);

  const row = await screen.findByRole("button", { name: /实现热 ACP 连接池/ });
  // Main list stays clean: shows model, no cryptic rainbow flame bar or raw badge wall
  expect(row.textContent).toContain("kimi-for-coding");
  expect(row.querySelector('[data-telemetry="phase_timings"]')).toBeNull();
  expect(row.querySelector(".flame-bar")).toBeNull();

  // Clicking into Inspector reveals full Chinese-labeled telemetry and strict-CSP phase flame bar
  fireEvent.click(row);
  const dialog = screen.getByRole("dialog");
  fireEvent.click(within(dialog).getByRole("button", { name: "报告与诊断" }));
  await within(dialog).findByText("Telemetry report");

  const meta = dialog.querySelector<HTMLDListElement>("dl.meta");
  expect(meta).not.toBeNull();
  expect(meta!.querySelector('[data-lane="deep"]')).not.toBeNull();
  expect(meta!.querySelector('[data-risk-effective="high"]')).not.toBeNull();
  expect(meta!.querySelector('[data-depends-on="parent-1"]')?.textContent).toContain("parent-1");
  expect(within(meta!).getByText("风险升级记录", { selector: "dt" }).nextElementSibling?.textContent).toBe("A3");

  const flame = meta!.querySelector('[data-telemetry="phase_timings"]');
  expect(flame).not.toBeNull();
  expect(flame?.querySelector(".flame-bar")).not.toBeNull();
  expect(flame?.querySelector('[data-hit="process_warm_hit"]')?.textContent).toContain("热进程复用");
  expect(flame?.querySelector('[data-hit="session_resume_hit"]')).toBeNull();
  expect(flame?.querySelectorAll("[style]").length).toBe(0);

  fireEvent.click(within(dialog).getByRole("button", { name: "任务说明" }));
  expect(within(dialog).getByText("前置依赖 (DAG)")).toBeTruthy();
  expect(within(dialog).getByText("风险升级事件")).toBeTruthy();
  expect(within(dialog).getByText("process execution surface")).toBeTruthy();
});

it("splits ttft_s out of agent_exec_s instead of double-counting it in Inspector flame bar widths", async () => {
  const execSplitTask: Task = {
    ...richTask,
    task_id: "t-ttft-split",
    summary: "验证首字耗时拆分",
    goal: "Check TTFT split",
    phase_timings: {
      worktree_s: 0,
      hydrate_s: 0,
      ttft_s: 8,
      agent_exec_s: 10,
      checks_s: 0,
      integration_s: 0,
      dead_air_s: 0,
      process_warm_hit: false,
      session_resume_hit: false,
    },
  };
  const splitSnapshot: Snapshot = {
    ...snapshot,
    selected_run: {
      ...snapshot.selected_run!,
      tasks: [execSplitTask],
    },
  };
  const call = async (name: string, _args?: Data) => {
    if (name === "snapshot") return splitSnapshot;
    if (name === "task_detail") return { ...detail, task: execSplitTask };
    throw Error(`Unexpected tool call: ${name}`);
  };
  render(<Dashboard transport={new MockTransport(call as MockTransport["call"], splitSnapshot)} />);
  fireEvent.click(document.querySelector("details.history > summary")!);
  fireEvent.click(await screen.findByRole("button", { name: /验证首字耗时拆分/ }));

  const dialog = screen.getByRole("dialog");
  fireEvent.click(within(dialog).getByRole("button", { name: "报告与诊断" }));
  await within(dialog).findByText("Telemetry report");

  const bar = dialog.querySelector(".flame-bar");
  expect(bar).not.toBeNull();
  const ttftSeg = bar?.querySelector('[data-phase="ttft"]');
  const execSeg = bar?.querySelector('[data-phase="agent_exec"]');
  expect(ttftSeg).not.toBeNull();
  expect(execSeg).not.toBeNull();
  // 8s TTFT + 2s post-TTFT exec against 10s total => weights 8 (80%) and 2 (20%), NOT 4 and 6 against 18s.
  expect(ttftSeg?.getAttribute("data-weight")).toBe("8");
  expect(execSeg?.getAttribute("data-weight")).toBe("2");
  expect(execSeg?.getAttribute("title")).toContain("2.00s");
  expect(bar?.querySelectorAll("[style]").length).toBe(0);

  const legend = dialog.querySelector(".flame-legend");
  expect(legend).not.toBeNull();
  const ttftLegend = legend?.querySelector('[data-phase-legend="ttft"]');
  const execLegend = legend?.querySelector('[data-phase-legend="agent_exec"]');
  expect(ttftLegend?.textContent).toContain("首字等待 8.0s");
  expect(execLegend?.textContent).toContain("模型执行 2.0s");
  expect(legend?.textContent).not.toContain("10.0s");
  expect(legend?.querySelectorAll("[style]").length).toBe(0);
});
