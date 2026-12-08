import { afterEach, beforeAll, expect, it } from "vitest";
import { cleanup, fireEvent, isInaccessible, render, screen, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, LivenessSnapshot, Snapshot, TaskDetail, Worker } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const run = {run_id:"r1", objective:"Worker liveness", status:"active", project_root:"/repo",
  mission_ref:"", updated_at:"now", integration_branch:"delivery"};
const worker: Worker = {run_id:run.run_id, task_id:"t1", agent_id:"kimi", family:"moonshot",
  state:"running", is_native:false, model:null, tier:null, effort:null, sandbox_mode:"native",
  write_scope:[], live_state:{phase:"running", activity:"Processing task"}};
const task = {task_id:worker.task_id, agent_id:worker.agent_id, goal:"Inspect worker report",
  role:"review", state:"succeeded", revision:1, write_scope:[], allowed_actions:[], scope_leases:[]};
const snapshot: Snapshot = {paths:{}, policy:{}, concurrency:{}, summary_counts:{queued:0},
  runs:[run], active_workers:[], agents:[], telemetry:{},
  selected_run:{run, tasks:[task], integrations:[], decisions:[], can_apply:false, can_rollback:false}};
const detail: TaskDetail = {task, events:[], last_seq:0};
const reportText = "Worker execution report";

function mount(active_workers: Worker[], reportFields: Pick<TaskDetail, "liveness_diagnostics"> = {}) {
  const initial = {...snapshot, active_workers};
  const call = async (name:string, args?:Data) => {
    if (name === "snapshot") return initial;
    if (name === "task_detail") return args?.include_report
      ? {...detail, ...reportFields, report:{text:reportText}}
      : detail;
    throw Error(`Unexpected tool call: ${name}`);
  };
  render(<Dashboard transport={new MockTransport(call as MockTransport["call"], initial)}/>);
}

const badgeCases: {name:string; liveness:LivenessSnapshot; text:RegExp}[] = [
  {name:"remote reasoning", liveness:{phase:"model_wait", state:"active", tcp_established:true, silent_s:37},
    text:/远端推理等待.*TCP.*静默 37s/},
  {name:"active local tool", liveness:{phase:"tool_wait", state:"active", cpu_active:true},
    text:/本地工具活跃.*CPU/},
  {name:"suspected hang", liveness:{phase:"tool_wait", state:"suspect"},
    text:/疑似卡死/},
  {name:"stalled tool", liveness:{phase:"tool_wait", state:"stalled", verdict:"dead_tool_hang"},
    text:/停滞.*dead_tool_hang/},
];

it.each(badgeCases)("shows $name on the active worker card", async ({liveness, text}) => {
  mount([{...worker, live_state:{...worker.live_state, liveness}}]);
  const card = await screen.findByRole("article");
  const badge = within(card).getByText(text, {selector:".liveness[data-liveness-state]"});
  expect(badge.getAttribute("data-liveness-state")).toBe(liveness.state);
  expect(isInaccessible(badge)).toBe(false);
});

it("keeps the activity visible without a badge when the worker has no liveness data", async () => {
  mount([worker]);
  const card = await screen.findByRole("article");
  expect(within(card).getByText("Processing task")).toBeTruthy();
  expect(card.querySelector(".liveness")).toBeNull();
});

async function openReport(reportFields: Pick<TaskDetail, "liveness_diagnostics">) {
  mount([], reportFields);
  fireEvent.click(await screen.findByRole("button", {name:/Inspect worker report/}));
  const dialog = screen.getByRole("dialog");
  fireEvent.click(within(dialog).getByRole("button", {name:"Report"}));
  // Wait for the report-specific reply, including when metadata should be absent.
  await within(dialog).findByText(reportText);
  return dialog.querySelector<HTMLDListElement>("dl.meta");
}

function expectMetadata(meta: HTMLDListElement | null, expected: Record<string, string>) {
  expect(meta).not.toBeNull();
  for (const [label, value] of Object.entries(expected)) {
    const term = within(meta!).getByText(label, {selector:"dt"});
    const definition = term.nextElementSibling;
    expect(definition?.tagName).toBe("DD");
    expect(definition?.textContent).toBe(value);
  }
}

it("pairs each reported liveness diagnostic with its formatted value", async () => {
  const meta = await openReport({liveness_diagnostics:{
    verdict:"dead_tool_hang", attribution:"local tool", phase:"tool_wait", silent_s:47,
    tcp_established:false, auto_resumed:true, stop_reason:"idle_timeout",
  }});
  expectMetadata(meta, {
    liveness_verdict:"dead_tool_hang", liveness_attribution:"local tool", liveness_phase:"tool_wait",
    liveness_silent_s:"47s", tcp_established:"false", auto_resumed:"true", stop_reason:"idle_timeout",
  });
});

it("shows context usage even when it is the only report metadata", async () => {
  const meta = await openReport({liveness_diagnostics:{context_used:0, context_size:131072}});
  expectMetadata(meta, {context_used:"0", context_size:"131072"});
});

it.each([
  {name:"absent", fields:{}},
  {name:"empty", fields:{liveness_diagnostics:{}}},
  {name:"unrenderable", fields:{liveness_diagnostics:{silent_s:null, context_used:null}}},
])("omits the metadata list for $name diagnostics", async ({fields}) => {
  expect(await openReport(fields)).toBeNull();
});
