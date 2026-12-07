/// <reference types="vite/client" />
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, getNodeText, render, screen, waitFor, within } from "@testing-library/react";
import type { App } from "@modelcontextprotocol/ext-apps";
import html from "../../../src/oh_bros/assets/ui/dashboard.html?raw";
import { Dashboard } from "../Dashboard";
import { McpAppTransport, MockTransport } from "../transport";
import type { Data, Snapshot } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const run = {run_id:"r1", objective:"Dashboard contract", status:"active", project_root:"/repo",
  mission_ref:"", updated_at:"now", integration_branch:"delivery"};
const worker = {run_id:run.run_id, task_id:"t1", agent_id:"codex", family:"openai", state:"running",
  is_native:false, model:null, tier:null, effort:null, sandbox_mode:"native", write_scope:[], live_state:null};
const task = {...worker, role:"implement", goal:"Review changes", state:"succeeded", attempt:1,
  revision:4, allowed_actions:["accept"], scope_leases:[]};
const selected = {run, tasks:[task], integrations:[], decisions:[], can_apply:true, can_rollback:false};
const snapshot: Snapshot = {paths:{}, policy:{}, concurrency:{}, summary_counts:{queued:0}, active_workers:[],
  selected_run:selected, runs:[run], agents:[], telemetry:{totals:{}, by_agent:[], worktrees:{}}};
const detail = {task, events:[], last_seq:0, files:[], checks:[], findings:[], open_questions:[]};
function mount(initial: Snapshot = snapshot, replies: Record<string, Data> = {}) {
  const call = vi.fn(async (name:string, _args?:Data) => name === "snapshot" ? initial : replies[name] ?? {});
  const transport = new MockTransport(call as MockTransport["call"], initial);
  const send = vi.spyOn(transport, "sendMessage");
  render(<Dashboard transport={transport}/>);
  return {call, send};
}
const button = (name:string | RegExp) => screen.getByRole("button", {name});
const click = (name:string | RegExp) => fireEvent.click(button(name));

it("never delivers compact host text as a snapshot through either transport entry point", async () => {
  const compact = {content:[{text:JSON.stringify({ok:true, compact:true, run_id:"r1", counts:{}, runs_count:1})}]};
  const full = {structuredContent:{ok:true, ...snapshot}};
  const events = {input:vi.fn(), error:vi.fn(), snapshot:vi.fn()};
  const host = {connect:vi.fn(), getHostContext:() => ({}), ontoolresult:(_result:Data) => {},
    callServerTool:vi.fn().mockResolvedValue(full)};
  const transport = new McpAppTransport(host as unknown as App);
  await transport.connect(events);
  await host.ontoolresult(compact);
  await host.ontoolresult(full);
  expect(events.snapshot).toHaveBeenCalledWith(full.structuredContent);
  for (const [value] of events.snapshot.mock.calls) expect(Array.isArray(value?.active_workers)).toBe(true);
  host.callServerTool.mockResolvedValueOnce(compact);
  const reply = await transport.call("snapshot").catch(() => undefined);
  if (reply != null) expect(Array.isArray(reply.active_workers)).toBe(true);
  expect((await transport.call("snapshot")).selected_run?.run.run_id).toBe(run.run_id);
});

it("distinguishes all three worker buckets even when the activity text is identical", () => {
  const buckets = ["cli_running", "native_dispatched", "prepared_pending"] as const;
  const active_workers = buckets.map((worker_bucket, index) => ({...worker, task_id:"worker-"+index,
    agent_id:index ? "native:self" : "codex", is_native:index !== 0, state:index === 2 ? "queued" : "running",
    live_state:{phase:"running", activity:"same activity"}, worker_bucket}));
  mount({...snapshot, active_workers});
  const cards = screen.getAllByRole("article");
  expect(cards).toHaveLength(buckets.length);
  const labels = cards.map((card, index) => {
    const fields = new Set(Object.values(active_workers[index]).filter(value => typeof value === "string"));
    fields.delete(buckets[index]);
    return within(card).queryAllByText(text => Boolean(text) && !fields.has(text))
      .map(el => getNodeText(el).trim()).filter(Boolean);
  });
  // Each card must have a distinct visible label beyond its existing identity, state and activity.
  labels.forEach((card, index) => expect(card.some(label =>
    labels.every((other, j) => index === j || !other.includes(label)))).toBe(true));
});

function openPreview(overridable:boolean, needsOverride:boolean) {
  const reason = "integration evidence marker";
  const release_gate = {strict:true, proof_ok:!needsOverride, review_ok:!needsOverride,
    active_failures:overridable ? [] : [reason], overridable, blocking_reasons:overridable && !needsOverride ? [] : [reason],
    state_id:"git:abc", spec_digest:"abc", apply_override_reason:"",
    modes:{apply:{allowed:overridable && !needsOverride, needs_override:needsOverride},
      branch:{allowed:true}, patch:{allowed:true}}};
  const initial = {...snapshot, selected_run:{...selected, release_gate}};
  const {call} = mount(initial, {run_action:{ok:true, diff_stat:"preview ready", changed_files:[], release_gate}});
  click("预览应用");
  return {call, reason};
}

it.each(["branch", "patch"])("keeps %s deliverable during a non-overridable failure", async mode => {
  const {call, reason} = openPreview(false, false);
  await screen.findByText("preview ready", {exact:false});
  expect(screen.getByRole("dialog").textContent).toContain(reason);
  expect(button("确认应用").matches(":disabled")).toBe(true);
  const select = screen.getByLabelText("交付模式");
  expect(select.matches(":disabled")).toBe(false);
  expect(within(select).getByRole("option", {name:mode}).matches(":disabled")).toBe(false);
  fireEvent.change(select, {target:{value:mode}});
  expect(button("确认应用").matches(":disabled")).toBe(false);
  click("确认应用");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", run_id:"r1", mode, confirm:true}));
});

it.each(["", "manual sign-off"])("forwards only a supplied apply override (%j)", async reason => {
  const {call} = openPreview(true, Boolean(reason));
  await screen.findByText("preview ready", {exact:false});
  expect(button("确认应用").matches(":disabled")).toBe(false);
  if (reason) fireEvent.change(screen.getByRole("textbox", {name:/override|覆盖|豁免/i}), {target:{value:reason}});
  click("确认应用");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", run_id:"r1",
    mode:"apply", confirm:true, ...(reason ? {override_reason:reason} : {})}));
});

it("shows observed review, budget, diff and usage values in the Inspector", async () => {
  mount(snapshot, {task_detail:{...detail, review_verdict:"fail", budget_violations:["max_changed_lines: 91"],
    diff_sha256:"deadbeef".repeat(8), input_tokens:317, output_tokens:83, cost_usd:0.25}});
  click(/Review changes/);
  await screen.findByRole("button", {name:"accept"});
  const dialog = screen.getByRole("dialog");
  const contents = [dialog.textContent];
  for (const panel of ["Report", "Brief & Locks", "Diff & Files"]) {
    fireEvent.click(within(dialog).getByRole("button", {name:panel}));
    contents.push(dialog.textContent);
  }
  for (const value of ["fail", "max_changed_lines: 91", "deadbeef", "317", "83", "0.25"])
    expect(contents.join("\n")).toContain(value);
});

it.each(["unsupported", "rejected"])("retries only the notification after a %s send", async failure => {
  const {call, send} = mount(snapshot, {task_detail:detail, task_decide:{ok:true, task_id:"t1", decision:"accept"}});
  if (failure === "unsupported") send.mockResolvedValueOnce(false);
  else send.mockRejectedValueOnce(Error("host offline"));
  send.mockResolvedValueOnce(true);
  click(/Review changes/);
  fireEvent.click(await screen.findByRole("button", {name:"accept"}));
  click("提交决定");
  const notify = /notify orchestrator|通知编排/i;
  const action = await screen.findByRole("button", {name:notify});
  const decisions = () => call.mock.calls.filter(([name]) => name === "task_decide");
  expect(decisions()).toHaveLength(1);
  expect(send).not.toHaveBeenCalled();
  // A failed send must add visible feedback even if the retry button keeps its original label.
  const messages = () => screen.queryAllByText((text, el) =>
    Boolean(text.trim()) && !el?.closest("button, option, [hidden], [aria-hidden=true]")).map(el => getNodeText(el).trim());
  const before = new Set(messages());
  await act(async () => { fireEvent.click(action); });
  expect(send).toHaveBeenCalledWith(expect.stringMatching(/\S/));
  expect(messages().some(message => !before.has(message))).toBe(true);
  const retry = screen.queryByRole("button", {name:/重试|retry/i}) ?? button(notify);
  fireEvent.click(retry);
  await waitFor(() => expect(send).toHaveBeenCalledTimes(2));
  expect(decisions()).toHaveLength(1);
});

const audit = {ok:true, db_exists:true, repo:null, error:null, metrics:{total_runs:47, total_executed_tasks:9,
  total_write_tasks:4, total_review_tasks:2, first_pass_yield:0.5, retry_heal_rate:0.25, review_rejection_rate:0,
  budget_exceeded_rate:0, repeated_finding_count:1}, promotion_alerts:[{pattern_key:"lint-repeat",
    norm_project_root:"/repo", source:"finding_patterns", severity:"medium", category:"lint", occurrences:3,
    summary:"Repeated import cycle", suggested_check:"check-imports", last_run_id:"r1", advisory_only:true}]} as const;
it("renders audit metrics and advisory promotion rows in Operations", () => {
  const report = {...audit, promotion_alerts:[...audit.promotion_alerts]};
  const initial = {...snapshot, audit:report};
  const {call} = mount(initial);
  click("运维");
  expect(screen.getByText(/\b47\b/)).toBeTruthy();
  const row = screen.getByRole("row", {name:/Repeated import cycle/});
  expect(row.textContent).toContain("3");
  expect(call.mock.calls.every(([name]) => name === "snapshot")).toBe(true);
});
it.each([null, undefined])("keeps Operations usable with audit %s", absent => {
  const initial = {...snapshot, audit:absent};
  mount(initial);
  click("运维");
  expect(button("清理工作树")).toBeTruthy();
});

it("restricts each executable CSP directive to its single bundled source", () => {
  expect(new TextEncoder().encode(html).byteLength).toBeLessThan(1024 * 1024);
  const dom = new DOMParser().parseFromString(html, "text/html");
  const meta = dom.querySelector('meta[http-equiv="Content-Security-Policy" i]');
  const directives = meta?.getAttribute("content")?.split(";").map(line => line.trim().split(/\s+/)) ?? [];
  const sources = (name:string) => directives.filter(([key]) => key.toLowerCase() === name).map(row => row.slice(1));
  expect(sources("default-src")).toEqual([["'none'"]]);
  // bundle.test.js independently recomputes both SHA-256 digests from the actual inline contents.
  for (const tag of ["script", "style"])
    expect(sources(tag+"-src")).toEqual([[expect.stringMatching(/^'sha256-[A-Za-z0-9+/]{43}='$/)]]);
});
