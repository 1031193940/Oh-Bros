import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, getNodeText, render, screen, waitFor, within } from "@testing-library/react";
import type { App } from "@modelcontextprotocol/ext-apps";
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
function expandHistory() {
  const summary = document.querySelector("details.history > summary");
  if (summary && !summary.parentElement?.hasAttribute("open")) fireEvent.click(summary);
}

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

it("distinguishes running CLI/native worker buckets and routes queued workers to the attention strip without duplication", () => {
  const active_workers = [
    {...worker, task_id:"worker-0", agent_id:"codex", is_native:false, state:"running",
      summary:"执行后端重构", live_state:{phase:"running", activity:"same activity"}, worker_bucket:"cli_running"},
    {...worker, task_id:"worker-1", agent_id:"native:self", is_native:true, state:"running",
      summary:"执行原生分析", live_state:{phase:"running", activity:"same activity"}, worker_bucket:"native_dispatched"},
    {...worker, task_id:"worker-2", agent_id:"native:self", is_native:true, state:"queued",
      summary:"排队等待任务", live_state:{phase:"running", activity:"same activity"}, worker_bucket:"prepared_pending"},
  ];
  mount({...snapshot, active_workers});
  // Only the two genuinely running workers appear in active cards
  const cards = screen.getAllByRole("article");
  expect(cards).toHaveLength(2);
  expect(within(cards[0]).getByText("CLI 执行中")).toBeTruthy();
  expect(within(cards[1]).getByText("原生执行中")).toBeTruthy();
  // Queued item appears cleanly in the attention strip, not duplicated in running cards
  const attention = screen.getByRole("region", {name:"待处理与排期任务"});
  expect(within(attention).getByText("排队等待任务")).toBeTruthy();
  expect(within(attention).getByText("排队中")).toBeTruthy();
});

function openPreview(overridable:boolean, needsOverride:boolean) {
  const reason = "integration evidence marker";
  const release_gate = {strict:true, proof_ok:!needsOverride, review_ok:!needsOverride,
    active_failures:overridable ? [] : [reason], overridable, blocking_reasons:overridable && !needsOverride ? [] : [reason],
    state_id:"git:abc", spec_digest:"abc", apply_override_reason:"",
    modes:{apply:{allowed:overridable && !needsOverride, needs_override:needsOverride},
      branch:{allowed:true}, patch:{allowed:true}}};
  const initial = {...snapshot, selected_run:{...selected, release_gate}};
  const {call} = mount(initial, {run_action:{ok:true, run_id:"r1", state_id:"git:abc", spec_digest:"abc",
    diff_stat:"preview ready", changed_files:[], release_gate}});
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
  const opt = within(select).getByRole("option", {name:new RegExp("^" + mode)});
  expect(opt.matches(":disabled")).toBe(false);
  fireEvent.change(select, {target:{value:mode}});
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  click("确认应用");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", run_id:"r1", mode, confirm:true,
    expected_state_id:"git:abc", expected_spec_digest:"abc"}));
});

it.each(["", "manual sign-off"])("forwards only a supplied apply override (%j)", async reason => {
  const {call} = openPreview(true, Boolean(reason));
  await screen.findByText("preview ready", {exact:false});
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  if (reason) fireEvent.change(screen.getByRole("textbox", {name:/override|覆盖|豁免/i}), {target:{value:reason}});
  click("确认应用");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", run_id:"r1",
    mode:"apply", confirm:true, expected_state_id:"git:abc", expected_spec_digest:"abc",
    ...(reason ? {override_reason:reason} : {})}));
});

it("shows observed review, budget, diff and usage values in the Inspector", async () => {
  mount(snapshot, {task_detail:{...detail, review_verdict:"fail", budget_violations:["max_changed_lines: 91"],
    diff_sha256:"deadbeef".repeat(8), input_tokens:317, output_tokens:83, cost_usd:0.25}});
  expandHistory();
  click(/Review changes/);
  await screen.findByRole("button", {name:"接受通过"});
  const dialog = screen.getByRole("dialog");
  const contents = [dialog.textContent];
  for (const panel of ["报告与诊断", "任务说明", "代码变更"]) {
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
  expandHistory();
  click(/Review changes/);
  fireEvent.click(await screen.findByRole("button", {name:"接受通过"}));
  click("提交决定");
  const notify = /notify orchestrator|通知编排/i;
  const action = await screen.findByRole("button", {name:notify});
  const decisions = () => call.mock.calls.filter(([name]) => name === "task_decide");
  expect(decisions()).toHaveLength(1);
  expect(send).not.toHaveBeenCalled();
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
