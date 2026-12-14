import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, Snapshot } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const run = {run_id:"r1", objective:"Shader pipeline", status:"running", project_root:"C:/project", mission_ref:"C:/project/MISSION.md", updated_at:"now", integration_branch:"feature"};
const worker = {run_id:"r1", task_id:"task-1", agent_id:"builder", family:"openai", state:"running", is_native:false, model:"alpha", tier:"fast", effort:"high", sandbox_mode:"native", summary:"生成材质着色器", write_scope:["src/**"], live_state:{phase:"running", activity:"检查材质", elapsed_s:4}};
const task = {...worker, revision:7, state:"running", role:"implement", goal:"生成材质", allowed_actions:["accept","cancel"], scope_leases:[]};
const agent = {...worker, executor:"cli", display_name:"Builder", health:"L3", auth_state:"verified", version:"1", disabled:false, probes:{}, scorecard:{}, breakers:[], tiers:[{tier:"fast", blocked:true, models:[{slug:"alpha", credential:"unknown", denied:true}]}]};
const snapshot: Snapshot = {policy:{}, paths:{}, active_workers:[worker], selected_run:{run, tasks:[task], integrations:[], decisions:[], can_apply:true, can_rollback:true}, agents:[agent], runs:[run], concurrency:{active_slots:1, max_global:3, max_per_account:1}, summary_counts:{running:1, queued:0}, telemetry:{totals:{}, by_agent:[], worktrees:{cleanable_count:1}}};
const roles = ["explore","design","implement","verify_review","verify_ui"];
const config = {preferences:{parsed:{}, raw_yaml:"{}", raw_sha256:"abc123", routing_policy:{min_tier:"fast", min_effort:null}}, machine:{parsed:{keep:123}, active_unconfined_task_ids:["task-1"], has_active_unconfined_workers:false}, presets:{default:{min_tier:"fast", min_effort:null}, no_fast:{min_tier:"workhorse", min_effort:"high"}, flagship:{min_tier:"flagship", min_effort:"high"}}};

function mount(replies: Record<string, (args: Data) => Data> = {}, initial = snapshot) {
  const call = vi.fn(async (name: string, args: Data = {}) => name === "snapshot" ? initial : replies[name]?.(args) ?? {});
  const transport = new MockTransport(call as MockTransport["call"], initial);
  const open = vi.spyOn(transport, "openFile");
  render(<Dashboard transport={transport} />);
  return { call, open };
}
const button = (name: string | RegExp) => screen.getByRole("button", { name });
const click = (name: string | RegExp) => fireEvent.click(button(name));

function openAdvancedConfig() {
  const details = document.querySelector("details.advanced-config");
  if (details && !details.hasAttribute("open")) {
    fireEvent.click(details.querySelector("summary")!);
  }
}

it("inspects incremental events and files, submits a revision-pinned decision, and previews apply", async () => {
  const { call, open } = mount({
    task_detail: args => ({task, events:args.since_seq ? [] : [{seq:1, summary:"编译完成"}], last_seq:1, files:[{path:"shader.hlsl", file_uri:"file:///shader.hlsl", exists:true}], checks:[], findings:[], open_questions:[], diff:{text:"+float4 color;", offset:args.diff_offset, total_bytes:9000, has_more:!args.diff_offset}}),
    run_action: () => ({ok:true, run_id:"r1", state_id:"git:abc", spec_digest:"abc", diff_stat:"1 insertion", changed_files:[]}),
  });
  expect(screen.getByText("检查材质")).toBeTruthy();
  expect(within(screen.getByRole("article")).getByText("生成材质着色器")).toBeTruthy();
  click("查看详情");
  await screen.findByText("编译完成");
  click("代码变更");
  fireEvent.click(await screen.findByText("shader.hlsl"));
  expect(open).toHaveBeenCalledWith("file:///shader.hlsl");
  click("下一页");
  await waitFor(() => expect(call).toHaveBeenCalledWith("task_detail", expect.objectContaining({diff_offset:8192, since_seq:1})));
  click("接受通过");
  click("提交决定");
  await waitFor(() => expect(call).toHaveBeenCalledWith("task_decide", {run_id:"r1", task_id:"task-1", revision:7, decision:"accept", feedback:""}));
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  click("预览应用");
  await screen.findByText("1 insertion");
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  expect(call).not.toHaveBeenCalledWith("run_action", expect.objectContaining({action:"apply"}));
  fireEvent.change(screen.getByLabelText("交付模式"), {target:{value:"patch"}});
  click("确认应用");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", mode:"patch", run_id:"r1", confirm:true,
    expected_state_id:"git:abc", expected_spec_digest:"abc"}));
});

it("displays filtered/denied model pills and polls a probe through completion", async () => {
  let polls = 0;
  const { call } = mount({agent_action: args => args.action === "start_probe" ? {job_id:"j"} : {status:++polls === 1 ? "running" : "done"}});
  click("智能体");
  expect(screen.getByText(/策略过滤/)).toBeTruthy();
  expect(screen.getByText(/已禁用/)).toBeTruthy();
  expect(call).not.toHaveBeenCalledWith("agent_action", expect.objectContaining({action:"poll_job"}));
  click("深度检测");
  await screen.findByText(/深度检测 · 探测中/);
  await screen.findByText(/深度检测 · 已完成/, {}, {timeout:2500});
  expect(polls).toBe(2);
});

it("previews five roles, blocks invalid advanced drafts, and saves machine settings only on confirmation", async () => {
  const { call } = mount({
    config_get: () => config,
    config_preview: args => ({valid:!args.raw_preferences_yaml, error:args.raw_preferences_yaml ? "invalid YAML" : null, routes:roles.map(role => ({role, agent_id:"builder", model:"alpha", ok:true})), warnings:[]}),
  });
  click("策略配置");
  await screen.findByText("独立评审");
  openAdvancedConfig();
  click("Raw YAML");
  fireEvent.change(screen.getByLabelText("preferences.yaml"), {target:{value:"["}});
  await screen.findByRole("alert");
  expect((button("保存高级配置") as HTMLButtonElement).disabled).toBe(true);
  fireEvent.change(screen.getByLabelText("写入沙箱"), {target:{value:"worktree_unconfined"}});
  click("保存 machine.yaml");
  const modal = screen.getByRole("dialog", {name:"确认安全边界变更"});
  expect(call).not.toHaveBeenCalledWith("config_save", expect.anything());
  fireEvent.click(within(modal).getByText("确认修改沙箱"));
  await waitFor(() => expect(call).toHaveBeenCalledWith("config_save", {target:"machine", confirm_unconfined:true, data:{keep:123, sandbox:{per_agent:{builder:"worktree_unconfined"}}}}));
});

it("preserves the reviewed revision while the inspector receives a newer task", async () => {
  let revision = 7;
  const { call } = mount({task_detail: () => ({task:{...task, revision}, events:[], last_seq:0})});
  click("查看详情");
  fireEvent.click(await screen.findByRole("button", {name:"接受通过"}));
  revision = 8;
  await screen.findByText(/Revision 8/, {}, {timeout:3000});
  click("提交决定");
  await waitFor(() => expect(call).toHaveBeenCalledWith("task_decide", expect.objectContaining({revision:7})));
});

it("checks the machine lock again at confirmation time", async () => {
  let locked = false;
  const { call } = mount({config_get: () => ({...config, machine:{...config.machine, has_active_unconfined_workers:locked}})});
  click("策略配置");
  await screen.findByText(/高级设置/);
  openAdvancedConfig();
  const selector = screen.getByLabelText("写入沙箱");
  fireEvent.change(selector, {target:{value:"worktree_unconfined"}});
  click("保存 machine.yaml");
  locked = true;
  click("确认修改沙箱");
  await screen.findByText(/活动中的非受限 Worker/);
  expect(selector.matches(":disabled")).toBe(true);
  expect(call).not.toHaveBeenCalledWith("config_save", expect.anything());
});

it("never authorizes a new advanced draft with an earlier preview", async () => {
  let resolveOld: (data: Data) => void = () => {};
  const { call } = mount({
    config_get: () => config,
    config_preview: args => args.preferences_data?.routing?.min_tier === "flagship"
      ? {valid:false, error:"Unavailable", routes:[]}
      : new Promise(resolve => { resolveOld = resolve; }),
  });
  click("策略配置");
  await screen.findByText(/高级设置/);
  openAdvancedConfig();
  await waitFor(() => expect(call).toHaveBeenCalledWith("config_preview", {preferences_data:{}}));
  fireEvent.change(screen.getAllByLabelText(/最低模型档位/)[0], {target:{value:"flagship"}});
  await screen.findByText("Unavailable");
  resolveOld({valid:true, routes:[]});
  await waitFor(() => expect(screen.getByText("Unavailable")).toBeTruthy());
  expect((button("保存高级配置") as HTMLButtonElement).disabled).toBe(true);
});

it("locks machine settings for active unconfined workers", async () => {
  mount({config_get: () => ({...config, machine:{...config.machine, has_active_unconfined_workers:true}})});
  click("策略配置");
  await screen.findByText(/高级设置/);
  openAdvancedConfig();
  await screen.findByText(/活动中的非受限 Worker/);
  expect(screen.getByLabelText("写入沙箱").matches(":disabled")).toBe(true);
});

it("opens mission files and confirms worktree cleanup", async () => {
  const { call, open } = mount();
  click("运维");
  click("MISSION.md");
  expect(open).toHaveBeenCalledWith("file:///C:/project/MISSION.md");
  click("清理工作树");
  expect(call).not.toHaveBeenCalledWith("run_action", expect.anything());
  click("确认清理");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"clean_worktrees", confirm:true, project_root:run.project_root}));
});

it("can clean a selected project's worktree root when the default root is empty", async () => {
  const { call } = mount({}, {...snapshot, telemetry:{...snapshot.telemetry, worktrees:{root:"C:/default", cleanable_count:0}}});
  click("运维");
  click("清理工作树");
  const modal = screen.getByRole("dialog", {name:"确认清理工作树"});
  expect(modal.textContent).toContain(run.project_root);
  expect(call).not.toHaveBeenCalledWith("run_action", expect.anything());
  click("确认清理");
  await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {
    action:"clean_worktrees", confirm:true, project_root:run.project_root,
  }));
});

it.each([
  ["accept", "接受通过"],
  ["continue", "继续修正"],
  ["reroute", "改派智能体"],
] as const)("submits the audit fields for %s", async (decision, label) => {
  const { call } = mount({task_detail: () => ({task:{...task, allowed_actions:[decision]}, last_seq:0, events:[]})});
  click("查看详情");
  fireEvent.click(await screen.findByRole("button", {name:label}));
  fireEvent.change(screen.getByLabelText(/override_reason/), {target:{value:"已复核门禁"}});
  if (decision === "reroute") {
    fireEvent.change(screen.getByLabelText(/rework_reason/), {target:{value:"修复渲染回归"}});
    fireEvent.click(screen.getByRole("checkbox", {name:/escalate_tier/}));
  } else {
    expect(screen.queryByLabelText(/rework_reason|escalate_tier/)).toBeNull();
  }
  click("提交决定");
  await waitFor(() => expect(call).toHaveBeenCalledWith("task_decide", {
    run_id:"r1", task_id:"task-1", decision, revision:7, feedback:"", override_reason:"已复核门禁",
    ...(decision === "reroute" ? {rework_reason:"修复渲染回归", escalate_tier:true} : {}),
  }));
});

it("keeps a broken preferences file auto-expanded in Raw YAML until its repair is saved", async () => {
  let saved = false;
  const { call } = mount({
    config_get: () => saved ? config : {...config, preferences:{raw_yaml:"[", raw_sha256:"bad123", error:"invalid YAML", parsed:null}},
    config_preview: args => ({valid:args.raw_preferences_yaml === "{}" || Boolean(args.preferences_data)}),
    config_save: () => { saved = true; return {ok:true}; },
  });
  click("策略配置");
  const raw = await screen.findByLabelText("preferences.yaml");
  expect(button("切换表单模式").matches(":disabled")).toBe(true);
  fireEvent.change(raw, {target:{value:"{}"}});
  expect(button("切换表单模式").matches(":disabled")).toBe(true);
  await waitFor(() => expect(button("保存高级配置").matches(":disabled")).toBe(false));
  click("保存高级配置");
  await screen.findByRole("button", {name:"Raw YAML"});
  expect(call).toHaveBeenCalledWith("config_save", {target:"preferences", raw_yaml:"{}", expected_sha256:"bad123"});
});

it.each([false, true])("locks a broken machine file (broken at confirmation: %s)", async late => {
  let broken = !late;
  const { call } = mount({config_get: () => broken ? {...config, machine:{parsed:null, error:"machine.yaml line 7"}} : config});
  click("策略配置");
  await screen.findByText(/高级设置/);
  openAdvancedConfig();
  const selector = screen.getByLabelText("写入沙箱");
  if (late) {
    fireEvent.change(selector, {target:{value:"worktree_unconfined"}});
    click("保存 machine.yaml");
    broken = true;
    click("确认修改沙箱");
  }
  await screen.findByText("machine.yaml line 7");
  expect(selector.matches(":disabled")).toBe(true);
  expect(button("保存 machine.yaml").matches(":disabled")).toBe(true);
  expect(call).not.toHaveBeenCalledWith("config_save", expect.anything());
});

it("selects only CLI agents for machine sandbox edits", async () => {
  mount({config_get: () => config}, {...snapshot, agents:[
    {...agent, agent_id:"builtin", executor:"native"},
    {...agent, agent_id:"native:review"},
    agent,
  ]});
  click("策略配置");
  await screen.findByText(/高级设置/);
  openAdvancedConfig();
  const selector = screen.getByRole("combobox", {name:"智能体"}) as HTMLSelectElement;
  expect(Array.from(selector.options, option => option.value)).toEqual(["builder"]);
  expect(selector.value).toBe("builder");
});

it("follows UTF-8 byte cursors forward and back and shows artifact errors", async () => {
  const { open } = mount({task_detail: ({diff_offset, include_diff, include_report}) => ({
    task, last_seq:0, events:[], files:[{path:"unavailable.hlsl", exists:true, file_uri:null}], open_questions:[],
    diff:include_diff ? {offset:diff_offset, text:"page " + diff_offset, next_offset:diff_offset === 0 ? 8191 : 16381,
      total_bytes:17000, has_more:diff_offset < 16381, error:diff_offset === 16381 ? "diff read failed" : null} : null,
    report:include_report ? {error:"report read failed"} : null,
  })});
  click("查看详情");
  click("代码变更");
  await screen.findByText("page 0");
  expect(button("unavailable.hlsl").matches(":disabled")).toBe(true);
  click("unavailable.hlsl");
  expect(open).not.toHaveBeenCalled();
  click("下一页");
  await screen.findByText("page 8191");
  click("下一页");
  await screen.findByText("diff read failed");
  click("上一页");
  await screen.findByText("page 8191");
  click("上一页");
  await screen.findByText("page 0");
  click("报告与诊断");
  await screen.findByText("report read failed");
});

it.each([1, 2])("replaces replayed events and resumes from the new cursor (attempt %i)", async attempt => {
  let current = {attempt:1, seq:9, summary:"旧事件"};
  const { call } = mount({task_detail: () => ({task:{...task, attempt:current.attempt}, last_seq:current.seq,
    events:[{seq:current.seq, summary:current.summary}]})});
  click("查看详情");
  await screen.findByText("旧事件");
  current = {attempt, seq:2, summary:"重放事件"};
  click("刷新详情");
  await screen.findByText("重放事件");
  expect(screen.queryByText("旧事件")).toBeNull();
  current = {attempt, seq:3, summary:"后续事件"};
  click("刷新详情");
  await screen.findByText("后续事件");
  expect(call).toHaveBeenLastCalledWith("task_detail", expect.objectContaining({since_seq:2}));
  expect(screen.getByText("重放事件")).toBeTruthy();
});

it("recovers the beginning of a new attempt that already advanced past the old cursor", async () => {
  let attempt = 1;
  mount({task_detail: ({since_seq}) => {
    const events = attempt === 1 ? [{seq:1, summary:"旧事件"}] : [{seq:1, summary:"新起点"}, {seq:2, summary:"新进展"}];
    return {task:{...task, attempt}, last_seq:events.at(-1)!.seq, events:events.filter(event => event.seq > since_seq)};
  }});
  click("查看详情");
  await screen.findByText("旧事件");
  attempt = 2;
  click("刷新详情");
  await screen.findByText("新进展");
  expect(screen.getByText("新起点")).toBeTruthy();
  expect(screen.queryByText("旧事件")).toBeNull();
});

it.each([
  ["branch", {branch:"delivery/r1"}], ["patch", {patch:"C:/runs/final.patch"}],
  ["apply", {applied_branch:"feature/r1", rollback_ref:"01234abc"}], ["rollback", {restored_commit:"1234abcd"}],
  ["patch", {manifest:"C:/runs/manifest.json", snapshot:"C:/runs/snapshot"}], ["rollback", {restored_files:0}],
] as const)("keeps the %s receipt after confirmation and snapshot refresh", async (mode, result) => {
  const { call, open } = mount({run_action: args => args.action === "apply_preview"
    ? {ok:true, run_id:"r1", state_id:"git:abc", spec_digest:"abc", diff_stat:"1 file changed",
      changed_files:[{path:"missing.hlsl", status:"D", file_uri:null}]}
    : result});
  if (mode === "rollback") {
    click("回滚");
    await waitFor(() => expect(button("确认回滚").matches(":disabled")).toBe(false));
    click("确认回滚");
  } else {
    click("预览应用");
    await screen.findByText("1 file changed");
    await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
    expect(button("D missing.hlsl").matches(":disabled")).toBe(true);
    click("D missing.hlsl");
    expect(open).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("交付模式"), {target:{value:mode}});
    await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
    click("确认应用");
    await waitFor(() => expect(call).toHaveBeenCalledWith("run_action", {action:"apply", mode, run_id:"r1", confirm:true,
      expected_state_id:"git:abc", expected_spec_digest:"abc"}));
  }
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  await waitFor(() => expect(call.mock.calls.filter(([name]) => name === "snapshot").length).toBeGreaterThan(1));
  const statuses = screen.getAllByRole("status");
  const combined = statuses.map(s => s.textContent).join("\n");
  for (const [key, value] of Object.entries(result)) expect(combined).toContain(key + " · " + value);
});

it("shows running worker stage without live snapshot and places prepared native task in attention strip", () => {
  mount({}, {...snapshot, active_workers:[
    {...worker, live_state:null, is_native:true, agent_id:"native:review", family:"google", state:"prepared", summary:"等待原生调研"},
    {...worker, live_state:null, task_id:"task-2", summary:"执行代码修改"},
  ]});
  const cards = screen.getAllByRole("article");
  expect(cards).toHaveLength(1);
  expect(within(cards[0]).getByText(/当前阶段：正在执行/)).toBeTruthy();
  const attention = screen.getByRole("region", {name:"待处理与排期任务"});
  expect(within(attention).getByText("等待原生调研")).toBeTruthy();
  expect(within(attention).getByText("待派发")).toBeTruthy();
});

it("keeps the HITL notify receipt visible when accepting a task switches the selected run", async () => {
  const runB = {...run, run_id:"r2", objective:"Next active run"};
  const taskB = {...task, run_id:"r2", task_id:"task-b", summary:"", goal:"Follow-up work", state:"needs_decision"};
  let decided = false;
  const call = vi.fn(async (name: string, _args: Data = {}) => {
    if (name === "snapshot") return decided ? {...snapshot, runs:[run, runB], selected_run:{run:runB, tasks:[taskB], integrations:[], decisions:[], can_apply:false, can_rollback:false}} : {...snapshot, runs:[run, runB]};
    if (name === "task_detail") return {task, events:[], last_seq:0, files:[], checks:[], findings:[], open_questions:[]};
    if (name === "task_decide") { decided = true; return {ok:true, task_id:task.task_id, decision:"accept"}; }
    return {};
  });
  const transport = new MockTransport(call as MockTransport["call"], {...snapshot, runs:[run, runB]});
  const send = vi.spyOn(transport, "sendMessage").mockResolvedValue(true);
  render(<Dashboard transport={transport} />);
  click("查看详情");
  fireEvent.click(await screen.findByRole("button", {name:"接受通过"}));
  click("提交决定");
  await waitFor(() => expect(screen.getAllByText("Follow-up work").length).toBeGreaterThan(0));
  const notify = await screen.findByRole("button", {name:/notify orchestrator|通知编排/i});
  expect(screen.getByText(/r1\s*\/\s*task-1/)).toBeTruthy();
  fireEvent.click(notify);
  await waitFor(() => expect(send).toHaveBeenCalledWith(expect.stringContaining("r1")));
  expect(call.mock.calls.filter(([name]) => name === "task_decide")).toHaveLength(1);
});
