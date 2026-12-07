import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, Snapshot } from "../types";
beforeAll(()=>{HTMLDialogElement.prototype.showModal=function(){this.open=true;};HTMLDialogElement.prototype.close=function(){this.open=false;};});
afterEach(cleanup);
const run={run_id:"r1",objective:"Shader pipeline",status:"running",project_root:"C:/project",mission_ref:"C:/project/MISSION.md",updated_at:"now",integration_branch:"feature"};
const worker={run_id:"r1",task_id:"task-1",agent_id:"builder",family:"native",state:"running",is_native:false,model:"alpha",tier:"fast",effort:"high",sandbox_mode:"native",write_scope:["src/**"],live_state:{phase:"running",activity:"检查材质",elapsed_s:4}};
const task={...worker,revision:7,state:"running",role:"implement",goal:"生成材质",allowed_actions:["accept","cancel"],scope_leases:[]};
const agent={...worker,executor:"cli",display_name:"Builder",health:"healthy",auth_state:"ok",version:"1",disabled:false,probes:{},scorecard:{},breakers:[],tiers:[{tier:"fast",blocked:true,models:[{slug:"alpha",credential:"unknown",denied:true}]}]};
const snapshot:Snapshot={policy:{},paths:{},active_workers:[worker],selected_run:{run,tasks:[task],integrations:[],decisions:[],can_apply:true,can_rollback:true},agents:[agent],runs:[run],concurrency:{active_slots:1,max_global:3,max_per_account:1},summary_counts:{queued:0},telemetry:{totals:{},by_agent:[],worktrees:{cleanable_count:1}}};
const roles=["explore","design","implement","verify_review","verify_ui"];
const config={preferences:{parsed:{},raw_yaml:"{}",routing_policy:{}},machine:{parsed:{keep:123},active_unconfined_task_ids:["task-1"],has_active_unconfined_workers:false},presets:{default:{min_tier:"fast"},no_fast:{min_tier:"workhorse"},flagship:{min_tier:"flagship"}}};
function mount(replies:Record<string,(args:Data)=>Data>={},initial=snapshot) {
  const call=vi.fn(async(name:string,args:Data={})=>name==="snapshot"?initial:replies[name]?.(args) ?? {});
  const transport=new MockTransport(call as MockTransport["call"],initial);
  const open=vi.spyOn(transport,"openFile");render(<Dashboard transport={transport}/>);return {call,open};
}
const button=(name:string)=>screen.getByRole("button",{name});
const click=(name:string)=>fireEvent.click(button(name));
it("inspects incremental events and files, submits a revision-pinned decision, and previews apply",async()=>{
  const {call,open}=mount({task_detail:args=>({task,events:args.since_seq?[]:[{seq:1,summary:"编译完成"}],last_seq:1,files:[{path:"shader.hlsl",file_uri:"file:///shader.hlsl",exists:true}],checks:[],findings:[],open_questions:[],diff:{text:"+float4 color;",offset:args.diff_offset,total_bytes:9000,has_more:!args.diff_offset}}),
    run_action:()=>({diff_stat:"1 insertion",changed_files:[]})});
  expect(screen.getByText("检查材质")).toBeTruthy();click("Inspect");await screen.findByText("编译完成");click("Diff & Files");
  fireEvent.click(await screen.findByText("shader.hlsl"));expect(open).toHaveBeenCalledWith("file:///shader.hlsl");click("下一页");
  await waitFor(()=>expect(call).toHaveBeenCalledWith("task_detail",expect.objectContaining({diff_offset:8192,since_seq:1})));
  click("accept");click("提交决定");await waitFor(()=>expect(call).toHaveBeenCalledWith("task_decide",{run_id:"r1",task_id:"task-1",revision:7,decision:"accept",feedback:""}));
  await waitFor(()=>expect(screen.queryByRole("dialog")).toBeNull());click("预览应用");await screen.findByText("1 insertion");
  expect(call).not.toHaveBeenCalledWith("run_action",expect.objectContaining({action:"apply"}));fireEvent.change(screen.getByLabelText("交付模式"),{target:{value:"patch"}});click("确认应用");
  await waitFor(()=>expect(call).toHaveBeenCalledWith("run_action",{action:"apply",mode:"patch",run_id:"r1",confirm:true}));
});
it("displays blocked tiers and polls a probe through completion",async()=>{
  let polls=0;const {call}=mount({agent_action:args=>args.action==="start_probe"?{job_id:"j"}:{status:++polls===1?"running":"done"}});
  click("智能体");expect(screen.getByText(/\[blocked\]/)).toBeTruthy();expect(screen.getByText("credential=unknown")).toBeTruthy();
  expect(call).not.toHaveBeenCalledWith("agent_action",expect.objectContaining({action:"poll_job"}));click("Doctor --probe");await screen.findByText(/Probe · running/);
  await screen.findByText(/Probe · done/,{},{timeout:2500});expect(polls).toBe(2);
});
it("debounces previews of five roles, blocks invalid drafts, and saves machine settings only on confirmation",async()=>{
  const {call}=mount({config_get:()=>config,config_preview:args=>({valid:!args.raw_preferences_yaml,error:args.raw_preferences_yaml?"invalid YAML":null,routes:roles.map(role=>({role})),warnings:[]})});
  click("策略配置");fireEvent.click(await screen.findByRole("button",{name:/no_fast/}));
  expect((button("保存 preferences.yaml") as HTMLButtonElement).disabled).toBe(true);await screen.findByText("verify_review",{selector:"td"});
  expect(call).toHaveBeenCalledWith("config_preview",{preferences_data:{routing:{preset:"no_fast",min_tier:"workhorse"}}});
  click("Raw YAML");fireEvent.change(screen.getByLabelText("preferences.yaml"),{target:{value:"["}});await screen.findByRole("alert");expect((button("保存 preferences.yaml") as HTMLButtonElement).disabled).toBe(true);
  fireEvent.change(screen.getByLabelText("写入沙箱"),{target:{value:"worktree_unconfined"}});click("保存 machine.yaml");const modal=screen.getByRole("dialog",{name:"确认安全边界变更"});
  expect(call).not.toHaveBeenCalledWith("config_save",expect.anything());fireEvent.click(within(modal).getByText("确认修改沙箱"));
  await waitFor(()=>expect(call).toHaveBeenCalledWith("config_save",{target:"machine",confirm_unconfined:true,data:{keep:123,sandbox:{per_agent:{builder:"worktree_unconfined"}}}}));
});
it("preserves the reviewed revision while the inspector receives a newer task",async()=>{
  let revision=7;
  const {call}=mount({task_detail:()=>({task:{...task,revision},events:[],last_seq:0})});
  click("Inspect");fireEvent.click(await screen.findByRole("button",{name:"accept"}));revision=8;
  await screen.findByText("Revision 8",{},{timeout:3000});click("提交决定");
  await waitFor(()=>expect(call).toHaveBeenCalledWith("task_decide",expect.objectContaining({revision:7})));
});
it("checks the machine lock again at confirmation time",async()=>{
  let locked=false;
  const {call}=mount({config_get:()=>({...config,machine:{...config.machine,has_active_unconfined_workers:locked}})});
  click("策略配置");const selector=await screen.findByLabelText("写入沙箱");
  fireEvent.change(selector,{target:{value:"worktree_unconfined"}});click("保存 machine.yaml");locked=true;click("确认修改沙箱");
  await screen.findByText(/活动中的非受限 Worker/);expect(selector.matches(":disabled")).toBe(true);
  expect(call).not.toHaveBeenCalledWith("config_save",expect.anything());
});
it("never authorizes a new draft with an earlier preview",async()=>{
  let resolveOld:(data:Data)=>void=()=>{};
  const {call}=mount({config_get:()=>config,config_preview:args=>args.preferences_data.routing?.preset==="flagship"?{valid:false,error:"Unavailable",routes:[]}:new Promise(resolve=>{resolveOld=resolve;})});
  click("策略配置");await screen.findByText("并发限制");await waitFor(()=>expect(call).toHaveBeenCalledWith("config_preview",{preferences_data:{}}));
  fireEvent.click(screen.getByRole("button",{name:/flagship/}));await screen.findByText("Unavailable");resolveOld({valid:true,routes:[]});
  await waitFor(()=>expect(screen.getByText("Unavailable")).toBeTruthy());expect((button("保存 preferences.yaml") as HTMLButtonElement).disabled).toBe(true);
});
it("locks machine settings for active unconfined workers",async()=>{
  mount({config_get:()=>({...config,machine:{...config.machine,has_active_unconfined_workers:true}})});click("策略配置");
  await screen.findByText(/活动中的非受限 Worker/);expect(screen.getByLabelText("写入沙箱").matches(":disabled")).toBe(true);
});
it("opens mission files and confirms worktree cleanup",async()=>{
  const {call,open}=mount();click("运维");click("MISSION.md");expect(open).toHaveBeenCalledWith("file:///C:/project/MISSION.md");click("清理工作树");
  expect(call).not.toHaveBeenCalledWith("run_action",expect.anything());click("确认清理");await waitFor(()=>expect(call).toHaveBeenCalledWith("run_action",{action:"clean_worktrees",confirm:true,project_root:run.project_root}));
});

it("can clean a selected project's worktree root when the default root is empty",async()=>{
  const {call}=mount({},{...snapshot,telemetry:{...snapshot.telemetry,worktrees:{root:"C:/default",cleanable_count:0}}});
  click("运维");click("清理工作树");
  const modal=screen.getByRole("dialog",{name:"确认清理工作树"});
  expect(modal.textContent).toContain(run.project_root);
  expect(call).not.toHaveBeenCalledWith("run_action",expect.anything());
  click("确认清理");await waitFor(()=>expect(call).toHaveBeenCalledWith("run_action",{
    action:"clean_worktrees",confirm:true,project_root:run.project_root
  }));
});

it.each(["accept","continue","reroute"])("submits the audit fields for %s",async decision=>{
  const {call}=mount({task_detail:()=>({task:{...task,allowed_actions:[decision]},last_seq:0,events:[]})});
  click("Inspect");
  fireEvent.click(await screen.findByRole("button",{name:decision}));
  fireEvent.change(screen.getByLabelText(/override_reason/),{target:{value:"已复核门禁"}});
  if(decision==="reroute"){
    fireEvent.change(screen.getByLabelText(/rework_reason/),{target:{value:"修复渲染回归"}});
    fireEvent.click(screen.getByRole("checkbox",{name:/escalate_tier/}));
  } else {
    expect(screen.queryByLabelText(/rework_reason|escalate_tier/)).toBeNull();
  }
  click("提交决定");
  await waitFor(()=>expect(call).toHaveBeenCalledWith("task_decide",{
    run_id:"r1",task_id:"task-1",decision,revision:7,feedback:"",override_reason:"已复核门禁",
    ...(decision==="reroute"?{rework_reason:"修复渲染回归",escalate_tier:true}:{})
  }));
});

it("keeps a broken preferences file in Raw YAML until its repair is saved",async()=>{
  let saved=false;
  const {call}=mount({
    config_get:()=>saved?config:{...config,preferences:{raw_yaml:"[",error:"invalid YAML",parsed:null}},
    config_preview:args=>({valid:args.raw_preferences_yaml==="{}" || !!args.preferences_data}),
    config_save:()=>{saved=true;return {};}
  });
  click("策略配置");
  const raw=await screen.findByLabelText("preferences.yaml");
  expect(button("表单模式").matches(":disabled")).toBe(true);
  fireEvent.change(raw,{target:{value:"{}"}});
  expect(button("表单模式").matches(":disabled")).toBe(true);
  await waitFor(()=>expect(button("保存 preferences.yaml").matches(":disabled")).toBe(false));
  click("保存 preferences.yaml");await screen.findByRole("button",{name:"Raw YAML"});
  expect(call).toHaveBeenCalledWith("config_save",{target:"preferences",raw_yaml:"{}"});
});

it.each([false,true])("locks a broken machine file (broken at confirmation: %s)",async late=>{
  let broken=!late;
  const {call}=mount({config_get:()=>broken?{...config,machine:{parsed:null,error:"machine.yaml line 7"}}:config});
  click("策略配置");const selector=await screen.findByLabelText("写入沙箱");
  if(late){
    fireEvent.change(selector,{target:{value:"worktree_unconfined"}});
    click("保存 machine.yaml");broken=true;click("确认修改沙箱");
  }
  await screen.findByText("machine.yaml line 7");
  expect(selector.matches(":disabled")).toBe(true);
  expect(button("保存 machine.yaml").matches(":disabled")).toBe(true);
  expect(call).not.toHaveBeenCalledWith("config_save",expect.anything());
});

it("selects only CLI agents for machine sandbox edits",async()=>{
  mount({config_get:()=>config},{...snapshot,agents:[
    {...agent,agent_id:"builtin",executor:"native"},{...agent,agent_id:"native:review"},agent
  ]});
  click("策略配置");const selector=await screen.findByRole("combobox",{name:"智能体"}) as HTMLSelectElement;
  expect(Array.from(selector.options,option=>option.value)).toEqual(["builder"]);
  expect(selector.value).toBe("builder");
});

it("follows UTF-8 byte cursors forward and back and shows artifact errors",async()=>{
  const {open}=mount({task_detail:({diff_offset,include_diff,include_report})=>({
    task,last_seq:0,events:[],files:[{path:"unavailable.hlsl",exists:true,file_uri:null}],open_questions:[],
    diff:include_diff?{offset:diff_offset,text:"page "+diff_offset,next_offset:diff_offset===0?8191:16381,
      total_bytes:17000,has_more:diff_offset<16381,error:diff_offset===16381?"diff read failed":null}:null,
    report:include_report?{error:"report read failed"}:null
  })});
  click("Inspect");click("Diff & Files");await screen.findByText("page 0");
  expect(button("unavailable.hlsl").matches(":disabled")).toBe(true);
  click("unavailable.hlsl");expect(open).not.toHaveBeenCalled();
  click("下一页");await screen.findByText("page 8191");
  click("下一页");await screen.findByText("diff read failed");
  click("上一页");await screen.findByText("page 8191");
  click("上一页");await screen.findByText("page 0");
  click("Report");await screen.findByText("report read failed");
});

it.each([1,2])("replaces replayed events and resumes from the new cursor (attempt %i)",async attempt=>{
  let current={attempt:1,seq:9,summary:"旧事件"};
  const {call}=mount({task_detail:()=>({task:{...task,attempt:current.attempt},last_seq:current.seq,
    events:[{seq:current.seq,summary:current.summary}]})});
  click("Inspect");await screen.findByText("旧事件");
  current={attempt,seq:2,summary:"重放事件"};click("刷新详情");await screen.findByText("重放事件");
  expect(screen.queryByText("旧事件")).toBeNull();
  current={attempt,seq:3,summary:"后续事件"};click("刷新详情");await screen.findByText("后续事件");
  expect(call).toHaveBeenLastCalledWith("task_detail",expect.objectContaining({since_seq:2}));
  expect(screen.getByText("重放事件")).toBeTruthy();
});

it("recovers the beginning of a new attempt that already advanced past the old cursor",async()=>{
  let attempt=1;
  mount({task_detail:({since_seq})=>{
    const events=attempt===1?[{seq:1,summary:"旧事件"}]:[{seq:1,summary:"新起点"},{seq:2,summary:"新进展"}];
    return {task:{...task,attempt},last_seq:events.at(-1)!.seq,events:events.filter(event=>event.seq>since_seq)};
  }});
  click("Inspect");await screen.findByText("旧事件");attempt=2;click("刷新详情");
  await screen.findByText("新进展");
  expect(screen.getByText("新起点")).toBeTruthy();
  expect(screen.queryByText("旧事件")).toBeNull();
});

it.each([
  ["branch",{branch:"delivery/r1"}],["patch",{patch:"C:/runs/final.patch"}],
  ["apply",{applied_branch:"feature/r1",rollback_ref:"01234abc"}],["rollback",{restored_commit:"1234abcd"}],
  ["patch",{manifest:"C:/runs/manifest.json",snapshot:"C:/runs/snapshot"}],["rollback",{restored_files:0}]
] as const)("keeps the %s receipt after confirmation and snapshot refresh",async(mode,result)=>{
  const {call,open}=mount({run_action:args=>args.action==="apply_preview"?
    {diff_stat:"1 file changed",changed_files:[{path:"missing.hlsl",status:"D",file_uri:null}]}:result});
  if(mode==="rollback"){
    click("回滚");await waitFor(()=>expect(button("确认回滚").matches(":disabled")).toBe(false));click("确认回滚");
  } else {
    click("预览应用");await screen.findByText("1 file changed");
    expect(button("D missing.hlsl").matches(":disabled")).toBe(true);
    click("D missing.hlsl");expect(open).not.toHaveBeenCalled();
    fireEvent.change(screen.getByLabelText("交付模式"),{target:{value:mode}});click("确认应用");
  }
  await waitFor(()=>expect(screen.queryByRole("dialog")).toBeNull());
  await waitFor(()=>expect(call.mock.calls.filter(([name])=>name==="snapshot").length).toBeGreaterThan(1));
  for(const [key,value] of Object.entries(result)) expect(screen.getByRole("status").textContent).toContain(key+" · "+value);
});

it("shows native and running workers' states without a live snapshot",()=>{
  mount({}, {...snapshot,active_workers:[
    {...worker,live_state:null,is_native:true,agent_id:"native:review",family:"review",state:"prepared"},
    {...worker,live_state:null,task_id:"task-2"}
  ]});
  const cards=screen.getAllByRole("article");
  expect(within(cards[0]).getByText("native",{selector:"small"})).toBeTruthy();
  expect(within(cards[1]).getByText("running",{selector:"small"})).toBeTruthy();
});

it("keeps the HITL notify receipt visible when accepting a task switches the selected run",async()=>{
  const runB={...run,run_id:"r2",objective:"Next active run"};
  const taskB={...task,run_id:"r2",task_id:"task-b",goal:"Follow-up work"};
  let decided=false;
  const call=vi.fn(async(name:string,_args:Data={})=>{
    if(name==="snapshot") return decided?{...snapshot,runs:[run,runB],selected_run:{run:runB,tasks:[taskB],integrations:[],decisions:[],can_apply:false,can_rollback:false}}:{...snapshot,runs:[run,runB]};
    if(name==="task_detail") return {task,events:[],last_seq:0,files:[],checks:[],findings:[],open_questions:[]};
    if(name==="task_decide") { decided=true; return {ok:true,task_id:task.task_id,decision:"accept"}; }
    return {};
  });
  const transport=new MockTransport(call as MockTransport["call"],{...snapshot,runs:[run,runB]});
  const send=vi.spyOn(transport,"sendMessage").mockResolvedValue(true);
  render(<Dashboard transport={transport}/>);
  click("Inspect");fireEvent.click(await screen.findByRole("button",{name:"accept"}));click("提交决定");
  await screen.findByText("Follow-up work");
  const notify=await screen.findByRole("button",{name:/notify orchestrator|通知编排/i});
  expect(screen.getByText(/r1\s*\/\s*task-1/)).toBeTruthy();
  fireEvent.click(notify);
  await waitFor(()=>expect(send).toHaveBeenCalledWith(expect.stringContaining("r1")));
  expect(call.mock.calls.filter(([name])=>name==="task_decide")).toHaveLength(1);
});
