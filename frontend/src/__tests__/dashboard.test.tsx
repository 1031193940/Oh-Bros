import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, Snapshot } from "../types";
beforeAll(()=>{HTMLDialogElement.prototype.showModal=function(){this.open=true;};HTMLDialogElement.prototype.close=function(){this.open=false;};});
afterEach(cleanup);
const run={run_id:"r1",objective:"Shader pipeline",status:"running",project_root:"C:/project",mission_ref:"C:/project/MISSION.md",updated_at:"now",integration_branch:"feature"};
const worker={run_id:"r1",task_id:"task-1",agent_id:"builder",family:"native",model:"alpha",tier:"fast",effort:"high",sandbox_mode:"native",write_scope:["src/**"],live_state:{phase:"running",activity:"检查材质",elapsed_s:4}};
const task={...worker,revision:7,state:"running",role:"implement",goal:"生成材质",allowed_actions:["accept","cancel"],scope_leases:[]};
const agent={...worker,display_name:"Builder",health:"healthy",auth_state:"ok",version:"1",disabled:false,probes:{},scorecard:{},breakers:[],tiers:[{tier:"fast",blocked:true,models:[{slug:"alpha",credential:"unknown",denied:true}]}]};
const snapshot:Snapshot={policy:{},paths:{},active_workers:[worker],selected_run:{run,tasks:[task],integrations:[],decisions:[],can_apply:true,can_rollback:true},agents:[agent],runs:[run],concurrency:{active_slots:1,max_global:3,max_per_account:1},summary_counts:{queued:0},telemetry:{totals:{},by_agent:[],worktrees:{cleanable_count:1}}};
const roles=["explore","design","implement","verify_review","verify_ui"];
const config={preferences:{parsed:{},raw_yaml:"{}",routing_policy:{}},machine:{parsed:{keep:123},active_unconfined_task_ids:["task-1"],has_active_unconfined_workers:false},presets:{default:{min_tier:"fast"},no_fast:{min_tier:"workhorse"},flagship:{min_tier:"flagship"}}};
function mount(replies:Record<string,(args:Data)=>Data>={}) {
  const call=vi.fn(async(name:string,args:Data={})=>name==="snapshot"?snapshot:replies[name]?.(args) ?? {});
  const transport=new MockTransport(call as MockTransport["call"],snapshot);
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
  expect(call).not.toHaveBeenCalledWith("run_action",expect.anything());click("确认清理");await waitFor(()=>expect(call).toHaveBeenCalledWith("run_action",{action:"clean_worktrees",confirm:true}));
});
