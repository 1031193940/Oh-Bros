import { useEffect, useRef, useState } from "react";
import { Dialog, FileButton, Grid, Select, Tags, format, useConsole, useRead } from "./shared";
import type { Data, DecisionReceipt, LivenessSnapshot, PhaseTimings, ReleaseGateView, Rows, TaskDetail, Worker } from "./types";
const phases=["claiming","worktree","hydrating","running","verifying"], panels=["Timeline","Diff & Files","Report","Brief & Locks"];
const BUCKET_LABELS:Record<string,string>={cli_running:"CLI 执行中",native_dispatched:"原生已派发",prepared_pending:"待派发"};
const FLAME_PHASES:readonly [keyof PhaseTimings,string,string][]=[
  ["worktree_s","wt","worktree"],["hydrate_s","hyd","hydrate"],["ttft_s","ttft","ttft"],
  ["agent_exec_s","exec","agent_exec"],["checks_s","chk","checks"],["integration_s","int","integration"],
  ["dead_air_s","dead","dead_air"],
];
type Target={run_id:string;task_id:string};
type DeliveryNotice={onDelivery:(receipt:string)=>void};
type FlameEntry={key:keyof PhaseTimings;short:string;label:string;value:number;barValue:number;title:string};
function positiveSeconds(raw:unknown):number {
  return typeof raw==="number" && Number.isFinite(raw) && raw>0?raw:0;
}
function phaseTimingEntries(timings?:PhaseTimings | null):FlameEntry[] {
  if(!timings || typeof timings!=="object") return [];
  const rawTtft=positiveSeconds(timings.ttft_s);
  const rawExec=positiveSeconds(timings.agent_exec_s);
  const ttftSeg=rawExec>0?Math.min(rawTtft,rawExec):rawTtft;
  const execSeg=Math.max(0,rawExec-ttftSeg);
  const items:FlameEntry[]=[];
  for(const [key,short,label] of FLAME_PHASES) {
    const value=positiveSeconds(timings[key]);
    if(value<=0) continue;
    let barValue=value;
    let title=`${String(key)}: ${value.toFixed(2)}s`;
    if(key==="ttft_s") {
      barValue=ttftSeg;
      title=`ttft_s: ${ttftSeg.toFixed(2)}s`;
    } else if(key==="agent_exec_s") {
      barValue=execSeg;
      title=ttftSeg>0?`agent_exec_s (post-TTFT): ${execSeg.toFixed(2)}s (total ${value.toFixed(2)}s)`:`agent_exec_s: ${value.toFixed(2)}s`;
    }
    items.push({key,short,label,value,barValue,title});
  }
  return items;
}
function hasPhaseTimings(timings?:PhaseTimings | null):boolean {
  if(!timings || typeof timings!=="object") return false;
  return phaseTimingEntries(timings).length>0 || Boolean(timings.process_warm_hit) || Boolean(timings.session_resume_hit);
}
function PhaseFlame({timings,compact}:{timings?:PhaseTimings | null;compact?:boolean}) {
  if(!timings || !hasPhaseTimings(timings)) return null;
  const entries=phaseTimingEntries(timings);
  const barEntries=entries.filter(item=>item.barValue>0);
  const sum=barEntries.reduce((acc,item)=>acc+item.barValue,0);
  return <span className={compact?"flame flame-compact":"flame"} data-telemetry="phase_timings">
    {barEntries.length>0 && <span className="flame-bar" aria-label="phase_timings">{barEntries.map(item=>{
      const weight=Math.max(1,Math.min(10,Math.round((item.barValue/(sum || 1))*10)));
      return <i key={String(item.key)} data-phase={item.label} data-weight={weight} title={item.title}/>;
    })}</span>}
    <span className="flame-legend">
      {entries.map(item=><small key={String(item.key)}>{item.short} {item.value.toFixed(1)}s</small>)}
      {timings.process_warm_hit && <span className="pill pill-warm" data-hit="process_warm_hit">warm</span>}
      {timings.session_resume_hit && <span className="pill pill-resume" data-hit="session_resume_hit">resume</span>}
    </span>
  </span>;
}
function workerBucket(worker:Worker):string {
  if(worker.worker_bucket) return worker.worker_bucket;
  if(worker.is_native) return worker.state==="running"?"native_dispatched":"prepared_pending";
  return "cli_running";
}
function livenessLabel(lv:LivenessSnapshot):string {
  let primary:string;
  if(lv.state==="stalled" || lv.verdict) primary=lv.verdict?`停滞 · ${lv.verdict}`:"停滞";
  else if(lv.state==="suspect") primary="疑似卡死";
  else if(lv.phase==="tool_wait") primary=lv.cpu_active?"本地工具活跃 (CPU/IO)":"等待工具执行";
  else if(lv.phase==="model_wait") {
    if(lv.tcp_established===true) primary="远端推理等待 (TCP)";
    else if(lv.tcp_established===false) primary="远端连接断开 (无 TCP)";
    else primary="模型推理等待";
  } else primary=lv.state || lv.phase || "active";
  const parts=[primary];
  if(typeof lv.silent_s==="number" && lv.silent_s>=1) parts.push(`静默 ${Math.round(lv.silent_s)}s`);
  if(lv.auto_resumed) parts.push("auto-resumed");
  return parts.join(" · ");
}
export function Monitor({onDelivery,onDecided}:DeliveryNotice & {onDecided:(receipt:DecisionReceipt)=>void}) {
  const {snapshot}=useConsole(), selected=snapshot.selected_run;
  const [target,inspect]=useState<Target>(), [filter,setFilter]=useState("全部"), [query,search]=useState(""), [action,confirm]=useState("");
  return <><h2>活跃智能体 <small>{snapshot.active_workers.length}</small></h2><div className="cards">{snapshot.active_workers.map(worker=>{
    const live=worker.live_state, phase=live?.phase || (worker.is_native?"native":worker.state);
    const step=live?.phase==="finished"?phases.length:phases.indexOf(live?.phase);
    const bucket=workerBucket(worker);
    const lv=live?.liveness && typeof live.liveness==="object"?live.liveness:null;
    return <article key={worker.run_id+worker.task_id}><header><h3>{worker.agent_id}</h3><span className="bucket" data-bucket={bucket}>{BUCKET_LABELS[bucket] ?? bucket}</span><small>{worker.family}</small></header><Tags items={[worker.model,worker.tier,worker.effort,worker.sandbox_mode]}/>
      <small>{phase}</small><div className="phases" aria-label={phase}>{phases.map((name,index)=><i title={name} data-on={index<=step} key={name}/>)}</div><p>{live?.activity || "等待活动"}</p>{lv && <div className="liveness" data-liveness-state={lv.state || "active"}>{livenessLabel(lv)}</div>}<small>{live?.elapsed_s || 0}s · {live?.tool_use_count || 0} tools</small><Tags items={worker.write_scope}/>
      <footer><button onClick={()=>inspect({run_id:worker.run_id,task_id:worker.task_id})}>Inspect</button><button onClick={()=>{inspect({run_id:worker.run_id,task_id:worker.task_id});confirm("cancel");}}>Cancel</button></footer></article>;
  })}</div>{!snapshot.active_workers.length && <p className="empty">当前没有活跃 Worker</p>}
  {selected && <><header><h2>任务流水线</h2><input aria-label="搜索任务" placeholder="任务、角色或智能体" value={query} onChange={e=>search(e.target.value)}/><Select label="状态" value={filter} options={["全部",...new Set(selected.tasks.map(task=>task.state))]} change={setFilter}/></header>{selected.tasks.filter(task=>(filter==="全部" || task.state===filter) && [task.task_id,task.goal,task.role,task.agent_id,task.lane,task.risk_effective,...(task.depends_on ?? [])].filter(Boolean).join(" ").toLowerCase().includes(query.toLowerCase())).map(task=>{
    const ratchets=Array.isArray(task.ratchet_events)?task.ratchet_events:[];
    const deps=Array.isArray(task.depends_on)?task.depends_on:[];
    const hasBadges=Boolean(task.lane || task.risk_effective || ratchets.length>0 || deps.length>0);
    return <button className="task" key={task.task_id} onClick={()=>inspect({run_id:selected.run.run_id,task_id:task.task_id})}><span className="task-main"><small>{task.role} · {task.task_id}</small><b>{task.goal}</b>{hasBadges && <span className="task-badges">{task.lane && <span className="pill pill-lane" data-lane={task.lane}>{task.lane}</span>}{task.risk_effective && <span className="pill pill-risk" data-risk-effective={task.risk_effective}>{task.risk_effective}</span>}{ratchets.length>0 && <span className="pill pill-ratchet">↑{ratchets.length} ratchet</span>}{deps.map(dep=><span className="pill pill-dep" data-depends-on={dep} key={dep}>↳ {dep}</span>)}</span>}<PhaseFlame timings={task.phase_timings} compact/></span><span>{task.state} ›</span></button>;
  })}
    <section><h2>集成与交付</h2><small>{selected.run.integration_branch}</small><Grid rows={selected.integrations} columns={["seq","task_id","status","commit_sha","detail"]}/><footer><button disabled={!selected.can_apply} onClick={()=>confirm("apply")}>预览应用</button><button disabled={!selected.can_rollback} onClick={()=>confirm("rollback")}>回滚</button></footer></section></>}
  {target && <Inspector key={JSON.stringify([target.run_id,target.task_id])} target={target} cancel={action==="cancel"} onDecided={onDecided} close={()=>{inspect(undefined);confirm("");}}/>}{selected && ["apply","rollback"].includes(action) && <RunModal run={selected.run.run_id} action={action} close={()=>confirm("")} onDelivery={onDelivery}/>}</>;
}
function RunModal({run,action,close,onDelivery}:{run:string;action:string;close:()=>void} & DeliveryNotice) {
  const {snapshot,transport,perform,busy}=useConsole(), [mode,setMode]=useState("apply"), [overrideReason,setOverrideReason]=useState("");
  const preview=useRead(()=>action==="apply"?transport.call("run_action",{action:"apply_preview",run_id:run}):Promise.resolve<Data>({}),run+action);
  const gate=(preview.value?.release_gate ?? snapshot.selected_run?.release_gate ?? null) as ReleaseGateView | null;
  const applyBlocked=action==="apply" && mode==="apply" && gate?.overridable===false;
  const deliver=()=>perform(async()=>{
    const trimmed=overrideReason.trim();
    const args:Data={run_id:run,action,confirm:true,...(action==="apply"?{mode}:{}),...(action==="apply" && mode==="apply" && trimmed?{override_reason:trimmed}:{})};
    const result=await transport.call("run_action",args);
    const fields=["branch","patch","manifest","snapshot","applied_branch","rollback_ref","restored_commit","restored_files"];
    const lines=fields.filter(key=>result[key]!=null).map(key=>key+" · "+result[key]);
    onDelivery([run+" · "+(action==="apply"?mode:action)+" 已完成",...lines].join("\n"));
    close();
  });
  return <Dialog title={action==="apply"?"应用预览":"确认回滚"} close={close}><p>{run}</p>{action==="apply" && <><Select label="交付模式" value={mode} change={setMode} options={["apply","branch","patch"]}/>
    {gate && <section className="gate"><h3>Release Gate · {gate.overridable?(gate.modes.apply.allowed?"通过":"需要覆盖原因"):"已阻断（不可覆盖）"}</h3>
      <Tags items={[`strict=${String(gate.strict)}`,`proof=${gate.proof_ok?"ok":"missing"}`,`review=${gate.review_ok?"ok":"missing"}`]}/>
      {gate.blocking_reasons.length>0 && <ul>{gate.blocking_reasons.map((item,index)=><li key={index}>{item}</li>)}</ul>}
      {gate.apply_override_reason && <small>历史覆盖原因 · {gate.apply_override_reason}</small>}</section>}
    {mode==="apply" && gate?.overridable!==false && <label>覆盖原因 override_reason<input type="text" value={overrideReason} onChange={e=>setOverrideReason(e.target.value)} placeholder="可选：人工复核豁免原因"/></label>}
    <pre>{preview.error || preview.value?.diff_stat || "等待读取差异…"}</pre>{preview.value && <dl>{["project_root","integration_branch","base_commit","workspace_clean","apply_lock_holder"].map(key=><div key={key}><dt>{key}</dt><dd>{format(preview.value![key])}</dd></div>)}</dl>}{preview.value?.changed_files.map((file:Data)=><FileButton key={file.path} uri={file.file_uri} disabled={!file.file_uri}>{file.status} {file.path}</FileButton>)}</>}
    {action==="rollback" && <p>将撤销此运行已应用的变更。</p>}<footer><button onClick={close}>返回</button><button disabled={busy || !preview.value || applyBlocked} onClick={deliver}>确认{action==="apply"?"应用":"回滚"}</button></footer></Dialog>;
}
function Inspector({target,cancel,onDecided,close}:{target:Target;cancel:boolean;onDecided:(receipt:DecisionReceipt)=>void;close:()=>void}) {
  const {transport,interval,perform,busy}=useConsole(), [panel,setPanel]=useState(panels[0]), [refresh,reload]=useState(0), [filter,setFilter]=useState("");
  const [diffOffsets,setDiffOffsets]=useState([0]), offset=diffOffsets[diffOffsets.length-1];
  const [decision,choose]=useState(cancel?"cancel":""),[revision,pin]=useState<number>();
  const [feedback,setFeedback]=useState(""),[agent,setAgent]=useState("");
  const timeline=useRef({attempt:0,seq:0,events:[] as Rows}), [detail,setDetail]=useState<TaskDetail>(), [error,setError]=useState("");
  useEffect(()=>{
    let active=true,timer:ReturnType<typeof setTimeout>;
    async function load() { try {
      const previous=timeline.current;
      const read=(since_seq:number)=>transport.call("task_detail",{...target,since_seq,include_diff:panel===panels[1],include_report:panel===panels[2],diff_offset:offset,diff_limit:8192});
      let data=await read(previous.seq);
      const attempt=data.task.attempt ?? 0;
      // A newer attempt may already have passed the old cursor and returned only its tail.
      if(active && previous.seq>0 && previous.attempt!==attempt && data.last_seq>=previous.seq) data=await read(0);
      if(active){
        const finalAttempt=data.task.attempt ?? 0;
        if(cancel) pin(pinned=>pinned ?? data.task.revision);
        const reset=previous.attempt!==finalAttempt || data.last_seq<previous.seq;
        timeline.current={attempt:finalAttempt,seq:data.last_seq,events:reset?data.events:
          [...previous.events,...data.events.filter((event:Data)=>event.seq>previous.seq)]};
        setDetail(data);setError("");
      }
    } catch(reason){if(active)setError(String(reason));} if(active && interval) timer=setTimeout(load,interval); }
    void load();return ()=>{active=false;clearTimeout(timer);};
  },[transport,target,panel,offset,interval,cancel,refresh]);
  const task=detail?.task, diff=detail?.diff;
  const budgetViolations:string[]=Array.isArray(detail?.budget_violations)?detail.budget_violations:[];
  const livenessItems:[string,string][]=[];
  if(detail?.liveness_diagnostics && typeof detail.liveness_diagnostics==="object") {
    const ld=detail.liveness_diagnostics;
    if(ld.verdict) livenessItems.push(["liveness_verdict",String(ld.verdict)]);
    if(ld.attribution) livenessItems.push(["liveness_attribution",String(ld.attribution)]);
    if(ld.phase) livenessItems.push(["liveness_phase",String(ld.phase)]);
    if(ld.silent_s!=null) livenessItems.push(["liveness_silent_s",`${String(ld.silent_s)}s`]);
    if(ld.tcp_established!=null) livenessItems.push(["tcp_established",String(ld.tcp_established)]);
    if(ld.auto_resumed) livenessItems.push(["auto_resumed","true"]);
    if(ld.stop_reason) livenessItems.push(["stop_reason",String(ld.stop_reason)]);
    if(ld.context_used!=null) livenessItems.push(["context_used",String(ld.context_used)]);
    if(ld.context_size!=null) livenessItems.push(["context_size",String(ld.context_size)]);
    if(ld.acp_fallback_to_cli) livenessItems.push(["acp_fallback_to_cli",String(ld.acp_fallback_to_cli)]);
  }
  const taskRatchets=Array.isArray(task?.ratchet_events)?task.ratchet_events:[];
  const taskDeps=Array.isArray(task?.depends_on)?task.depends_on:[];
  const taskHasTimings=hasPhaseTimings(task?.phase_timings);
  const hasTaskTelemetry=Boolean(task && (task.lane || task.risk_effective || taskRatchets.length>0 || taskDeps.length>0 || taskHasTimings));
  const hasGovernance=Boolean(hasTaskTelemetry || (detail && (detail.review_verdict || detail.review_target || detail.review_independence || budgetViolations.length || detail.diff_sha256 || detail.inner_heal_rounds!=null || detail.input_tokens!=null || detail.output_tokens!=null || detail.cost_usd!=null || livenessItems.length>0)));
  return <Dialog drawer title={target.task_id} close={close}><header><h3>{task?.goal}</h3><button onClick={()=>reload(value=>value+1)}>刷新详情</button></header><nav>{panels.map(name=><button key={name} aria-current={panel===name?"page":undefined} onClick={()=>setPanel(name)}>{name}</button>)}</nav>{error && <p role="alert">{error}</p>}
    {panel===panels[0] && <><input aria-label="过滤事件" placeholder="过滤事件" value={filter} onChange={e=>setFilter(e.target.value)}/><Grid rows={timeline.current.events.filter(event=>JSON.stringify(event).toLowerCase().includes(filter.toLowerCase()))} columns={["seq","ts","kind","tool","summary","detail"]}/></>}
    {panel===panels[1] && <>{(detail?.diff_sha256 || detail?.added_lines!=null || detail?.removed_lines!=null) && <dl className="meta">{detail?.diff_sha256 && <div><dt>diff_sha256</dt><dd>{detail.diff_sha256}</dd></div>}{(detail?.added_lines!=null || detail?.removed_lines!=null) && <div><dt>diff_lines</dt><dd>+{detail?.added_lines ?? 0} / -{detail?.removed_lines ?? 0}</dd></div>}</dl>}
      {(detail?.files ?? []).map((file:Data)=><FileButton key={file.path} uri={file.file_uri} disabled={!file.exists || !file.file_uri}>{file.path}</FileButton>)}
      {diff?.error?<p role="alert">{diff.error}</p>:<pre>{diff?.text.split("\n").map((line:string,index:number)=><div key={index} className={line.startsWith("+")?"added":line.startsWith("-")?"removed":""}>{line || " "}</div>)}</pre>}
      <footer><button disabled={diffOffsets.length===1} onClick={()=>setDiffOffsets(diffOffsets.slice(0,-1))}>上一页</button><small>{offset} / {diff?.total_bytes ?? 0} B</small>
        <button disabled={!diff?.has_more || diff.offset!==offset} onClick={()=>setDiffOffsets([...diffOffsets,diff?.next_offset ?? offset+8192])}>下一页</button></footer></>}
    {panel===panels[2] && <>{hasGovernance && <dl className="meta">
      {task?.lane && <div><dt>lane</dt><dd>{task.lane}</dd></div>}
      {task?.risk_effective && <div><dt>risk_effective</dt><dd>{task.risk_effective}</dd></div>}
      {taskRatchets.length>0 && <div><dt>ratchet_events</dt><dd>{taskRatchets.map(item=>item.trigger_id).join(", ")}</dd></div>}
      {taskDeps.length>0 && <div><dt>depends_on</dt><dd>{taskDeps.join(", ")}</dd></div>}
      {taskHasTimings && <div className="meta-wide"><dt>phase_timings</dt><dd><PhaseFlame timings={task?.phase_timings}/></dd></div>}
      {detail?.review_verdict && <div><dt>review_verdict</dt><dd>{detail.review_verdict}</dd></div>}
      {detail?.review_target && <div><dt>review_target</dt><dd>{detail.review_target}</dd></div>}
      {detail?.review_independence && <div><dt>review_independence</dt><dd>{detail.review_independence}</dd></div>}
      {budgetViolations.length>0 && <div><dt>budget_violations</dt><dd>{budgetViolations.join(", ")}</dd></div>}
      {detail?.diff_sha256 && <div><dt>diff_sha256</dt><dd>{detail.diff_sha256}</dd></div>}
      {detail?.inner_heal_rounds!=null && <div><dt>inner_heal_rounds</dt><dd>{detail.inner_heal_rounds}</dd></div>}
      {(detail?.input_tokens!=null || detail?.output_tokens!=null) && <div><dt>tokens</dt><dd>in {detail?.input_tokens ?? 0} / out {detail?.output_tokens ?? 0}</dd></div>}
      {detail?.cost_usd!=null && <div><dt>cost_usd</dt><dd>{detail.cost_usd}</dd></div>}
      {livenessItems.map(([key,value])=><div key={key}><dt>{key}</dt><dd>{value}</dd></div>)}
    </dl>}{detail?.report?.error?<p role="alert">{detail.report.error}</p>:<pre>{detail?.report?.text}</pre>}<Grid rows={detail?.findings || []} columns={["severity","location","message"]}/><h3>待确认</h3><pre>{(detail?.open_questions ?? []).join("\n")}</pre><Grid rows={detail?.checks || []} columns={["command","mode","baseline_exit_code","passed","excerpt"]}/></>}
    {panel===panels[3] && <>{(detail?.task_profile || detail?.competing_group) && <Tags items={[detail?.task_profile?`profile=${detail.task_profile}`:null,detail?.competing_group?`group=${detail.competing_group}`:null]}/>}{taskDeps.length>0 && <><h3>DAG 依赖 depends_on</h3><Tags items={taskDeps}/></>}{taskRatchets.length>0 && <><h3>风险棘轮 ratchet_events</h3><Grid rows={taskRatchets} columns={["trigger_id","old_risk","new_risk","detail"]}/></>}<pre>{format(detail?.brief)}</pre><h3>写入与租约</h3><Tags items={[...(task?.write_scope || []),...(task?.scope_leases || [])]}/></>}
    {task && <footer className="decisions"><small>Revision {task.revision}</small>{task.allowed_actions.map((name:string)=><button key={name} onClick={()=>{pin(task.revision);choose(name);}}>{name}</button>)}</footer>}
    {decision && task && <Dialog title={"确认 "+decision} close={()=>choose("")}><p>{target.task_id} · Revision {revision ?? task.revision}</p>
      <form key={decision} onSubmit={event=>{
        event.preventDefault();
        if(busy || !task.allowed_actions.includes(decision)) return;
        const fields=new FormData(event.currentTarget);
        const rev=revision ?? task.revision;
        const fb=fields.get("feedback");
        const args:Data={...target,revision:rev,decision,feedback:fb};
        for(const key of ["override_reason","reroute_agent","rework_reason"]){
          const value=fields.get(key)?.toString().trim();
          if(value) args[key]=value;
        }
        if(fields.has("escalate_tier")) args.escalate_tier=true;
        perform(async()=>{
          await transport.call("task_decide",args);
          const summary=`[Oh-Bros HITL] Task ${target.task_id} (run ${target.run_id}, rev ${rev}): decision=${decision} recorded.${typeof fb==="string" && fb.trim()?` Feedback: ${fb.trim()}`:""}`;
          onDecided({run_id:target.run_id,task_id:target.task_id,decision,revision:rev,message:summary});
          close();
        });
      }}>
        <label>反馈<textarea name="feedback" value={feedback} onChange={e=>setFeedback(e.target.value)}/></label>
        {["accept","continue","reroute"].includes(decision) && <label>审计覆盖原因 override_reason<input name="override_reason" placeholder="越过门禁或连续失败限制时必填"/></label>}
        {decision==="reroute" && <><label>目标智能体<input name="reroute_agent" value={agent} onChange={e=>setAgent(e.target.value)}/></label><label>返工原因 rework_reason<input name="rework_reason"/></label>
          <label><input type="checkbox" name="escalate_tier"/> 升档重试 escalate_tier</label></>}
        <button disabled={busy || !task.allowed_actions.includes(decision)}>提交决定</button>
      </form></Dialog>}</Dialog>;
}
