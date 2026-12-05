import { useEffect, useRef, useState } from "react";
import { Dialog, FileButton, Grid, Select, Tags, format, useConsole, useRead } from "./shared";
import type { Data, Rows } from "./types";
const phases=["claiming","worktree","hydrating","running","verifying"], panels=["Timeline","Diff & Files","Report","Brief & Locks"];
type Target={run_id:string;task_id:string};
type DeliveryNotice={onDelivery:(receipt:string)=>void};
export function Monitor({onDelivery}:DeliveryNotice) {
  const {snapshot}=useConsole(), selected=snapshot.selected_run;
  const [target,inspect]=useState<Target>(), [filter,setFilter]=useState("全部"), [query,search]=useState(""), [action,confirm]=useState("");
  return <><h2>活跃智能体 <small>{snapshot.active_workers.length}</small></h2><div className="cards">{snapshot.active_workers.map(worker=>{
    const live=worker.live_state, phase=live?.phase || (worker.is_native?"native":worker.state);
    const step=live?.phase==="finished"?phases.length:phases.indexOf(live?.phase);
    return <article key={worker.run_id+worker.task_id}><header><h3>{worker.agent_id}</h3><small>{worker.family}</small></header><Tags items={[worker.model,worker.tier,worker.effort,worker.sandbox_mode]}/>
      <small>{phase}</small><div className="phases" aria-label={phase}>{phases.map((name,index)=><i title={name} data-on={index<=step} key={name}/>)}</div><p>{live?.activity || "等待活动"}</p><small>{live?.elapsed_s || 0}s · {live?.tool_use_count || 0} tools</small><Tags items={worker.write_scope}/>
      <footer><button onClick={()=>inspect({run_id:worker.run_id,task_id:worker.task_id})}>Inspect</button><button onClick={()=>{inspect({run_id:worker.run_id,task_id:worker.task_id});confirm("cancel");}}>Cancel</button></footer></article>;
  })}</div>{!snapshot.active_workers.length && <p className="empty">当前没有活跃 Worker</p>}
  {selected && <><header><h2>任务流水线</h2><input aria-label="搜索任务" placeholder="任务、角色或智能体" value={query} onChange={e=>search(e.target.value)}/><Select label="状态" value={filter} options={["全部",...new Set(selected.tasks.map(task=>task.state))]} change={setFilter}/></header>{selected.tasks.filter(task=>(filter==="全部" || task.state===filter) && [task.task_id,task.goal,task.role,task.agent_id].join(" ").toLowerCase().includes(query.toLowerCase())).map(task=><button className="task" key={task.task_id} onClick={()=>inspect({run_id:selected.run.run_id,task_id:task.task_id})}><span><small>{task.role} · {task.task_id}</small><b>{task.goal}</b></span><span>{task.state} ›</span></button>)}
    <section><h2>集成与交付</h2><small>{selected.run.integration_branch}</small><Grid rows={selected.integrations} columns={["seq","task_id","status","commit_sha","detail"]}/><footer><button disabled={!selected.can_apply} onClick={()=>confirm("apply")}>预览应用</button><button disabled={!selected.can_rollback} onClick={()=>confirm("rollback")}>回滚</button></footer></section></>}
  {target && <Inspector key={JSON.stringify([target.run_id,target.task_id])} target={target} cancel={action==="cancel"} close={()=>{inspect(undefined);confirm("");}}/>}{selected && ["apply","rollback"].includes(action) && <RunModal run={selected.run.run_id} action={action} close={()=>confirm("")} onDelivery={onDelivery}/>}</>;
}
function RunModal({run,action,close,onDelivery}:{run:string;action:string;close:()=>void} & DeliveryNotice) {
  const {transport,perform,busy}=useConsole(), [mode,setMode]=useState("apply");
  const preview=useRead(()=>action==="apply"?transport.call("run_action",{action:"apply_preview",run_id:run}):Promise.resolve<Data>({}),run+action);
  const deliver=()=>perform(async()=>{
    const result=await transport.call("run_action",{run_id:run,action,confirm:true,...(action==="apply"?{mode}:{})});
    const fields=["branch","patch","manifest","snapshot","applied_branch","rollback_ref","restored_commit","restored_files"];
    const lines=fields.filter(key=>result[key]!=null).map(key=>key+" · "+result[key]);
    onDelivery([run+" · "+(action==="apply"?mode:action)+" 已完成",...lines].join("\n"));
    close();
  });
  return <Dialog title={action==="apply"?"应用预览":"确认回滚"} close={close}><p>{run}</p>{action==="apply" && <><Select label="交付模式" value={mode} change={setMode} options={["apply","branch","patch"]}/><pre>{preview.error || preview.value?.diff_stat || "等待读取差异…"}</pre>{preview.value && <dl>{["project_root","integration_branch","base_commit","workspace_clean","apply_lock_holder"].map(key=><div key={key}><dt>{key}</dt><dd>{format(preview.value![key])}</dd></div>)}</dl>}{preview.value?.changed_files.map((file:Data)=><FileButton key={file.path} uri={file.file_uri} disabled={!file.file_uri}>{file.status} {file.path}</FileButton>)}</>}
    {action==="rollback" && <p>将撤销此运行已应用的变更。</p>}<footer><button onClick={close}>返回</button><button disabled={busy || !preview.value} onClick={deliver}>确认{action==="apply"?"应用":"回滚"}</button></footer></Dialog>;
}
function Inspector({target,cancel,close}:{target:Target;cancel:boolean;close:()=>void}) {
  const {transport,interval,perform,busy}=useConsole(), [panel,setPanel]=useState(panels[0]), [refresh,reload]=useState(0), [filter,setFilter]=useState("");
  const [diffOffsets,setDiffOffsets]=useState([0]), offset=diffOffsets[diffOffsets.length-1];
  const [decision,choose]=useState(cancel?"cancel":""),[revision,pin]=useState<number>();
  const [feedback,setFeedback]=useState(""),[agent,setAgent]=useState("");
  const timeline=useRef({attempt:0,seq:0,events:[] as Rows}), [detail,setDetail]=useState<Data>(), [error,setError]=useState("");
  useEffect(()=>{
    let active=true,timer:ReturnType<typeof setTimeout>;
    async function load() { try {
      const previous=timeline.current;
      const read=(since_seq:number)=>transport.call("task_detail",{...target,since_seq,include_diff:panel===panels[1],include_report:panel===panels[2],diff_offset:offset,diff_limit:8192});
      let data=await read(previous.seq);
      // A newer attempt may already have passed the old cursor and returned only its tail.
      if(active && previous.seq>0 && previous.attempt!==data.task.attempt && data.last_seq>=previous.seq) data=await read(0);
      if(active){
        if(cancel) pin(pinned=>pinned ?? data.task.revision);
        const reset=previous.attempt!==data.task.attempt || data.last_seq<previous.seq;
        timeline.current={attempt:data.task.attempt,seq:data.last_seq,events:reset?data.events:
          [...previous.events,...data.events.filter((event:Data)=>event.seq>previous.seq)]};
        setDetail(data);setError("");
      }
    } catch(reason){if(active)setError(String(reason));} if(active && interval) timer=setTimeout(load,interval); }
    void load();return ()=>{active=false;clearTimeout(timer);};
  },[transport,target,panel,offset,interval,cancel,refresh]);
  const task=detail?.task, diff=detail?.diff;
  return <Dialog drawer title={target.task_id} close={close}><header><h3>{task?.goal}</h3><button onClick={()=>reload(value=>value+1)}>刷新详情</button></header><nav>{panels.map(name=><button key={name} aria-current={panel===name?"page":undefined} onClick={()=>setPanel(name)}>{name}</button>)}</nav>{error && <p role="alert">{error}</p>}
    {panel===panels[0] && <><input aria-label="过滤事件" placeholder="过滤事件" value={filter} onChange={e=>setFilter(e.target.value)}/><Grid rows={timeline.current.events.filter(event=>JSON.stringify(event).toLowerCase().includes(filter.toLowerCase()))} columns={["seq","ts","kind","tool","summary","detail"]}/></>}
    {panel===panels[1] && <>{detail?.files.map((file:Data)=><FileButton key={file.path} uri={file.file_uri} disabled={!file.exists || !file.file_uri}>{file.path}</FileButton>)}
      {diff?.error?<p role="alert">{diff.error}</p>:<pre>{diff?.text.split("\n").map((line:string,index:number)=><div key={index} className={line.startsWith("+")?"added":line.startsWith("-")?"removed":""}>{line || " "}</div>)}</pre>}
      <footer><button disabled={diffOffsets.length===1} onClick={()=>setDiffOffsets(diffOffsets.slice(0,-1))}>上一页</button><small>{offset} / {diff?.total_bytes ?? 0} B</small>
        <button disabled={!diff?.has_more || diff.offset!==offset} onClick={()=>setDiffOffsets([...diffOffsets,diff.next_offset ?? offset+8192])}>下一页</button></footer></>}
    {panel===panels[2] && <>{detail?.report?.error?<p role="alert">{detail.report.error}</p>:<pre>{detail?.report?.text}</pre>}<Grid rows={detail?.findings || []} columns={["severity","location","message"]}/><h3>待确认</h3><pre>{detail?.open_questions.join("\n")}</pre><Grid rows={detail?.checks || []} columns={["command","passed","excerpt"]}/></>}
    {panel===panels[3] && <><pre>{format(detail?.brief)}</pre><h3>写入与租约</h3><Tags items={[...(task?.write_scope || []),...(task?.scope_leases || [])]}/></>}
    {task && <footer className="decisions"><small>Revision {task.revision}</small>{task.allowed_actions.map((name:string)=><button key={name} onClick={()=>{pin(task.revision);choose(name);}}>{name}</button>)}</footer>}
    {decision && task && <Dialog title={"确认 "+decision} close={()=>choose("")}><p>{target.task_id} · Revision {revision ?? task.revision}</p>
      <form key={decision} onSubmit={event=>{
        event.preventDefault();
        if(busy || !task.allowed_actions.includes(decision)) return;
        const fields=new FormData(event.currentTarget);
        const args:Data={...target,revision:revision ?? task.revision,decision,feedback:fields.get("feedback")};
        for(const key of ["override_reason","reroute_agent","rework_reason"]){
          const value=fields.get(key)?.toString().trim();
          if(value) args[key]=value;
        }
        if(fields.has("escalate_tier")) args.escalate_tier=true;
        perform(async()=>{await transport.call("task_decide",args);close();});
      }}>
        <label>反馈<textarea name="feedback" value={feedback} onChange={e=>setFeedback(e.target.value)}/></label>
        {["accept","continue","reroute"].includes(decision) && <label>审计覆盖原因 override_reason<input name="override_reason" placeholder="越过门禁或连续失败限制时必填"/></label>}
        {decision==="reroute" && <><label>目标智能体<input name="reroute_agent" value={agent} onChange={e=>setAgent(e.target.value)}/></label><label>返工原因 rework_reason<input name="rework_reason"/></label>
          <label><input type="checkbox" name="escalate_tier"/> 升档重试 escalate_tier</label></>}
        <button disabled={busy || !task.allowed_actions.includes(decision)}>提交决定</button>
      </form></Dialog>}</Dialog>;
}
