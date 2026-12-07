import { useEffect, useState } from "react";
import { Dialog, FileButton, Grid, Tags, entries, useConsole } from "./shared";
import type { Data } from "./types";
export function Agents() {
  const {snapshot,transport,perform,busy}=useConsole(), [job,setJob]=useState(""),[finished,finish]=useState("");
  const [status,report]=useState<Data>({});
  useEffect(()=>{if(!job) return;let active=true,timer:ReturnType<typeof setTimeout>;report({status:"running"});
    async function poll() {try {const next=await transport.call("agent_action",{action:"poll_job",job_id:job});if(!active)return;report(next);if(next.status==="running")timer=setTimeout(poll,1000);else finish(job);}
      catch(reason){if(active){report({error:String(reason)});finish(job);}}}
    void poll();return ()=>{active=false;clearTimeout(timer);};
  },[transport,job]);
  const action=(name:string,agent_id?:string)=>perform(async()=>{const result=await transport.call("agent_action",{action:name,...(agent_id?{agent_id}:{})});if(name==="start_probe")setJob(result.job_id);});
  return <><header><h2>智能体健康</h2><div className="toolbar"><button disabled={busy} onClick={()=>action("refresh")}>刷新清单</button><button disabled={busy || !!job && job!==finished} onClick={()=>action("start_probe")}>Doctor --probe</button><button disabled={busy} onClick={()=>action("reset_breaker")}>重置全部熔断器</button></div></header>{job && <aside role="status">Probe · {status.status} {status.error} <small>{status.started_at} {status.finished_at}</small>{status.result && <details><summary>探测结果</summary><pre>{JSON.stringify(status.result,null,2)}</pre></details>}</aside>}
    <div className="cards">{snapshot.agents.map(agent=><article key={agent.agent_id}><header><div><small>{agent.family} · {agent.agent_id}</small><h3>{agent.display_name}</h3></div><button disabled={busy} onClick={()=>action("toggle_disabled",agent.agent_id)}>{agent.disabled?"启用":"停用"}</button></header><Tags items={[agent.health,agent.auth_state,agent.version,agent.sandbox_mode]}/>
      <h4>Tier Inventory</h4>{agent.tiers.map(tier=><div key={tier.tier}><b>{tier.tier} {tier.blocked && "[blocked]"}</b><Grid rows={tier.models.map((model:Data)=>({...model,credential:"credential="+model.credential,denied:model.denied?"denied":"—"}))} columns={["slug","channel","family","tier_src","credential","denied"]}/></div>)}
      <h4>Mode Probe</h4><Grid rows={entries(agent.probes,"mode")} columns={["mode","status","sandbox_mode","reason","remediation"]}/><h4>Scorecard</h4><Grid rows={entries(agent.scorecard,"role")} columns={["role","passed","total","avg_duration_s"]}/>
      <h4>Circuit Breakers</h4><Grid rows={agent.breakers} columns={["key","state","reason","cooldown_until","remediation"]}/>{agent.breakers.length>0 && <button disabled={busy} onClick={()=>action("reset_breaker",agent.agent_id)}>重置此智能体熔断器</button>}</article>)}</div></>;
}
function missionUri(path:string) {
  if (/^file:\/\//i.test(path)) return path;
  const normalized=path.replaceAll("\\","/"), encoded=normalized.split("/").map(part=>/^[a-z]:$/i.test(part)?part:encodeURIComponent(part)).join("/");
  return normalized.startsWith("//")?"file:"+encoded:"file://"+(normalized.startsWith("/")?"":"/")+encoded;
}
export function Ops() {
  const {snapshot,transport,busy,perform,jump}=useConsole(),[clean,confirm]=useState<{projectRoot?:string}>(),{telemetry,audit}=snapshot;
  const projectRoot=snapshot.selected_run?.run.project_root;
  return <><h2>跨项目运行</h2>{snapshot.runs.map(run=><article key={run.run_id}><small>{run.project_root} · {run.updated_at}</small><h3>{run.objective}</h3><footer><button onClick={()=>jump(run.run_id)}>{run.status} · 查看运行</button>{run.mission_ref && <FileButton uri={missionUri(run.mission_ref)}>MISSION.md</FileButton>}</footer></article>)}
    <h2>遥测</h2><Grid rows={[telemetry.totals]} columns={["count","succeeded","avg_duration_s"]}/><Grid rows={telemetry.by_agent} columns={["agent_id","family","count","succeeded","avg_duration_s"]}/>
    <section><h2>质量审计与晋升建议 <small>只读建议 · advisory_only</small></h2>
      {!audit ? <small>审计数据暂不可用</small> : !audit.ok ? <p role="alert">{audit.error || "审计读取失败"}</p> : <>
        {audit.repo && <small>Scope · {audit.repo}</small>}
        <Grid rows={[audit.metrics]} columns={["total_runs","total_executed_tasks","total_write_tasks","total_review_tasks","first_pass_yield","retry_heal_rate","review_rejection_rate","budget_exceeded_rate","repeated_finding_count"]}/>
        <h3>晋升告警</h3>
        <Grid rows={audit.promotion_alerts} columns={["pattern_key","severity","category","occurrences","summary","suggested_check","source","last_run_id"]}/>
      </>}
    </section>
    <section><h2>Worktrees</h2><Grid rows={[telemetry.worktrees]} columns={["root","count","cleanable_count","approx_mb"]}/><button disabled={!telemetry.worktrees.cleanable_count && !projectRoot} onClick={()=>confirm({projectRoot})}>清理工作树</button></section><h2>环境路径</h2><dl>{Object.entries(snapshot.paths).map(([key,value])=><div key={key}><dt>{key}</dt><dd>{value}</dd></div>)}</dl>
    {clean && <Dialog title="确认清理工作树" close={()=>confirm(undefined)}><p>默认工作树目录 {telemetry.worktrees.root} · {telemetry.worktrees.cleanable_count} 个可清理工作树</p>
      {clean.projectRoot && <p>同时清理项目 {clean.projectRoot} 对应的工作树目录。</p>}
      <button disabled={busy} onClick={()=>perform(async()=>{await transport.call("run_action",{action:"clean_worktrees",confirm:true,project_root:clean.projectRoot});confirm(undefined);})}>确认清理</button></Dialog>}</>;
}
