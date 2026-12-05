import { useEffect, useState } from "react";
import { Dialog, Grid, Select, Tags, useConsole, useRead } from "./shared";
import type { Data } from "./types";
const tiers=["fast","workhorse","flagship"], efforts=["","low","medium","high","xhigh","max"], roles=["explore","design","implement","verify_review","verify_ui"];
const choices={min_tier:tiers,min_effort:efforts,on_tier_floor_unmet:["fail","fallback"],on_effort_floor_unmet:["clamp_max","strict"],native_policy:["exempt_specialized","exempt_all","enforce"]};
export function Config() {
  const {transport}=useConsole(), [version,reload]=useState(0), config=useRead(()=>transport.call("config_get"),String(version));
  return config.value?<Editor key={version} config={config.value} reload={()=>reload(value=>value+1)}/>:<p role="status">{config.error || "读取配置…"}</p>;
}
function MapField({label,value,update}:{label:string;value:Data;update:(data:Data)=>void}) {
  const [name,type]=useState(""),[entry,edit]=useState("");
  return <fieldset><legend>{label}</legend>{Object.entries(value).map(([key,text])=><button key={key} onClick={()=>{const next={...value};delete next[key];update(next);}}>{key} · {String(text)} ×</button>)}<div className="toolbar"><input aria-label={label+" key"} placeholder="名称" value={name} onChange={e=>type(e.target.value)}/><input aria-label={label+" value"} placeholder="值" value={entry} onChange={e=>edit(e.target.value)}/><button disabled={!name.trim() || !entry.trim() || (label==="per_channel" && !/^[1-9]\d*$/.test(entry))} onClick={()=>{update({...value,[name.trim()]:label==="per_channel"?Number(entry):entry.trim()});type("");edit("");}}>添加</button></div></fieldset>;
}
function Editor({config,reload}:{config:Data;reload:()=>void}) {
  const {transport,perform,busy,snapshot}=useConsole(), prefs=config.preferences;
  const [machine,setMachine]=useState<Data>(config.machine);
  const prefsInvalid=Boolean(prefs.error) || !prefs.parsed;
  const [data,set]=useState<Data>(prefs.parsed || {}),[raw,setRaw]=useState(prefs.raw_yaml as string),[yaml,toggle]=useState(prefsInvalid);
  const sandboxAgents=snapshot.agents.filter(agent=>agent.executor!=="native" && !agent.agent_id.startsWith("native:")).map(agent=>agent.agent_id);
  const [denied,deny]=useState(""),[machineAgent,setAgent]=useState(sandboxAgents[0] || ""),[mode,setMode]=useState<string>(machine.parsed?.sandbox?.per_agent?.[machineAgent] || "native"),[confirm,setConfirm]=useState(false);
  const routing={...prefs.routing_policy,...data.routing}, concurrency=data.concurrency || {}, overrides=data.routing?.per_role || {}, sandbox=machine.parsed?.sandbox || {};
  const args=yaml?{raw_preferences_yaml:raw}:{preferences_data:data}, signature=JSON.stringify(args);
  const [preview,setPreview]=useState<{key:string;result?:Data;error?:string}>(), result=preview?.key===signature?preview:undefined;
  useEffect(()=>{let active=true;const timer=setTimeout(async()=>{try{const result=await transport.call("config_preview",args);if(active)setPreview({key:signature,result});}catch(reason){if(active)setPreview({key:signature,error:String(reason)});}},250);return ()=>{active=false;clearTimeout(timer);};},[transport,signature]);
  const patch=(key:string,value:unknown)=>set({...data,routing:{...data.routing,[key]:value}});
  const concurrencyError=!yaml && ["max_global","max_per_account"].some(key=>concurrency[key]!=null && (!Number.isInteger(concurrency[key]) || concurrency[key]<1)) ? "并发上限必须为正整数" : "";
  const locked=!!machine.has_active_unconfined_workers, agentMode=sandbox.per_agent?.[machineAgent] || "native";
  const rawDraft=yaml && raw!==prefs.raw_yaml && raw!==JSON.stringify(data,null,2);
  const machineError=machine.error || (!machine.parsed && "无法读取 machine.yaml");
  const sandboxLocked=locked || Boolean(machineError) || !sandboxAgents.length;
  const canSaveMachine=!sandboxLocked && sandboxAgents.includes(machineAgent) && mode!==agentMode && !busy;
  return <><header><h2>路由策略</h2><button disabled={prefsInvalid || rawDraft} onClick={()=>{if(!yaml) setRaw(JSON.stringify(data)===JSON.stringify(prefs.parsed || {})?prefs.raw_yaml:JSON.stringify(data,null,2));toggle(!yaml);}}>{yaml?"表单模式":"Raw YAML"}</button></header>
    {prefsInvalid?<p role="alert">{prefs.error} 请在 Raw YAML 模式修复并保存 preferences.yaml 后再切换表单。</p>:rawDraft && <small>保存或放弃 YAML 草稿后可切换表单。</small>}
    <small>{config.preferences_path}</small>{yaml?<label>preferences.yaml<textarea rows={14} value={raw} onChange={e=>setRaw(e.target.value)}/></label>:<>
    <div className="presets">{Object.entries(config.presets).map(([name,values])=><button key={name} aria-pressed={routing.preset===name} onClick={()=>set({...data,routing:{...data.routing,...values as Data,preset:name}})}>{name}<small>{(values as Data).min_tier}</small></button>)}</div><div className="fields">{Object.entries(choices).map(([key,options])=><Select key={key} label={key} value={routing[key] ?? options[0]} options={options} change={value=>patch(key,value || null)}/>)}</div>
    <details><summary>per_role</summary>{roles.map(role=><div className="role" key={role}><b>{role}</b>{Object.entries(choices).filter(([key])=>key!=="native_policy").map(([key,options])=><Select key={key} label={key} value={overrides[role]?.[key] || ""} options={["",...options.filter(Boolean)]} change={value=>patch("per_role",{...overrides,[role]:{...overrides[role],[key]:value || null}})}/>)}</div>)}</details>
    <fieldset><legend>denied_models</legend>{(routing.denied_models || []).map((model:string)=><button key={model} onClick={()=>patch("denied_models",routing.denied_models.filter((item:string)=>item!==model))}>{model} ×</button>)}<input aria-label="禁用模型" value={denied} onChange={e=>deny(e.target.value)}/><button disabled={!denied.trim()} onClick={()=>{patch("denied_models",[...new Set([...(routing.denied_models || []),denied.trim()])]);deny("");}}>添加模型</button></fieldset><MapField label="model_tiers" value={data.model_tiers || {}} update={model_tiers=>set({...data,model_tiers})}/>
    <h3>并发限制</h3><div className="fields">{["max_global","max_per_account"].map(key=><label key={key}>{key}<input type="number" min="1" value={concurrency[key] ?? snapshot.concurrency[key]} onChange={e=>set({...data,concurrency:{...concurrency,[key]:Number(e.target.value)}})}/></label>)}</div><MapField label="per_channel" value={concurrency.per_channel || {}} update={per_channel=>set({...data,concurrency:{...concurrency,per_channel}})}/></>}
    <section><h2>路由模拟 <small>Live dry-run</small></h2>{(concurrencyError || result?.error || result?.result?.error) && <p role="alert">{concurrencyError || result?.error || result?.result?.error}</p>}{!result && <small>验证中…</small>}<Grid rows={result?.result?.routes || []} columns={["role","risk","access","agent_id","model","tier","effort","provider_channel","degraded"]}/><Tags items={result?.result?.warnings || []}/></section>
    <footer><button disabled={busy || !!concurrencyError || !result?.result?.valid} onClick={()=>perform(async()=>{await transport.call("config_save",{target:"preferences",...(yaml?{raw_yaml:raw}:{data})});reload();})}>保存 preferences.yaml</button><button onClick={reload}>放弃更改</button></footer>
    <section className="sandbox"><h2>机器沙箱</h2><small>{config.machine_path}</small><p>read_only 始终使用 native 沙箱。</p>{locked && <aside>活动中的非受限 Worker 已锁定配置<Tags items={machine.active_unconfined_task_ids}/><button disabled={busy} onClick={()=>perform(async()=>setMachine((await transport.call("config_get")).machine))}>重新检查</button></aside>}
      {machineError && <p role="alert">{machineError}</p>}
      <fieldset disabled={sandboxLocked}><Select label="智能体" value={machineAgent} options={sandboxAgents} change={value=>{setAgent(value);setMode(sandbox.per_agent?.[value] || "native");}}/><p>当前模式 · {agentMode}</p><Select label="写入沙箱" value={mode} options={["native","worktree_unconfined"]} change={setMode}/><button disabled={!canSaveMachine} onClick={()=>setConfirm(true)}>保存 machine.yaml</button></fieldset></section>
    {confirm && <Dialog title="确认安全边界变更" close={()=>setConfirm(false)}><p>{machineAgent} · {agentMode} → {mode}</p><p>worktree_unconfined 允许写入任务在供应商 OS 沙箱之外执行。</p><button disabled={!canSaveMachine} onClick={()=>perform(async()=>{const {machine:current}=await transport.call("config_get");
      if(current.error || !current.parsed){setMachine(current);setConfirm(false);return;}
      if(current.has_active_unconfined_workers){setMachine(current);setConfirm(false);throw Error("活动 Worker 已锁定机器配置");}
      const parsed=current.parsed, next={...parsed,sandbox:{...parsed.sandbox,per_agent:{...parsed.sandbox?.per_agent,[machineAgent]:mode}}};
      await transport.call("config_save",{target:"machine",data:next,confirm_unconfined:true});
      setMachine({...current,parsed:next});setConfirm(false);})}>确认修改沙箱</button></Dialog>}</>;
}
