import { useCallback, useEffect, useRef, useState } from "react";
import { Console } from "./shared";
import type { OhBrosTransport } from "./transport";
import type { DecisionReceipt, Snapshot, Tab } from "./types";
import { Monitor } from "./Monitor";
import { Agents, Ops } from "./Operations";
import { Config } from "./Config";
const tabs = {monitor:"实时监控",agents:"智能体",config:"策略配置",ops:"运维"};
export function Dashboard({transport}:{transport:OhBrosTransport}) {
  const [snapshot,setSnapshot] = useState<Snapshot>(), [ready,setReady] = useState(false), [run,selectRun] = useState(""), [tab,setTab] = useState<Tab>("monitor");
  const [paused,pause] = useState(false), [refresh,requestRefresh] = useState(0), [message,error] = useState(""), [busy,setBusy] = useState(false);
  const [receipt,setReceipt]=useState("");
  const [decisionReceipt,setDecisionReceipt]=useState<DecisionReceipt|null>(null);
  const [notifyState,setNotifyState]=useState<"idle"|"sending"|"sent"|"failed">("idle");
  const [notifyNotice,setNotifyNotice]=useState("");
  const lastSnapshotRequest = useRef(""), sequence = useRef(0), locked = useRef(false), choice = useRef<string|undefined>(undefined);
  const receiptSeq = useRef(0), sendingReceipt = useRef(0);
  const select = (id:string) => { sequence.current++; choice.current = id; selectRun(id); };
  const recordDecision = useCallback((next:DecisionReceipt)=>{ receiptSeq.current++; sendingReceipt.current=0; setDecisionReceipt(next); setNotifyState("idle"); setNotifyNotice(""); },[]);
  const dismissDecision = useCallback(()=>{ receiptSeq.current++; sendingReceipt.current=0; setDecisionReceipt(null); setNotifyState("idle"); setNotifyNotice(""); },[]);
  async function notifyOrchestrator() {
    const token = receiptSeq.current;
    if (!decisionReceipt || notifyState==="sending" || notifyState==="sent" || sendingReceipt.current===token) return;
    sendingReceipt.current = token;
    setNotifyState("sending");
    try {
      const ok = await transport.sendMessage(decisionReceipt.message);
      if (receiptSeq.current !== token) return;
      if (ok) { setNotifyState("sent"); setNotifyNotice("已通知编排器继续推进任务。"); }
      else { setNotifyState("failed"); setNotifyNotice("宿主当前不支持直接消息通知；决定已保存，可手动通知编排器或点击重试。"); }
    } catch (reason) {
      if (receiptSeq.current !== token) return;
      setNotifyState("failed");
      setNotifyNotice(`通知编排器失败（${String(reason)}）；决定已保存，可仅重试通知。`);
    } finally {
      if (sendingReceipt.current === token) sendingReceipt.current = 0;
    }
  }
  useEffect(()=>{
    let active = true;
    transport.connect({input:args=>{if(active){if(args.run_id) select(args.run_id); if(Object.hasOwn(tabs,args.tab)) setTab(args.tab);}},
      snapshot:value=>{if(active && (!choice.current || value.selected_run?.run.run_id===choice.current)){sequence.current++;setSnapshot(value);if(value.initial_tab && Object.hasOwn(tabs,value.initial_tab)) setTab(value.initial_tab);}},
      error:text=>{if(active) error(text);}
    }).then(()=>{if(active) setReady(true);}).catch(reason=>{if(active) error(String(reason));});
    return ()=>{active=false;receiptSeq.current++;sendingReceipt.current=0;transport.close();};
  },[transport]);
  const interval = paused ? 0 : (snapshot?.active_workers.length || snapshot?.concurrency.queued_count) ? 1500 : 8000;
  useEffect(()=>{
    if (!ready) return; let active=true, timer:ReturnType<typeof setTimeout>;
    async function poll() {
      const current=++sequence.current;
      try { const value=await transport.call("snapshot",run?{run_id:run}:{}); if(active && current===sequence.current) setSnapshot(value); }
      catch(reason) { if(active && current===sequence.current) error(String(reason)); }
      if(active && interval) timer=setTimeout(poll,interval);
    }
    const key=JSON.stringify([run,refresh]);
    if(interval || key!==lastSnapshotRequest.current) {lastSnapshotRequest.current=key;void poll();}
    return ()=>{active=false;clearTimeout(timer);};
  },[transport,run,ready,interval,refresh]);
  const perform=useCallback(async (work:()=>Promise<void>)=>{if(locked.current) return; locked.current=true;setBusy(true);error("");
    try { await work();requestRefresh(value=>value+1); } catch(reason){error(String(reason));} finally{locked.current=false;setBusy(false);}
  },[]);
  const jump=(id:string)=>{select(id);setTab("monitor");};
  return <><header className="mast"><div className="brand"><b>OB</b><h1>Oh-Bros <small>调度台</small></h1></div>{snapshot && <button className={snapshot.policy.error?"danger":"policy"} title={snapshot.policy.error || JSON.stringify(snapshot.policy.compact)} onClick={()=>setTab("config")}>{snapshot.policy.error?"配置错误":snapshot.policy.full?.preset || "路由策略"} ↗</button>}</header>
    {message && <aside role="alert">{message}<button onClick={()=>error("")} aria-label="关闭提示">×</button></aside>}
    {receipt && <section role="status"><header><h2>交付回执</h2><button aria-label="关闭回执" onClick={()=>setReceipt("")}>×</button></header><pre>{receipt}</pre></section>}
    {decisionReceipt && <section className="hitl" aria-live="polite"><header><h3>决定已保存 · {decisionReceipt.run_id} / {decisionReceipt.task_id} ({decisionReceipt.decision})</h3><button aria-label="关闭决策提示" onClick={dismissDecision}>×</button></header>
      {notifyNotice && <p className={notifyState==="failed"?"warn":""}>{notifyNotice}</p>}
      <footer><button disabled={notifyState==="sending" || notifyState==="sent"} onClick={()=>void notifyOrchestrator()}>{notifyState==="sent"?"已通知编排器":notifyState==="failed"?"重试通知编排器":"通知编排器"}</button></footer></section>}
    {!snapshot ? <p role="status">{ready?"正在读取运行状态…":"正在连接宿主…"}</p> : <Console.Provider value={{transport,snapshot,busy,interval,jump,perform,error,message}}>
      <section className="overview"><div><small>活跃 Workers</small><strong>{snapshot.active_workers.length}</strong></div><div><small>并发槽位</small><strong>{snapshot.concurrency.active_slots} <em>/ {snapshot.concurrency.max_global}</em></strong><meter min={0} max={snapshot.concurrency.max_global || 1} value={snapshot.concurrency.active_slots}/></div><div><small>排队中</small><strong>{snapshot.summary_counts.queued}</strong></div></section>
      <div className="toolbar"><select aria-label="选择运行" value={run || snapshot.selected_run?.run.run_id || ""} onChange={event=>select(event.target.value)}><option value="">最近运行</option>{snapshot.runs.map(item=><option key={item.run_id} value={item.run_id}>{item.objective || item.run_id}</option>)}</select><button onClick={()=>pause(!paused)}>{paused?"恢复轮询":"暂停 · "+interval/1000+"s"}</button><button onClick={()=>requestRefresh(value=>value+1)}>刷新</button></div>
      <nav>{Object.entries(tabs).map(([key,label])=><button aria-current={key===tab?"page":undefined} key={key} onClick={()=>setTab(key as Tab)}>{label}</button>)}</nav>
      {tab==="monitor"?(run && snapshot.selected_run?.run.run_id!==run?<p>正在切换运行…</p>:<Monitor key={run || snapshot.selected_run?.run.run_id} onDelivery={setReceipt} onDecided={recordDecision}/>):tab==="agents"?<Agents/>:tab==="config"?<Config/>:<Ops/>}
    </Console.Provider>}</>;
}
