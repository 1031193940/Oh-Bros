import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import type { OhBrosTransport } from "./transport";
import type { Data, Rows, Snapshot } from "./types";
export const Console = createContext<{
  transport:OhBrosTransport; snapshot:Snapshot; busy:boolean; interval:number; jump:(id:string)=>void;
  message:string; perform:(work:()=>Promise<void>)=>void; error:(message:string)=>void;
}>(null!);
export const useConsole = () => useContext(Console);
export function useRead<T>(read:()=>Promise<T>, key:string, interval = 0):{value?:T;error?:string} {
  const [result, set] = useState<{key:string; value?:T; error?:string}>();
  const latest = useRef(read); latest.current = read;
  useEffect(() => {
    let active = true, timer:ReturnType<typeof setTimeout>;
    async function fetch() {
      try { const value = await latest.current(); if (active) set({key,value}); }
      catch (error) { if (active) set({key,error:String(error)}); }
      if (active && interval) timer = setTimeout(fetch,interval);
    }
    if (key) void fetch(); return () => { active = false; clearTimeout(timer); };
  }, [key,interval]);
  return result?.key === key ? result : {};
}
export const format = (value:unknown):string => value == null ? "—" : typeof value === "object" ? JSON.stringify(value,null,2) : String(value);
export function Grid({rows, columns}:{rows:Rows; columns:string[]}) {
  return rows.length ? <div className="scroll"><table><thead><tr>{columns.map(key=><th key={key}>{key}</th>)}</tr></thead><tbody>{rows.map((row,index)=><tr key={index}>{columns.map(key=><td key={key}>{format(row[key])}</td>)}</tr>)}</tbody></table></div> : <small>暂无记录</small>;
}
export function Tags({items}:{items:(string|null|undefined)[]}) { return <div className="tags">{items.filter(Boolean).map((item,index)=><span key={index}>{item}</span>)}</div>; }
export function FileButton({uri,children,disabled}:{uri:string; children:ReactNode; disabled?:boolean}) {
  const {transport,error} = useConsole();
  return <button disabled={disabled} onClick={()=>void transport.openFile(uri).then(ok=>{if (!ok) error("宿主无法打开文件 · " + uri);}).catch(reason=>error(String(reason)))}>{children}</button>;
}
export function Dialog({title,close,children,drawer}:{title:string; close:()=>void; children:ReactNode; drawer?:boolean}) {
  const ref = useRef<HTMLDialogElement>(null), {message}=useConsole();
  useEffect(()=>{ const dialog = ref.current!; dialog.showModal(); return ()=>dialog.close(); },[]);
  return <dialog ref={ref} className={drawer?"drawer":""} aria-label={title} onCancel={event=>{event.preventDefault();close();}}><header><h2>{title}</h2><button aria-label="关闭" onClick={close}>×</button></header>{message && <p role="alert">{message}</p>}{children}</dialog>;
}
export function Select({label,value,options,change}:{label:string; value:string; options:string[]; change:(value:string)=>void}) {
  return <label>{label}<select value={value} onChange={event=>change(event.target.value)}>{options.map(option=><option key={option} value={option}>{option || "继承"}</option>)}</select></label>;
}
export const entries = (record:Data = {}, name:string) => Object.entries(record).map(([key,value])=>({[name]:key,...value}));
