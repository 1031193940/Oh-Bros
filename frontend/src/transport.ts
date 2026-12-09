import { z } from "./schema";
import { App, applyDocumentTheme, applyHostStyleVariables, type McpUiHostContext } from "@modelcontextprotocol/ext-apps";
import type { Data, Replies, Snapshot } from "./types";
type Events = { input:(args:Data)=>void; snapshot:(value:Snapshot)=>void; error:(message:string)=>void };
type Tool = keyof Replies;
export interface OhBrosTransport {
  connect(events:Events):Promise<void>; close():void;
  call<K extends Tool>(name:K, args?:Data):Promise<Replies[K]>;
  openFile(uri:string):Promise<boolean>; sendMessage(text:string):Promise<boolean>;
}
const envelope = z.object({ok:z.boolean(), error:z.string().nullish()}).passthrough();
function isCompactSnapshot(value:Data) {
  return value.compact === true && !Array.isArray(value.active_workers);
}
function decode(result:Data) {
  const first = result.content?.[0]?.text;
  if (result.isError) throw Error(result.structuredContent?.error || first || "工具调用失败");
  const value = envelope.parse(result.structuredContent ?? JSON.parse(first));
  if (!value.ok) {
    const err = Object.assign(Error(value.error || "请求未完成"), {
      conflict: Boolean(value.conflict),
      payload: value,
    });
    throw err;
  }
  return value;
}
function theme(context?:McpUiHostContext) {
  if (context?.theme) applyDocumentTheme(context.theme);
  if (context?.styles?.variables) applyHostStyleVariables(context.styles.variables);
}
export class McpAppTransport implements OhBrosTransport {
  private available = 2;
  private waiting:Array<()=>void> = [];
  constructor(private app = new App({name:"Oh-Bros",version:"1.0.0"}, {})) {}
  private async queue<T>(work:()=>Promise<T>) {
    if (this.available > 0) this.available--;
    else await new Promise<void>(resolve => this.waiting.push(resolve));
    try {
      return await work();
    } finally {
      const next = this.waiting.shift();
      if (next) next();
      else this.available++;
    }
  }
  async connect(events:Events) {
    this.app.ontoolinput = input => events.input(input.arguments ?? {});
    this.app.ontoolresult = result => {
      try {
        const value = decode(result);
        if (isCompactSnapshot(value)) return;
        events.snapshot(value as unknown as Snapshot);
      } catch (error) {
        events.error(String(error));
      }
    };
    this.app.ontoolcancelled = info => events.error(info.reason || "宿主已取消请求");
    this.app.onhostcontextchanged = theme;
    await this.app.connect();
    theme(this.app.getHostContext());
  }
  close() { void this.app.close(); }
  call<K extends Tool>(name:K, args:Data = {}) {
    return this.queue(async () => {
      const value = decode(await this.app.callServerTool({name:"oh_bros_ui_" + name, arguments:args}));
      if (name === "snapshot" && isCompactSnapshot(value)) {
        throw Error("宿主未返回完整快照 structuredContent（仅收到 compact 摘要）");
      }
      return value as unknown as Replies[K];
    });
  }
  async openFile(uri:string) {
    if (!/^file:\/\//i.test(uri)) return false;
    try {
      const result = await this.queue(() => this.app.request({
        method:"com.google.antigravity/toggle-aux-pane", params:{tabType:"fileView",uri}
      }, z.object({isError:z.boolean().optional()})));
      return !result.isError;
    } catch (error) {
      if ((error as Data)?.code === -32601) return false;
      throw error;
    }
  }
  async sendMessage(text:string) {
    if (!this.app.getHostCapabilities()?.message) return false;
    return this.queue(async () => !(await this.app.sendMessage({role:"user", content:[{type:"text",text}]})).isError);
  }
}
export class MockTransport implements OhBrosTransport {
  constructor(public call:OhBrosTransport["call"], private initial?:Snapshot) {}
  async connect(events:Events) { if (this.initial) events.snapshot(this.initial); }
  close() {} async openFile(_uri:string) { return true; } async sendMessage(_text:string) { return true; }
}
