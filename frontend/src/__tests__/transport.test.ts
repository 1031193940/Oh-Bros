import { expect, it, vi } from "vitest";
import type { App } from "@modelcontextprotocol/ext-apps";
import { McpAppTransport } from "../transport";
it("registers lifecycle handlers before handshake and applies initial and changed host styles",async()=>{
  const events={input:vi.fn(),snapshot:vi.fn(),error:vi.fn()}, host:any={getHostContext:()=>({theme:"dark",styles:{variables:{"--font-sans":"Inter"}}})};
  host.connect=async()=>{for(const key of ["ontoolinput","ontoolresult","ontoolcancelled","onhostcontextchanged"])expect(host[key]).toBeTypeOf("function");host.ontoolinput({arguments:{tab:"ops"}});};
  await new McpAppTransport(host).connect(events);
  expect(document.documentElement.dataset.theme).toBe("dark");expect(document.documentElement.style.getPropertyValue("--font-sans")).toBe("Inter");
  host.onhostcontextchanged({theme:"light"});expect(document.documentElement.dataset.theme).toBe("light");
  host.ontoolresult({content:[{text:'{"ok":true,"initial_tab":"ops"}'}]});host.ontoolcancelled({reason:"stopped"});
  expect(events.input).toHaveBeenCalledWith({tab:"ops"});expect(events.snapshot).toHaveBeenCalledWith({ok:true,initial_tab:"ops"});expect(events.error).toHaveBeenCalledWith("stopped");
});
it("admits two FIFO calls, releases rejected slots and prefers structured content",async()=>{
  const release:Array<()=>void>=[];
  const callServerTool=vi.fn(()=>new Promise(resolve=>{release.push(()=>resolve({structuredContent:{ok:true},content:[{text:"invalid"}]}));}));
  const transport=new McpAppTransport({callServerTool} as unknown as App);
  const calls=[1,2,3].map(id=>transport.call("snapshot",{id}));expect(callServerTool).toHaveBeenCalledTimes(2);
  release.shift()!();await calls[0];expect(callServerTool).toHaveBeenNthCalledWith(3,{name:"oh_bros_ui_snapshot",arguments:{id:3}});
  release.forEach(resolve=>resolve());await Promise.all(calls);
  callServerTool.mockRejectedValueOnce(Error("offline"));await expect(transport.call("snapshot")).rejects.toThrow("offline");
  callServerTool.mockResolvedValueOnce({content:[{text:'{"ok":false,"error":"stale revision"}'}]});await expect(transport.call("task_decide")).rejects.toThrow("stale revision");
});
it("handles unsupported file views and gates messages on host capabilities",async()=>{
  const host={request:vi.fn(),getHostCapabilities:vi.fn(),sendMessage:vi.fn()}, transport=new McpAppTransport(host as unknown as App);
  host.request.mockRejectedValueOnce({code:-32601}).mockResolvedValueOnce({isError:true}).mockResolvedValueOnce({});
  for(const expected of [false,false,true]) expect(await transport.openFile("file:///a")).toBe(expected);
  expect(host.request.mock.calls[0][0]).toEqual({method:"com.google.antigravity/toggle-aux-pane",params:{tabType:"fileView",uri:"file:///a"}});
  expect(await transport.sendMessage("hello")).toBe(false);expect(host.sendMessage).not.toHaveBeenCalled();
  host.getHostCapabilities.mockReturnValue({message:{}});host.sendMessage.mockResolvedValue({});expect(await transport.sendMessage("hello")).toBe(true);
  expect(host.sendMessage).toHaveBeenCalledWith({role:"user",content:[{type:"text",text:"hello"}]});
});
