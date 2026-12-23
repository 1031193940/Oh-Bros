import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { Dashboard } from "./Dashboard";
import { MockTransport } from "./transport";
import type { Data, Snapshot } from "./types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const card = {
  item_id: "q1", norm_project_root: "/repo", subdir_hint: "src", revision: 2, state: "queued",
  title: "调整日志", prompt_preview: "调整日志", sort_key: 1024, blockers: [], ignored_blockers: [],
  actions: ["acquire", "reorder", "top", "hold", "delete"],
};
const locked = { ...card, edit_owner: "editor-1", edit_lock_until: "2099-01-01T00:00:00Z",
  revision: 3, actions: ["renew", "save", "cancel"] };
const running = { ...card, state: "running", dispatch_phase: "active", conversation_id: "chat-7",
  isolation_path: "/worktrees/q1", actions: ["verify", "requeue"] };
const done = { ...running, state: "handed_off", outcome: "review", last_verified_ok: 1, run_id: "run-9",
  actions: ["verify", "merge", "release"] };
const config = { max_concurrent: 1, paused: false, revision: "global-v1" };
const workspace = { norm_project_root: "/repo", binding_ready: false, paused: false, revision: "ws-v1" };
const page = { global_config: config, workspaces: [workspace], items: [card], next_cursor: null };
const snapshot: Snapshot = {
  initial_tab: "queue", policy: {}, paths: {}, active_workers: [], selected_run: null,
  agents: [], runs: [], concurrency: {}, summary_counts: {}, telemetry: {},
  queue_counts: { queued: 2, deferred: 3, handed_off: 4, running: 1, deleted: 5 },
};

function mount(read: (args: Data) => Data = () => page, mutate: (args: Data) => Data = () => ({}), input = false) {
  const call = vi.fn(async (name: string, args: Data = {}) =>
    name === "snapshot" ? snapshot : name === "queue_snapshot" ? read(args) : mutate(args));
  const transport = new MockTransport(call as MockTransport["call"], snapshot);
  if (input) transport.connect = async events => {
    events.snapshot({ ...snapshot, initial_tab: "monitor" });
    events.input({ tab: "queue" });
  };
  render(<Dashboard transport={transport} />);
  return call;
}

const click = async (name: string | RegExp) => {
  const button = await screen.findByRole("button", { name });
  await waitFor(() => expect(button.matches(":disabled")).toBe(false));
  fireEvent.click(button);
};
const type = (label: string, value: string) => fireEvent.change(screen.getByLabelText(label), { target: { value } });
const target = { item_id: "q1", expected_revision: 2 };
const stale = (error: string) => { throw Object.assign(Error(error), { payload: { error, refresh: true } }); };

it("opens from tool input, shows counts and cooldown, and enqueues a natural-language prompt", async () => {
  const call = mount(() => ({ ...page, global_config: { ...config, cooldown_reason: "宿主繁忙",
    cooldown_until: new Date(Date.now() + 60000).toISOString() },
    workspaces: [{ ...workspace, csrf_token: "private-value" }] }), () => ({ item: card }), true);
  await screen.findByText(/宿主繁忙/);
  expect(screen.getByText(/运行中 1 · 排队 2 · 缓发 3 · 已移交 4/)).toBeTruthy();
  expect(screen.getByText(/请打开对应项目窗口/)).toBeTruthy();
  expect(document.body.textContent).not.toContain("private-value");
  type("目标工作区路径", " /repo/src ");
  type("自然语言需求", "修改日志");
  await click("入队");
  await screen.findByText(/已入队/);
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "enqueue", project_root: "/repo/src", prompt: "修改日志" });
});

it("pins separate global and workspace policy revisions across pause, resume and K changes", async () => {
  let global = config, local = workspace;
  const call = mount(() => ({ ...page, global_config: global, workspaces: [local] }), args => {
    if (args.project_root) local = { ...local, paused: args.action === "pause", revision: "ws-v2" };
    else global = { ...global, paused: args.action === "pause", revision: "global-v2" };
    return {};
  });
  await click("暂停全局派发");
  await click("暂停此工作区 /repo");
  await click("恢复此工作区 /repo");
  await click("恢复全局派发");
  await screen.findByText("全局已启用");
  type("全局并发上限 K", "2");
  for (const [action, expected_revision, extra] of [
    ["pause", "global-v1", {}], ["pause", "ws-v1", { project_root: "/repo" }],
    ["resume", "ws-v2", { project_root: "/repo" }], ["resume", "global-v2", {}],
    ["config", "global-v2", { max_concurrent: 2 }],
  ] as const) expect(call).toHaveBeenCalledWith("queue_mutate", { action, expected_revision, ...extra });
});

it("uses full text and the acquired lock, including the renewed revision, for save and cancel", async () => {
  const call = mount(() => ({ ...page, items: [{ ...card, truncated: true }] }), args =>
    args.action === "acquire" ? { item: locked, prompt: "调整日志的完整原文" } :
      args.action === "renew" ? { item: { ...locked, revision: 4 } } : {});
  await click("编辑");
  await screen.findByDisplayValue("调整日志的完整原文");
  await click("续期编辑锁");
  type("完整需求", "新内容");
  await click("保存");
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "acquire", ...target });
  expect(call).toHaveBeenCalledWith("queue_mutate", {
    action: "save", item_id: "q1", expected_revision: 4, owner: locked.edit_owner, prompt: "新内容",
  });
  await click("编辑");
  await click("取消");
  expect(call).toHaveBeenCalledWith("queue_mutate", {
    action: "cancel", item_id: "q1", expected_revision: 3, owner: locked.edit_owner,
  });
});

it("keeps a stale draft for copying without trying to cancel another editor's lease", async () => {
  const call = mount(() => page, args => args.action === "acquire"
    ? { item: locked, prompt: "原文" } : stale("stale_revision"));
  await click("编辑");
  await screen.findByDisplayValue("原文");
  type("完整需求", "未保存的修改");
  await click("保存");
  await screen.findByText(/请复制草稿/);
  expect((screen.getByDisplayValue("未保存的修改") as HTMLTextAreaElement).readOnly).toBe(true);
  fireEvent.click(within(screen.getByRole("dialog")).getByLabelText("关闭"));
  expect(screen.queryByRole("dialog")).toBeNull();
  expect(call.mock.calls.filter(([name]) => name === "queue_mutate").map(([, args]) => args?.action))
    .toEqual(["acquire", "save"]);
});

it("unlocks one named edge and keeps the other blocker visible", async () => {
  const call = mount(() => ({ ...page, items: [{ ...card, state: "deferred", defer_reason: "waiting_conflict",
    blockers: ["A", "C"], actions: ["unlock"] }] }));
  await click(/仅忽略 A/);
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "unlock", ...target, blocker: "A" });
  expect(screen.getByText(/仅忽略 C/)).toBeTruthy();
});

it("reorders only candidates using the server before_id convention, including drag and drop", async () => {
  const call = mount(() => ({ ...page, items: [card, { ...running, item_id: "active" },
    { ...card, title: "第二项", item_id: "q2", revision: 5 }] }));
  await screen.findByText("第二项");
  const [first, , second] = screen.getAllByRole("article");
  fireEvent.click(within(first).getByText("下移"));
  const args = { action: "reorder", item_id: "q2", expected_revision: 5, before_id: "q1" };
  await waitFor(() => expect(within(first).getByText("下移").matches(":disabled")).toBe(false));
  expect(call).toHaveBeenCalledWith("queue_mutate", args);
  call.mockClear();
  fireEvent.dragStart(second, { dataTransfer: { setData: vi.fn() } });
  fireEvent.drop(first);
  expect(call).toHaveBeenCalledWith("queue_mutate", args);
});

it("keeps native stop separate and opens the replacement lock only after destruction is confirmed", async () => {
  const call = mount(() => ({ ...page, items: [running] }), () => ({
    item: { ...locked, item_id: "copy" }, prompt: "新卡完整原文",
  }));
  await screen.findByText(/原生停止/);
  expect(screen.queryByText("删除")).toBeNull();
  await click(/Delete & Re-queue/);
  expect(screen.getByText(/永久销毁在途对话及旧隔离成果/)).toBeTruthy();
  await click("取消");
  expect(call.mock.calls.some(([name]) => name === "queue_mutate")).toBe(false);
  await click(/Delete & Re-queue/);
  await click("确认永久销毁并重入队");
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "requeue", ...target, confirm_destroy: true });
  await screen.findByDisplayValue("新卡完整原文");
});

it("verifies, merges to a pending CL and navigates to the selected run", async () => {
  const call = mount(() => ({ ...page, items: [done] }), () => ({ receipt: { change: "77" } }));
  await screen.findByText("[待审核]");
  expect(screen.getByText(/上次隔离验证通过/)).toBeTruthy();
  await click("验证隔离成果");
  await screen.findByText("隔离验证已通过");
  type("P4 Pending CL", "77");
  await click("显式合入");
  await screen.findByText(/合入成功/);
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "verify", ...target });
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "merge", ...target, changelist: "77" });
  await click(/Run run-9/);
  await waitFor(() => expect(call).toHaveBeenCalledWith("snapshot", { run_id: "run-9" }));
});

it("confirms cleanup protection ends without merging", async () => {
  const call = mount(() => ({ ...page, items: [done] }));
  await click("标记已合入/释放占用");
  expect(screen.getByText(/清理保护将结束/)).toBeTruthy();
  expect(call.mock.calls.some(([name]) => name === "queue_mutate")).toBe(false);
  await click("确认释放");
  expect(call).toHaveBeenCalledWith("queue_mutate", { action: "release", ...target, confirm_release: true });
});

it.each(["cursor_stale", "stale_revision"])("recovers from %s on filtered page two without replaying writes", async code => {
  const call = mount(args => {
    if (args.cursor && code === "cursor_stale") return stale(code);
    return { ...page, next_cursor: "next", items: [{ ...card, title: args.cursor ? "第二页" : "首页任务" }] };
  }, () => stale(code));
  await screen.findByText("首页任务");
  type("状态筛选", "queued");
  type("工作区筛选", "/repo");
  await click("筛选");
  await click("加载下一页");
  if (code === "stale_revision") {
    await screen.findByText("第二页");
    await click("挂起 Hold");
  }
  await screen.findByText(/正在刷新首页/);
  await screen.findByText("首页任务");
  const args = { limit: 25, state_filter: "queued", project_root: "/repo" };
  const reads = call.mock.calls.filter(([name]) => name === "queue_snapshot").map(([, a]) => a);
  expect(reads.slice(-2)).toEqual([{ ...args, cursor: "next" }, args]);
  expect(call.mock.calls.filter(([name]) => name === "queue_mutate")).toHaveLength(code === "cursor_stale" ? 0 : 1);
});
