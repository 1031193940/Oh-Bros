import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, Run, Snapshot, Task } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

function run(id: string): Run {
  return { run_id: id, objective: id, status: "running", project_root: "/project",
    mission_ref: "", updated_at: "", integration_branch: "" };
}

function task(id: string): Task {
  return { task_id: id, agent_id: "writer", goal: id, role: "implement", state: "succeeded",
    revision: 3, write_scope: [], allowed_actions: ["accept"], scope_leases: [] };
}

function ensureHistoryOpen() {
  const details = document.querySelector("details.history");
  if (details && !details.hasAttribute("open")) {
    fireEvent.click(details.querySelector("summary")!);
  }
}

it("keeps Run B independently notifiable when Run A's notification resolves late", async () => {
  const runA = run("run-A"), runB = run("run-B");
  const taskA = task("task-A"), taskB = task("task-B");
  function snapshot(selected: Run, item: Task): Snapshot {
    return {
      runs: [runA, runB], selected_run: { run: selected, tasks: [item], integrations: [], decisions: [],
        can_apply: false, can_rollback: false },
      active_workers: [], agents: [], paths: {}, policy: {}, telemetry: {},
      concurrency: { active_slots: 0, max_global: 1 }, summary_counts: { queued: 0 },
    };
  }

  const initial = snapshot(runA, taskA);
  const call = vi.fn(async (name: string, args: Data = {}) => {
    if (name === "snapshot") return args.run_id === runB.run_id ? snapshot(runB, taskB) : initial;
    if (name === "task_detail") return { task: args.task_id === taskB.task_id ? taskB : taskA,
      events: [], last_seq: 0 };
    if (name === "task_decide") return { ok: true };
    throw new Error("Unexpected tool " + name);
  });
  const transport = new MockTransport(call as MockTransport["call"], initial);
  let finishA!: (ok: boolean) => void;
  const pendingA = new Promise<boolean>(resolve => { finishA = resolve; });
  const send = vi.spyOn(transport, "sendMessage").mockReturnValueOnce(pendingA).mockResolvedValue(true);
  render(<Dashboard transport={transport} />);

  const notify = () => screen.getByRole("button", { name: "通知编排器" });
  async function submit(selected: Run, item: Task) {
    ensureHistoryOpen();
    fireEvent.click(await screen.findByRole("button", { name: new RegExp(item.task_id) }));
    fireEvent.click(await screen.findByRole("button", { name: "接受通过" }));
    fireEvent.click(screen.getByRole("button", { name: "提交决定" }));
    await screen.findByRole("heading", { name: new RegExp(selected.run_id + " / " + item.task_id) });
    expect(call).toHaveBeenCalledWith("task_decide", expect.objectContaining({
      run_id: selected.run_id, task_id: item.task_id, decision: "accept",
    }));
  }

  await submit(runA, taskA);
  fireEvent.click(notify());
  expect(send).toHaveBeenNthCalledWith(1, expect.stringContaining(runA.run_id));

  fireEvent.change(screen.getByRole("combobox", { name: "选择运行" }), { target: { value: runB.run_id } });
  await submit(runB, taskB);
  await act(async () => { finishA(true); await pendingA; });

  expect(screen.getByRole("heading", { name: /run-B \/ task-B/ })).toBeTruthy();
  expect(screen.queryAllByText(/已通知编排器/)).toHaveLength(0);
  expect(notify().matches(":disabled")).toBe(false);
  fireEvent.click(notify());
  expect(send).toHaveBeenNthCalledWith(2, expect.stringContaining(runB.run_id));
  expect(send).toHaveBeenCalledTimes(2);
  await screen.findByRole("button", { name: "已通知编排器" });
});
