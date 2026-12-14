import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Dashboard } from "../Dashboard";
import { MockTransport } from "../transport";
import type { Data, ReleaseGateView, Run, Snapshot } from "../types";

beforeAll(() => {
  HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  HTMLDialogElement.prototype.close = function () { this.open = false; };
});
afterEach(cleanup);

const gate: ReleaseGateView = {
  strict: true, proof_ok: true, review_ok: true, active_failures: [], overridable: true,
  blocking_reasons: [], state_id: "git:snapshot", spec_digest: "snapshot-digest", apply_override_reason: "",
  modes: { apply: { allowed: true, needs_override: false }, branch: { allowed: true }, patch: { allowed: true } },
};

function run(id: string): Run {
  return { run_id: id, objective: id, status: "active", project_root: "/repo",
    mission_ref: "", updated_at: "now", integration_branch: "delivery" };
}

function snapshot(selected: Run, runs: Run[] = [selected]): Snapshot {
  return {
    paths: {}, policy: {}, concurrency: {}, summary_counts: { queued: 0 }, active_workers: [],
    selected_run: { run: selected, tasks: [], integrations: [], decisions: [], can_apply: true,
      can_rollback: false, release_gate: gate },
    runs, agents: [], telemetry: { totals: {}, by_agent: [], worktrees: {} },
  };
}

function preview(runId: string, stateId: string, digest: string, extra: Data = {}): Data {
  return { ok: true, run_id: runId, state_id: stateId, spec_digest: digest, diff_stat: "preview " + stateId,
    changed_files: [], release_gate: { ...gate, state_id: stateId, spec_digest: digest }, ...extra };
}

function mount(initial: Snapshot, callImpl: (name: string, args?: Data) => Data | Promise<Data>) {
  const call = vi.fn(async (name: string, args: Data = {}) => name === "snapshot" ? callImpl(name, args) : callImpl(name, args));
  const transport = new MockTransport(call as MockTransport["call"], initial);
  render(<Dashboard transport={transport} />);
  return call;
}

const button = (name: string | RegExp) => screen.getByRole("button", { name });
const click = (name: string | RegExp) => fireEvent.click(button(name));
const applies = (call: ReturnType<typeof vi.fn>) =>
  call.mock.calls.filter(([name, args]) => name === "run_action" && args?.action === "apply");
const previews = (call: ReturnType<typeof vi.fn>) =>
  call.mock.calls.filter(([name, args]) => name === "run_action" && args?.action === "apply_preview");

async function openBoundPreview(call: ReturnType<typeof vi.fn>, stateId = "git:abc") {
  click("预览应用");
  await screen.findByText("preview " + stateId, { exact: false });
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  expect(previews(call).length).toBeGreaterThan(0);
}

it.each([
  ["tree", "git:abc", "digest-a", "git:def", "digest-a"],
  ["spec", "git:abc", "digest-a", "git:abc", "digest-b"],
])("discards the frozen binding after a %s change returns preview_stale and never auto-retries apply", async (_kind, stateId, digest, nextState, nextDigest) => {
  const r1 = run("r1");
  const initial = snapshot(r1);
  let previewCount = 0;
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") {
      previewCount += 1;
      return previewCount === 1 ? preview("r1", stateId, digest) : preview("r1", nextState, nextDigest);
    }
    if (name === "run_action" && args.action === "apply") return { ok: false, error: "preview_stale" };
    return {};
  });
  await openBoundPreview(call, stateId);
  click("确认应用");
  await screen.findByText(/预览已过期/);
  await waitFor(() => expect(previews(call).length).toBeGreaterThan(1));
  expect(applies(call)).toHaveLength(1);
  expect(applies(call)[0][1]).toEqual({
    action: "apply", run_id: "r1", mode: "apply", confirm: true,
    expected_state_id: stateId, expected_spec_digest: digest,
  });
  await screen.findByText("preview " + nextState, { exact: false });
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  expect(applies(call)).toHaveLength(1);
});

it("discards preview_binding_required without retrying apply with the old keys", async () => {
  const r1 = run("r1");
  const initial = snapshot(r1);
  let previewCount = 0;
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") {
      previewCount += 1;
      return preview("r1", previewCount === 1 ? "git:abc" : "git:fresh", "digest-a");
    }
    if (name === "run_action" && args.action === "apply") return { ok: false, error: "preview_binding_required" };
    return {};
  });
  await openBoundPreview(call);
  click("确认应用");
  await screen.findByText(/缺少预览绑定/);
  await waitFor(() => expect(previews(call).length).toBeGreaterThan(1));
  expect(applies(call)).toHaveLength(1);
  expect(applies(call)[0][1]).toMatchObject({ expected_state_id: "git:abc", expected_spec_digest: "digest-a" });
});

it("drops the old run binding on remount and keeps confirm disabled until the new preview resolves", async () => {
  const r1 = run("r1");
  const r2 = run("r2");
  const first = snapshot(r1, [r1, r2]);
  const second = snapshot(r2, [r1, r2]);
  let releasePreview!: (value: Data) => void;
  const delayed = new Promise<Data>((resolve) => { releasePreview = resolve; });
  const call = mount(first, (name, args = {}) => {
    if (name === "snapshot") return args.run_id === "r2" ? second : first;
    if (name === "run_action" && args.action === "apply_preview") {
      return args.run_id === "r2" ? delayed : preview("r1", "git:abc", "digest-a");
    }
    if (name === "run_action" && args.action === "apply") return { ok: true };
    return {};
  });
  await openBoundPreview(call);
  fireEvent.change(screen.getByRole("combobox", { name: "选择运行" }), { target: { value: "r2" } });
  await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  expect(applies(call)).toHaveLength(0);
  await screen.findByRole("button", { name: "预览应用" });
  click("预览应用");
  await waitFor(() => expect(previews(call).some(([, args]) => args.run_id === "r2")).toBe(true));
  expect(button("确认应用").matches(":disabled")).toBe(true);
  click("确认应用");
  expect(applies(call)).toHaveLength(0);
  await act(async () => { releasePreview(preview("r2", "git:r2", "digest-r2")); await delayed; });
  await screen.findByText("preview git:r2", { exact: false });
  await waitFor(() => expect(button("确认应用").matches(":disabled")).toBe(false));
  click("确认应用");
  await waitFor(() => expect(applies(call)).toHaveLength(1));
  expect(applies(call)[0][1]).toEqual({
    action: "apply", run_id: "r2", mode: "apply", confirm: true,
    expected_state_id: "git:r2", expected_spec_digest: "digest-r2",
  });
  expect(applies(call).some(([, args]) => args.expected_state_id === "git:abc")).toBe(false);
});

it.each([
  ["missing state_id", { ok: true, run_id: "r1", spec_digest: "digest-a", diff_stat: "preview missing", release_gate: gate }],
  ["empty state_id", { ok: true, run_id: "r1", state_id: "", spec_digest: "digest-a", diff_stat: "preview empty-state", release_gate: gate }],
  ["missing spec_digest", { ok: true, run_id: "r1", state_id: "git:abc", diff_stat: "preview missing-digest", release_gate: gate }],
  ["empty spec_digest", { ok: true, run_id: "r1", state_id: "git:abc", spec_digest: "", diff_stat: "preview empty-digest", release_gate: gate }],
  ["preview_conflict", { ok: false, error: "preview_conflict", run_id: "r1", state_id: "git:abc", spec_digest: "digest-a",
    diff_stat: "preview conflict", release_gate: gate }],
])("keeps confirm disabled when preview has %s and never falls back to snapshot release_gate", async (_label, reply) => {
  const r1 = run("r1");
  const initial = snapshot(r1);
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") return reply;
    if (name === "run_action" && args.action === "apply") return { ok: true };
    return {};
  });
  click("预览应用");
  await screen.findByText(String(reply.diff_stat), { exact: false });
  expect(button("确认应用").matches(":disabled")).toBe(true);
  click("确认应用");
  expect(applies(call)).toHaveLength(0);
});

it.each(["branch", "patch"] as const)("sends frozen dual keys and mode %s on confirm", async (mode) => {
  const r1 = run("r1");
  const initial = snapshot(r1);
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") return preview("r1", "git:abc", "digest-a");
    if (name === "run_action" && args.action === "apply") return { ok: true, [mode]: mode + "-out" };
    return {};
  });
  await openBoundPreview(call);
  fireEvent.change(screen.getByLabelText("交付模式"), { target: { value: mode } });
  expect(button("确认应用").matches(":disabled")).toBe(false);
  click("确认应用");
  await waitFor(() => expect(applies(call)).toHaveLength(1));
  expect(applies(call)[0][1]).toEqual({
    action: "apply", run_id: "r1", mode, confirm: true,
    expected_state_id: "git:abc", expected_spec_digest: "digest-a",
  });
});

const f3PassingGate: ReleaseGateView = {
  strict: true, proof_ok: true, review_ok: true, active_failures: [], overridable: false,
  blocking_reasons: [], state_id: "git:snapshot", spec_digest: "snapshot-digest", apply_override_reason: "",
  modes: { apply: { allowed: true, needs_override: false }, branch: { allowed: true }, patch: { allowed: true } },
};

const f3BlockedGate: ReleaseGateView = {
  strict: true, proof_ok: false, review_ok: true, active_failures: ["missing_integration_verification"],
  overridable: false, blocking_reasons: ["missing_integration_verification"],
  state_id: "git:snapshot", spec_digest: "snapshot-digest", apply_override_reason: "",
  modes: { apply: { allowed: false, needs_override: false }, branch: { allowed: true }, patch: { allowed: true } },
};

it("enables confirm for a passing v0.8 F3 gate with overridable=false and sends dual keys without override_reason", async () => {
  const r1 = run("r1");
  const initial = { ...snapshot(r1), selected_run: { ...snapshot(r1).selected_run!, release_gate: f3PassingGate } };
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") {
      return preview("r1", "git:abc", "digest-a", { release_gate: { ...f3PassingGate, state_id: "git:abc", spec_digest: "digest-a" } });
    }
    if (name === "run_action" && args.action === "apply") return { ok: true };
    return {};
  });
  await openBoundPreview(call);
  expect(screen.queryByText(/已阻断/)).toBeNull();
  expect(screen.queryByText(/需要覆盖原因/)).toBeNull();
  expect(button("确认应用").matches(":disabled")).toBe(false);
  click("确认应用");
  await waitFor(() => expect(applies(call)).toHaveLength(1));
  expect(applies(call)[0][1]).toEqual({
    action: "apply", run_id: "r1", mode: "apply", confirm: true,
    expected_state_id: "git:abc", expected_spec_digest: "digest-a",
  });
  expect(applies(call)[0][1]).not.toHaveProperty("override_reason");
});

it("disables confirm for a blocked non-overridable v0.8 F3 gate", async () => {
  const r1 = run("r1");
  const initial = { ...snapshot(r1), selected_run: { ...snapshot(r1).selected_run!, release_gate: f3BlockedGate } };
  const call = mount(initial, (name, args = {}) => {
    if (name === "snapshot") return initial;
    if (name === "run_action" && args.action === "apply_preview") {
      return preview("r1", "git:abc", "digest-a", { release_gate: { ...f3BlockedGate, state_id: "git:abc", spec_digest: "digest-a" } });
    }
    if (name === "run_action" && args.action === "apply") return { ok: true };
    return {};
  });
  click("预览应用");
  await screen.findByText("preview git:abc", { exact: false });
  expect(screen.getByText(/已阻断（不可覆盖）/)).toBeTruthy();
  expect(button("确认应用").matches(":disabled")).toBe(true);
  click("确认应用");
  expect(applies(call)).toHaveLength(0);
});
