import { describe, expect, it } from "vitest";
import { deriveAgentStatus, isNativeAgent } from "../shared";
import type { Agent, AgentStatusSummary } from "../types";

const antigravity: Agent = {
  agent_id: "antigravity",
  display_name: "Antigravity",
  family: "gemini",
  executor: "cli",
  health: "ok",
  auth_state: "required",
  version: null,
  sandbox_mode: "workspace-write",
  disabled: false,
  probes: {},
  breakers: [],
  tiers: [],
  scorecard: {},
};

describe("Antigravity login fallback", () => {
  it("offers agy login for the CLI without a server summary", () => {
    expect(isNativeAgent(antigravity)).toBe(false);
    expect(deriveAgentStatus(antigravity)).toMatchObject({
      status: "needs_login",
      is_native: false,
      action_kind: "login",
      login_supported: true,
      login_command_display: "agy login",
    });
  });

  it("preserves the server summary when the Gemini catalog is empty", () => {
    const summary: AgentStatusSummary = {
      status: "degraded",
      severity: "warning",
      label_zh: "能力受限",
      reason_zh: "Gemini 模型目录为空",
      secondary_reasons_zh: [],
      cooldown_until: null,
      action_kind: "probe",
      login_supported: false,
      login_command_display: null,
      config_guide_zh: "",
      config_paths: [],
      env_keys: [],
      is_native: false,
      auth_unverified: false,
    };
    expect(deriveAgentStatus({ ...antigravity, status_summary: summary })).toEqual(summary);
  });

  it.each(["native:self", "native:research", "native:browser"])("keeps %s native without login", (agent_id) => {
    expect(deriveAgentStatus({ ...antigravity, agent_id })).toMatchObject({
      is_native: true,
      login_supported: false,
    });
  });
});
