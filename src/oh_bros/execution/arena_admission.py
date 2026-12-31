"""Admission checks for the arena judge's context and tool budgets."""

from __future__ import annotations

from oh_bros.contracts import ArenaAdmission, ArenaDeliveryPlan, EffectiveContextPolicy, WorkerContextBudgetConfig
from oh_bros.execution.tool_budget import ToolBudgetPlan, ToolBudgetSimStep, simulate_tool_budget_sequence


def admit_arena_context_and_budget(
    plan: ArenaDeliveryPlan, *, prompt_text: str, policy: EffectiveContextPolicy,
    worker: WorkerContextBudgetConfig, tool_budget: ToolBudgetPlan, fresh_session: bool,
    mandatory_overflow: bool, history_bytes: int = 0,
) -> ArenaAdmission:
    """Use UTF-8 bytes as a conservative text token bound. Never infer a missing window."""
    prompt_bytes = len(prompt_text.encode("utf-8"))
    window = policy.context_window_tokens
    known = policy.window_source in ("reported", "configured") and window is not None and window > 0
    source = policy.window_source if known else "byte_fallback"
    if mandatory_overflow or prompt_bytes > min(
        worker.arena_inline_prompt_bytes, worker.prompt_bytes_by_role.get("verify_review", 131_072),
    ):
        return ArenaAdmission(False, source, "arena_prompt_overflow")
    if not known:
        if (plan.mode != "full_inline" or not fresh_session or history_bytes
                or prompt_bytes > worker.arena_unknown_window_inline_bytes):
            return ArenaAdmission(False, source, "arena_unknown_window")
        return ArenaAdmission(True, source)
    if plan.mode == "unavailable" or history_bytes < 0:
        return ArenaAdmission(False, source, "arena_delivery_unavailable")

    steps: list[ToolBudgetSimStep] = []
    if "kimi" in plan.transport.lower() and len(prompt_text) > 12_000:
        steps.append(ToolBudgetSimStep(prompt_bytes, kimi_prompt_read=True))
    if plan.mode == "chunks":
        steps.extend(ToolBudgetSimStep(plan.chunks[i - 1].utf8_bytes) for i in plan.round_robin_order)
        # Reserve two serial verification calls with small result bodies.
        steps.extend([ToolBudgetSimStep(1024)] * 2)
        simulation = simulate_tool_budget_sequence(
            tool_budget, prompt_text=prompt_text, steps=steps, adapter_kind=plan.transport,
        )
        if not simulation.feasible:
            reason = ("arena_replay_budget_exceeded" if simulation.reason == "adaptive_replay_limit"
                      else "arena_tool_budget_insufficient")
            return ArenaAdmission(False, source, reason)
    # Allow 4096 tokens each for system instructions and generated output.
    required_tokens = prompt_bytes + history_bytes + sum(step.result_bytes for step in steps) + 8192
    if window is None or required_tokens > int(window * policy.pressure_ratio.high):
        return ArenaAdmission(False, source, "arena_context_window_exceeded")
    return ArenaAdmission(True, source)
