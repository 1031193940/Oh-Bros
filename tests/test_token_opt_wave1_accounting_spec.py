"""Wave 1B spec: unified token accounting and `TaskBrief.max_tool_calls`."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from pydantic import ValidationError

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.adapters.omp import OmpAdapter
from oh_bros.contracts import (
    AccessMode,
    ClaimedReport,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import Ledger


def _event(adapter: object, payload: dict[str, object]) -> NormalizedEvent:
    parsed = adapter.parse_event_line(json.dumps(payload))  # type: ignore[attr-defined]
    assert isinstance(parsed, NormalizedEvent)
    return parsed


# ── Contracts ────────────────────────────────────────────────────────────────


def test_task_brief_max_tool_calls_is_optional_zero_disables_and_negative_rejected() -> None:
    assert TaskBrief(goal="g").max_tool_calls is None
    assert TaskBrief(goal="g", max_tool_calls=0).max_tool_calls == 0
    assert TaskBrief(goal="g", max_tool_calls=12).max_tool_calls == 12
    with pytest.raises(ValidationError, match="max_tool_calls"):
        TaskBrief(goal="g", max_tool_calls=-1)


def test_observed_report_carries_cached_and_reasoning_breakdown() -> None:
    base = ObservedReport(agent_id="codex", family="openai", cwd=".", exit_code=0, duration_s=1.0)
    assert (
        base.input_tokens,
        base.cached_input_tokens,
        base.output_tokens,
        base.reasoning_output_tokens,
    ) == (None, None, None, None)

    report = ObservedReport(
        agent_id="codex",
        family="openai",
        cwd=".",
        exit_code=0,
        duration_s=1.0,
        input_tokens=120,
        cached_input_tokens=90,
        output_tokens=40,
        reasoning_output_tokens=12,
    )
    dumped = report.model_dump()
    assert (dumped["input_tokens"], dumped["cached_input_tokens"]) == (120, 90)
    assert (dumped["output_tokens"], dumped["reasoning_output_tokens"]) == (40, 12)


# ── Adapters ─────────────────────────────────────────────────────────────────


def test_codex_turn_completed_reports_cache_and_reasoning_subsets() -> None:
    event = _event(
        CodexAdapter(),
        {
            "type": "turn.completed",
            "usage": {
                "input_tokens": 100,
                "cached_input_tokens": 80,
                "output_tokens": 40,
                "reasoning_output_tokens": 25,
            },
        },
    )
    assert (
        event.input_tokens,
        event.cached_input_tokens,
        event.output_tokens,
        event.reasoning_output_tokens,
    ) == (100, 80, 40, 25)


def test_codex_bool_usage_values_are_ignored() -> None:
    event = _event(
        CodexAdapter(),
        {"type": "turn.completed", "usage": {"input_tokens": True, "cached_input_tokens": True}},
    )
    assert event.input_tokens is None and event.cached_input_tokens is None
    zero = _event(CodexAdapter(), {"type": "turn.completed", "usage": {"input_tokens": 0, "output_tokens": 4}})
    assert (zero.input_tokens, zero.output_tokens) == (0, 4)


def test_dsh_step_usage_adds_cache_read_and_write_to_input() -> None:
    event = _event(
        DeepSeekHarnessAdapter(),
        {
            "type": "status",
            "phase": "step_end",
            "usage": {
                "inputTokens": 10,
                "cacheReadTokens": 90,
                "cacheWriteTokens": 5,
                "outputTokens": 7,
                "reasoningOutputTokens": 3,
            },
        },
    )
    assert (
        event.input_tokens,
        event.cached_input_tokens,
        event.output_tokens,
        event.reasoning_output_tokens,
    ) == (105, 90, 7, 3)


def test_dsh_snake_case_final_usage_is_normalized() -> None:
    event = _event(
        DeepSeekHarnessAdapter(),
        {
            "type": "final",
            "text": "done",
            "usage": {
                "input_tokens": 4,
                "cache_read_tokens": 6,
                "cache_write_tokens": 1,
                "output_tokens": 2,
            },
        },
    )
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens) == (11, 6, 2)


def test_dsh_status_without_step_end_usage_does_not_invent_tokens() -> None:
    event = _event(
        DeepSeekHarnessAdapter(),
        {"type": "status", "phase": "turn_start", "usage": {"inputTokens": 99}},
    )
    assert (event.input_tokens, event.cached_input_tokens) == (None, None)


def test_claude_assistant_usage_totals_cache_and_counts_every_tool_block() -> None:
    parsed = ClaudeCodeAdapter().parse_event_line(
        json.dumps(
            {
                "type": "assistant",
                "session_id": "s1",
                "message": {
                    "content": [
                        {"type": "text", "text": "working"},
                        {"type": "tool_use", "id": "tool-1", "name": "Read"},
                        {"type": "tool_use", "id": "tool-2", "name": "Grep"},
                    ],
                    "usage": {
                        "input_tokens": 10,
                        "cache_read_input_tokens": 90,
                        "cache_creation_input_tokens": 15,
                        "output_tokens": 7,
                        "reasoning_output_tokens": 3,
                    },
                },
            }
        )
    )
    assert isinstance(parsed, list)
    assert [event.call_id for event in parsed] == ["tool-1", "tool-2"]
    assert all(event.kind == "tool_start" for event in parsed)
    first, second = parsed
    assert (
        first.input_tokens,
        first.cached_input_tokens,
        first.output_tokens,
        first.reasoning_output_tokens,
    ) == (115, 90, 7, 3)
    # Usage is attached once per assistant message, never once per tool block.
    assert (second.input_tokens, second.cached_input_tokens) == (None, None)


def test_claude_single_tool_use_still_returns_one_event() -> None:
    parsed = ClaudeCodeAdapter().parse_event_line(
        json.dumps(
            {
                "type": "assistant",
                "message": {
                    "content": [{"type": "tool_use", "id": "tool-1", "name": "Read"}],
                    "usage": {"input_tokens": 2, "cache_read_input_tokens": 3},
                },
            }
        )
    )
    assert isinstance(parsed, NormalizedEvent)
    assert (parsed.call_id, parsed.input_tokens, parsed.cached_input_tokens) == ("tool-1", 5, 3)


def test_claude_message_usage_and_result_fallback_avoid_double_counting() -> None:
    adapter = ClaudeCodeAdapter()
    result = _event(
        adapter,
        {
            "type": "result",
            "result": "done",
            "usage": {
                "input_tokens": 10,
                "cache_read_input_tokens": 20,
                "cache_creation_input_tokens": 5,
                "output_tokens": 3,
            },
        },
    )
    assert (result.input_tokens, result.cached_input_tokens, result.output_tokens) == (35, 20, 3)

    message = _event(
        adapter,
        {
            "type": "assistant",
            "message": {
                "content": [{"type": "text", "text": "step"}],
                "usage": {
                    "input_tokens": 1,
                    "cache_read_input_tokens": 2,
                    "cache_creation_input_tokens": 3,
                    "output_tokens": 4,
                },
            },
        },
    )
    assert (message.input_tokens, message.cached_input_tokens, message.output_tokens) == (6, 2, 4)

    # The adapter is stateless: a later result frame still carries its normalized usage; the
    # runner's round-level dedup (not adapter state) prevents double-counting.
    repeated = _event(
        adapter,
        {"type": "result", "result": "done", "usage": {"input_tokens": 1000, "output_tokens": 500}},
    )
    assert (repeated.input_tokens, repeated.output_tokens) == (1000, 500)

    # A later silent round still reports its own usage (no cross-round suppression).
    fallback = _event(adapter, {"type": "result", "usage": {"input_tokens": 1}})
    assert fallback.input_tokens == 1


def test_claude_thinking_only_assistant_usage_is_attached_and_never_leaks_state() -> None:
    adapter = ClaudeCodeAdapter()
    thinking = _event(
        adapter,
        {
            "type": "assistant",
            "message": {
                "content": [{"type": "thinking", "thinking": "considering"}],
                "usage": {
                    "input_tokens": 4,
                    "cache_read_input_tokens": 6,
                    "output_tokens": 2,
                    "reasoning_output_tokens": 1,
                },
            },
        },
    )
    assert thinking.kind == "other"
    assert (
        thinking.input_tokens,
        thinking.cached_input_tokens,
        thinking.output_tokens,
        thinking.reasoning_output_tokens,
    ) == (10, 6, 2, 1)

    # Reusing the adapter for the next round must not suppress that round's result usage.
    result = _event(adapter, {"type": "result", "usage": {"input_tokens": 7, "output_tokens": 3}})
    assert (result.input_tokens, result.output_tokens) == (7, 3)


def test_omp_message_end_usage_includes_cache_read_and_write() -> None:
    event = _event(
        OmpAdapter(),
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "done"}],
                "usage": {
                    "input": 10,
                    "cacheRead": 90,
                    "cacheWrite": 5,
                    "output": 7,
                    "cost": {"total": 0.5},
                },
            },
        },
    )
    assert (
        event.input_tokens,
        event.cached_input_tokens,
        event.output_tokens,
    ) == (105, 90, 7)
    assert event.cost_usd == pytest.approx(0.5)


def test_omp_usage_without_cache_fields_keeps_legacy_input_value() -> None:
    event = _event(
        OmpAdapter(),
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "done"}],
                "usage": {"input": 17, "output": 9},
            },
        },
    )
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens) == (17, None, 9)


# ── SQLite telemetry ─────────────────────────────────────────────────────────

_LEGACY_TELEMETRY_DDL = """
CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id TEXT NOT NULL,
    family TEXT NOT NULL,
    role TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    attempt INTEGER NOT NULL,
    succeeded INTEGER NOT NULL,
    scope_violated INTEGER NOT NULL DEFAULT 0,
    tool_degraded INTEGER NOT NULL DEFAULT 0,
    failure_kind TEXT NOT NULL DEFAULT 'none',
    duration_s REAL NOT NULL DEFAULT 0.0,
    created_at TEXT NOT NULL
);
"""


def _columns(db_path: Path, table: str) -> set[str]:
    with sqlite3.connect(db_path) as conn:
        return {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}


def test_sqlite_telemetry_migration_is_idempotent_and_version_reaches_7(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(_LEGACY_TELEMETRY_DDL)
        conn.execute("INSERT INTO schema_meta(key, value) VALUES ('version', '6')")
        conn.commit()
    assert "cached_input_tokens" not in _columns(db_path, "telemetry")
    assert "reasoning_output_tokens" not in _columns(db_path, "telemetry")

    for _ in range(2):  # Opening twice proves the ALTER TABLE migration is idempotent.
        Ledger(db_path)
        assert sqlite_ledger.SCHEMA_VERSION == 7
        assert {"cached_input_tokens", "reasoning_output_tokens"} <= _columns(db_path, "telemetry")
        with sqlite3.connect(db_path) as conn:
            assert conn.execute("SELECT value FROM schema_meta WHERE key = 'version'").fetchone() == ("7",)


def test_record_telemetry_persists_token_breakdown(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    task, _ = ledger.prepare_task(
        run_id="r1", request_id="accounting", project_root=str(tmp_path),
        brief=TaskBrief(goal="account tokens", access=AccessMode.READ_ONLY),
        agent_id="codex", family="openai", model="gpt-5", effort="high",
    )
    attempt, _ = ledger.claim_task_attempt(task_id=task["task_id"], account_key="codex:default", pid=1234)
    ledger.record_telemetry(
        agent_id="codex",
        family="openai",
        role="implement",
        attempt=attempt,
        succeeded=True,
        model="gpt-5",
        effort="high",
        duration_s=1.25,
        task_id=task["task_id"],
        run_id="r1",
        tool_use_count=3,
        input_tokens=1000,
        output_tokens=200,
        cached_input_tokens=800,
        reasoning_output_tokens=50,
    )
    with sqlite3.connect(ledger.db_path) as conn:
        row = conn.execute(
            "SELECT agent_id, family, role, attempt, succeeded, input_tokens, output_tokens, "
            "cached_input_tokens, reasoning_output_tokens FROM telemetry WHERE task_id = ?", (task["task_id"],)
        ).fetchone()
    assert row == ("codex", "openai", "implement", 1, 1, 1000, 200, 800, 50)

    recent = ledger.list_telemetry_summary()["recent"]
    assert (recent[0]["cached_input_tokens"], recent[0]["reasoning_output_tokens"]) == (800, 50)


def test_commit_attempt_result_persists_token_breakdown(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.db")
    task, _ = ledger.prepare_task(
        run_id="r-accounting",
        request_id="req-accounting",
        project_root=str(tmp_path),
        brief=TaskBrief(goal="account tokens", access=AccessMode.READ_ONLY),
        agent_id="codex",
        family="openai",
        model="gpt-5",
        effort="high",
    )
    attempt, slot_id = ledger.claim_task_attempt(task_id=task["task_id"], account_key="codex:default", pid=1234)
    result = TaskExecutionResult(
        run_id="r-accounting",
        task_id=task["task_id"],
        attempt=attempt,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"),
        observed=ObservedReport(
            agent_id="codex",
            family="openai",
            model="gpt-5",
            effort="high",
            cwd=str(tmp_path),
            exit_code=0,
            duration_s=1.0,
            input_tokens=500,
            cached_input_tokens=400,
            output_tokens=100,
            reasoning_output_tokens=25,
        ),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot_id) is True
    with sqlite3.connect(ledger.db_path) as conn:
        row = conn.execute(
            "SELECT input_tokens, cached_input_tokens, output_tokens, reasoning_output_tokens "
            "FROM telemetry WHERE task_id = ? AND attempt = ?",
            (task["task_id"], attempt),
        ).fetchone()
    assert row == (500, 400, 100, 25)
