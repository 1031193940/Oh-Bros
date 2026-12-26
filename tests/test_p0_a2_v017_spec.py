"""P0-A2 spec tests: stateless adapter semantics, v2 usage normalization, watermarks, and lifecycle KPIs."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import audit, runner
from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.adapters.base import AdapterCapabilities, AdapterUsageSemantics, NormalizedEvent, adapter_usage_semantics
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.cursor_agent import CursorAgentAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.adapters.omp import OmpAdapter
from oh_bros.contracts import AccessMode, DecisionKind, TaskBrief, UsageEvent
from oh_bros.storage.sqlite_ledger import Ledger

isolated = phase1.isolated
lab = phase1.lab


def _parse(adapter: object, payload: dict[str, object]) -> NormalizedEvent:
    ev = adapter.parse_event_line(json.dumps(payload))  # type: ignore[attr-defined]
    assert isinstance(ev, NormalizedEvent)
    return ev


def _agy(kind: str, **payload: object) -> NormalizedEvent:
    return _parse(AntigravityAdapter(), {"event": kind, "conversation_id": "agy-s1", kind: payload})


def test_all_adapters_declare_usage_semantics_and_remain_stateless() -> None:
    expected = [
        (CodexAdapter, (True, True, True)),
        (AntigravityAdapter, (False, True, True)),
        (ClaudeCodeAdapter, (True, True, True)),
        (CursorAgentAdapter, (False, False, True)),
        (DeepSeekHarnessAdapter, (True, True, True)),
        (OmpAdapter, (True, True, True)),
    ]
    for cls, flags in expected:
        inst = cls()
        sem = adapter_usage_semantics(inst)
        assert isinstance(sem, AdapterUsageSemantics)
        assert sem == inst.usage_semantics == inst.capabilities.usage_semantics
        assert (sem.input_includes_cache_read, sem.input_includes_cache_write, sem.output_includes_reasoning) == flags
        assert inst.__dict__ == {}
    assert adapter_usage_semantics(SimpleNamespace(capabilities=AdapterCapabilities(direct_read_only=True, resume=False))) is None


def test_adapter_cache_write_and_cursor_breakdown_mapping() -> None:
    claude = _parse(ClaudeCodeAdapter(), {
        "type": "result", "session_id": "cs1", "result": "ok",
        "usage": {"input_tokens": 10, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 5, "output_tokens": 7},
    })
    assert (claude.input_tokens, claude.cached_input_tokens, claude.cache_write_tokens, claude.output_tokens) == (45, 30, 5, 7)

    tool_events = ClaudeCodeAdapter().parse_event_line(json.dumps({
        "type": "assistant", "session_id": "cs1", "message": {
            "id": "m1", "content": [{"type": "tool_use", "id": "t1", "name": "Read"}, {"type": "tool_use", "id": "t2", "name": "Grep"}],
            "usage": {"input_tokens": 10, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 5, "output_tokens": 7},
        },
    }))
    assert isinstance(tool_events, list) and len(tool_events) == 2
    assert tool_events[0].cache_write_tokens == 5 and tool_events[1].cache_write_tokens is None

    cursor = _parse(CursorAgentAdapter(), {
        "type": "result", "subtype": "success", "is_error": False, "session_id": "cur1", "result": "done",
        "usage": {"inputTokens": 10, "cacheReadTokens": 80, "cacheWriteTokens": 5, "outputTokens": 7, "reasoningTokens": 2},
    })
    assert (cursor.input_tokens, cursor.cached_input_tokens, cursor.cache_write_tokens,
            cursor.output_tokens, cursor.reasoning_output_tokens) == (10, 80, 5, 7, 2)

    dsh = _parse(DeepSeekHarnessAdapter(), {
        "type": "final", "sessionId": "d1", "text": "ok",
        "usage": {"inputTokens": 10, "cacheReadTokens": 90, "cacheWriteTokens": 5, "outputTokens": 7, "reasoningTokens": 3},
    })
    assert (dsh.input_tokens, dsh.cached_input_tokens, dsh.cache_write_tokens,
            dsh.output_tokens, dsh.reasoning_output_tokens) == (105, 90, 5, 7, 3)

    omp = _parse(OmpAdapter(), {
        "type": "message_end", "message": {
            "id": "om1", "role": "assistant", "content": [{"type": "text", "text": "ok"}],
            "usage": {"input": 10, "cacheRead": 90, "cacheWrite": 5, "output": 7, "reasoning": 2, "cost": {"total": 0.25}},
        },
    })
    assert (omp.input_tokens, omp.cached_input_tokens, omp.cache_write_tokens,
            omp.output_tokens, omp.reasoning_output_tokens, omp.cost_usd) == (105, 90, 5, 7, 2, pytest.approx(0.25))


def test_section_3_7_normalization_vectors_and_dedup(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "vectors.db")
    # Codex: 100/80/40 -> I=100, R=80, O=40, T=140, N=60
    codex_ev = _parse(CodexAdapter(), {
        "type": "turn.completed", "thread_id": "cx-1",
        "usage": {"input_tokens": 100, "cached_input_tokens": 80, "output_tokens": 40},
    })
    runner.record_round_usage_v2(ledger, [codex_ev], adapter_kind="codex", run_id="r-codex", lifecycle_id="L1", phase_id="p1", attempt=1)
    cx = audit.compute_lifecycle_token_kpis(ledger, run_id="r-codex")
    assert (cx["input_tokens"], cx["cached_input_tokens"], cx["output_tokens"], cx["total_tokens"], cx["net_tokens"], cx["certifiable"]) == (
        100, 80, 40, 140, 60, True,
    )

    # Claude Code: raw 10/30/5, O=7 -> I=45, R=30, W=5, O=7, T=52, N=22; assistant + result deduped
    cc = ClaudeCodeAdapter()
    cc_asst = _parse(cc, {"type": "assistant", "session_id": "cc-1", "message": {
        "id": "msg-1", "content": [{"type": "text", "text": "ok"}],
        "usage": {"input_tokens": 10, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 5, "output_tokens": 7},
    }})
    cc_res = _parse(cc, {"type": "result", "session_id": "cc-1", "result": "ok", "usage": {
        "input_tokens": 10, "cache_read_input_tokens": 30, "cache_creation_input_tokens": 5, "output_tokens": 7,
    }})
    runner.record_round_usage_v2(ledger, [cc_asst, cc_asst, cc_res, cc_res], adapter_kind="claude-code",
                                 run_id="r-claude", lifecycle_id="L1", phase_id="p1", attempt=1)
    cl = audit.compute_lifecycle_token_kpis(ledger, run_id="r-claude")
    assert (cl["input_tokens"], cl["cached_input_tokens"], cl["cache_write_tokens"],
            cl["output_tokens"], cl["total_tokens"], cl["net_tokens"], cl["certifiable"]) == (45, 30, 5, 7, 52, 22, True)

    # Antigravity: 19/43/9 thinking=3 -> I=62, N=28, T=71 while legacy stays (19, 43, 9, 3, None)
    agy_res = _agy("result", status="SUCCESS", usage={"input_tokens": 19, "cache_read_tokens": 43, "output_tokens": 9, "thinking_tokens": 3})
    assert runner._extract_round_usage([agy_res], adapter_kind="antigravity") == (19, 43, 9, 3, None)
    runner.record_round_usage_v2(ledger, [agy_res, agy_res], adapter_kind="antigravity",
                                 run_id="r-agy", lifecycle_id="L1", phase_id="p1", attempt=1)
    ag = audit.compute_lifecycle_token_kpis(ledger, run_id="r-agy")
    assert (ag["input_tokens"], ag["cached_input_tokens"], ag["uncached_input_tokens"],
            ag["output_tokens"], ag["reasoning_output_tokens"], ag["total_tokens"], ag["net_tokens"]) == (62, 43, 19, 9, 3, 71, 28)

    # Cursor, DSH (aggregate-first + dedup), OMP (dedup)
    cur_res = _parse(CursorAgentAdapter(), {
        "type": "result", "subtype": "success", "is_error": False, "session_id": "cur-1", "result": "ok",
        "usage": {"inputTokens": 10, "cacheReadTokens": 80, "cacheWriteTokens": 5, "outputTokens": 7, "reasoningTokens": 2},
    })
    runner.record_round_usage_v2(ledger, [cur_res, cur_res], adapter_kind="cursor-agent", run_id="r-cur", lifecycle_id="L1", phase_id="p2", attempt=1)
    cur = audit.compute_lifecycle_token_kpis(ledger, run_id="r-cur")
    assert (cur["input_tokens"], cur["cache_write_tokens"], cur["reasoning_output_tokens"], cur["total_tokens"], cur["net_tokens"]) == (
        95, 5, 2, 102, 22,
    )

    dsh_step = _parse(DeepSeekHarnessAdapter(), {
        "type": "status", "phase": "step_end", "sessionId": "d-1", "stepIndex": 1,
        "usage": {"inputTokens": 10, "cacheReadTokens": 90, "cacheWriteTokens": 5, "outputTokens": 7, "reasoningTokens": 3},
    })
    dsh_fin = _parse(DeepSeekHarnessAdapter(), {
        "type": "final", "sessionId": "d-1", "text": "ok",
        "usage": {"inputTokens": 10, "cacheReadTokens": 90, "cacheWriteTokens": 5, "outputTokens": 7, "reasoningTokens": 3},
    })
    runner.record_round_usage_v2(ledger, [dsh_step, dsh_fin, dsh_fin], adapter_kind="deepseek-harness",
                                 run_id="r-dsh", lifecycle_id="L1", phase_id="p2", attempt=1)
    assert audit.compute_lifecycle_token_kpis(ledger, run_id="r-dsh")["total_tokens"] == 112
    assert audit.compute_lifecycle_token_kpis(ledger, run_id="r-dsh")["net_tokens"] == 22

    omp_ev = _parse(OmpAdapter(), {
        "type": "message_end", "message": {
            "id": "om-1", "role": "assistant", "content": [{"type": "text", "text": "ok"}],
            "usage": {"input": 10, "cacheRead": 90, "cacheWrite": 5, "output": 7, "cost": {"total": 0.5}},
        },
    })
    runner.record_round_usage_v2(ledger, [omp_ev, omp_ev], adapter_kind="omp", run_id="r-omp", lifecycle_id="L1", phase_id="p2", attempt=1)
    om = audit.compute_lifecycle_token_kpis(ledger, run_id="r-omp")
    assert (om["input_tokens"], om["total_tokens"], om["net_tokens"], om["cost_usd"]) == (105, 112, 22, pytest.approx(0.5))

    # Full lifecycle aggregation across all 6 runs
    life = audit.compute_lifecycle_token_kpis(ledger, "L1")
    assert life["certifiable"] is True and life["accounted_event_count"] == 6
    assert life["total_tokens"] == 140 + 52 + 71 + 102 + 112 + 112
    assert life["net_tokens"] == 60 + 22 + 28 + 22 + 22 + 22
    assert set(life["by_adapter"]) == {"codex", "claude-code", "antigravity", "cursor-agent", "deepseek-harness", "omp"}


def test_codex_3x_resume_watermark_dedup_and_fail_closed(tmp_path: Path) -> None:
    db_path = tmp_path / "codex_resume.db"
    for turn in range(1, 5):  # initial + 3x resume, reopening Ledger each time
        ledger = Ledger(db_path)
        ev = _parse(CodexAdapter(), {
            "type": "turn.completed", "thread_id": "thread-3x",
            "usage": {"input_tokens": turn * 100, "cached_input_tokens": turn * 80, "output_tokens": turn * 40},
        })
        runner.record_round_usage_v2(
            ledger, [ev], adapter_kind="codex", run_id="r-3x", task_id="t1", attempt=turn,
            lifecycle_id="life-3x", phase_id="implement", session_id="thread-3x", is_resume=(turn > 1),
        )
        # Replaying the exact same attempt/round is deduplicated by event_id.
        runner.record_round_usage_v2(
            ledger, [ev], adapter_kind="codex", run_id="r-3x", task_id="t1", attempt=turn,
            lifecycle_id="life-3x", phase_id="implement", session_id="thread-3x", is_resume=(turn > 1),
        )

    ledger = Ledger(db_path)
    rows = ledger.list_usage_events("r-3x")
    assert [(r["total_tokens"], r["net_tokens"]) for r in rows] == [(140, 60)] * 4
    assert ledger.get_usage_watermark("worker", "codex", "thread-3x")["sequence"] == 4
    kpis = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-3x")
    assert (kpis["total_tokens"], kpis["net_tokens"], kpis["complete"], kpis["certifiable"]) == (560, 240, True, True)

    # Resume without prior watermark and regression both fail closed without corrupting watermark.
    orphan = _parse(CodexAdapter(), {
        "type": "turn.completed", "thread_id": "orphan-sess",
        "usage": {"input_tokens": 100, "cached_input_tokens": 80, "output_tokens": 40},
    })
    runner.record_round_usage_v2(ledger, [orphan], adapter_kind="codex", run_id="r-iso", lifecycle_id="life-iso",
                                 session_id="orphan-sess", is_resume=True, attempt=2)
    regressed = _parse(CodexAdapter(), {
        "type": "turn.completed", "thread_id": "thread-3x",
        "usage": {"input_tokens": 350, "cached_input_tokens": 280, "output_tokens": 140},
    })
    runner.record_round_usage_v2(ledger, [regressed], adapter_kind="codex", run_id="r-iso", lifecycle_id="life-iso",
                                 session_id="thread-3x", is_resume=True, attempt=5)
    iso = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-iso")
    assert iso["certifiable"] is False and iso["isolated_event_count"] == 2
    assert iso["isolation_reasons"] == {"missing_previous": 1, "regression": 1}
    assert ledger.get_usage_watermark("worker", "codex", "thread-3x")["sequence"] == 4


def test_antigravity_partial_steps_reconciliation_and_resume_mutex(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "agy_reconcile.db")
    steps = [
        _agy("step_update", step_type="agent_response", state="DONE", step_index=0, usage={"input_tokens": 12, "cache_read_tokens": 2}),
        _agy("step_update", step_type="agent_response", state="DONE", step_index=1, usage={"input_tokens": 6, "cache_read_tokens": 20}),
        _agy("step_update", step_type="agent_response", state="DONE", step_index=1, usage={"input_tokens": 6, "cache_read_tokens": 20}),
        _agy("step_update", step_type="checkpoint", state="DONE", step_index=2, usage={"input_tokens": 1, "cache_read_tokens": 21}),
    ]
    # Legacy stays (None,)*5 for non-resume step-only stream.
    assert runner._extract_round_usage(steps, adapter_kind="antigravity") == (None,) * 5

    # v2 records deduplicated DONE steps as partial_steps (isolated until result arrives).
    runner.record_round_usage_v2(ledger, steps, adapter_kind="antigravity", run_id="r-agy", task_id="t1",
                                 attempt=1, lifecycle_id="life-agy", session_id="agy-s1", is_resume=False)
    row_partial, = ledger.list_usage_events("r-agy")
    assert row_partial["counter_scope"] == "partial_steps" and row_partial["completeness"] == "partial"
    assert row_partial["total_tokens"] is None and json.loads(row_partial["raw_json"])["input_tokens"] == 19
    before = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-agy")
    assert before["certifiable"] is False and before["unreconciled_partial_steps_count"] == 1 and before["total_tokens"] == 0

    # Authoritative result arrives: replaces partial_steps, never double-added.
    result1 = _agy("result", status="SUCCESS", usage={"input_tokens": 19, "cache_read_tokens": 43, "output_tokens": 9, "thinking_tokens": 3})
    runner.record_round_usage_v2(ledger, [*steps, result1], adapter_kind="antigravity", run_id="r-agy", task_id="t1",
                                 attempt=1, lifecycle_id="life-agy", session_id="agy-s1", is_resume=False)
    after = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-agy")
    assert (after["input_tokens"], after["cached_input_tokens"], after["output_tokens"],
            after["total_tokens"], after["net_tokens"]) == (62, 43, 9, 71, 28)
    assert (after["reconciled_partial_steps_count"], after["unreconciled_partial_steps_count"],
            after["isolated_event_count"], after["certifiable"]) == (1, 0, 0, True)

    # Resumed round with BOTH DONE steps AND cumulative result picks ONE (cumulative diff), never both.
    res_step = _agy("step_update", step_type="agent_response", state="DONE", step_index=4,
                    usage={"input_tokens": 6, "cache_read_tokens": 3, "output_tokens": 4, "thinking_tokens": 1})
    result2 = _agy("result", status="SUCCESS", usage={"input_tokens": 25, "cache_read_tokens": 46, "output_tokens": 13, "thinking_tokens": 4})
    runner.record_round_usage_v2(ledger, [res_step, result2], adapter_kind="antigravity", run_id="r-agy", task_id="t1",
                                 attempt=2, lifecycle_id="life-agy", session_id="agy-s1", is_resume=True)
    resumed = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-agy")
    assert (resumed["input_tokens"], resumed["cached_input_tokens"], resumed["output_tokens"],
            resumed["total_tokens"], resumed["net_tokens"], resumed["certifiable"]) == (71, 46, 13, 84, 38, True)

    # Resume with steps only (no result) uses turn_delta on step_delta stream.
    runner.record_round_usage_v2(ledger, [res_step], adapter_kind="antigravity", run_id="r-step", task_id="t2",
                                 attempt=2, lifecycle_id="life-step", session_id="agy-step-only", is_resume=True)
    step_kpis = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="life-step")
    assert (step_kpis["input_tokens"], step_kpis["total_tokens"], step_kpis["net_tokens"], step_kpis["certifiable"]) == (9, 13, 10, True)


def test_runner_usage_v2_flag_gating_and_codex_resume_e2e(lab, monkeypatch) -> None:
    brief = TaskBrief(goal="inspect", role="explore")
    row, _ = lab.db.prepare_task(
        run_id="r-e2e", request_id="req1", project_root=str(lab.repo), brief=brief,
        agent_id="codex", family="openai", model="flagship-model", effort="high",
    )
    lab.db.set_run_lifecycle_id("r-e2e", "life-e2e")
    task_id = row["task_id"]
    turn_counter = {"n": 0}

    def fake_invocation(self, *, cwd, resume_session_id, **options):
        turn_counter["n"] += 1
        n = turn_counter["n"]
        frames = [
            {"type": "thread.started", "thread_id": resume_session_id or "th-e2e"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nOK"}},
            {"type": "turn.completed", "thread_id": resume_session_id or "th-e2e",
             "usage": {"input_tokens": n * 100, "cached_input_tokens": n * 80, "output_tokens": n * 40}},
        ]
        script = "\n".join(f"print({json.dumps(f)!r})" for f in frames)
        argv = [sys.executable, "-I", "-c", script]
        if resume_session_id:
            argv.extend(["resume", resume_session_id])
        return SimpleNamespace(argv=argv, env=os.environ.copy(), cwd=cwd, stdin_bytes=b"", last_message_file=None, notes=[])

    monkeypatch.setattr(CodexAdapter, "build_invocation", fake_invocation)
    # Explicitly disabling perf_rollout.usage_v2 keeps usage_events empty.
    prefs = phase1.put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  usage_v2: false\n")
    r1 = runner.execute_task(task_id, paths=lab.paths)
    assert r1.observed.session_id == "th-e2e" and lab.db.list_usage_events("r-e2e") == []

    # Default perf_rollout.usage_v2=True records fresh + 2x resume on a second task.
    prefs.unlink()
    assert runner.load_perf_rollout_config(lab.paths).usage_v2 is True
    turn_counter["n"] = 0
    row2, _ = lab.db.prepare_task(
        run_id="r-e2e", request_id="req2", project_root=str(lab.repo), brief=brief,
        agent_id="codex", family="openai", model="flagship-model", effort="high",
    )
    t2 = row2["task_id"]
    for idx in range(3):
        if idx > 0:
            lab.db.record_decision(
                run_id="r-e2e", task_id=t2, expected_revision=lab.db.get_task(t2)["revision"],
                decision=DecisionKind.CONTINUE, new_brief=brief.model_copy(update={"session_mode": "resume"}),
            )
        res = runner.execute_task(t2, paths=lab.paths)
        assert res.observed.session_id == "th-e2e", res.observed.failure_detail

    kpis = audit.compute_lifecycle_token_kpis(lab.db, lifecycle_id="life-e2e")
    assert (kpis["accounted_event_count"], kpis["total_tokens"], kpis["net_tokens"], kpis["certifiable"]) == (3, 420, 180, True)


def test_write_task_usage_v2_rollback_requires_disabling_evidence_delivery(lab, monkeypatch) -> None:
    def fake_invocation(self, *, cwd, resume_session_id, **options):
        frames = [
            {"type": "thread.started", "thread_id": "th-write"},
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nOK"}},
            {"type": "turn.completed", "thread_id": "th-write",
             "usage": {"input_tokens": 100, "cached_input_tokens": 80, "output_tokens": 40}},
        ]
        script = "from pathlib import Path\nPath('core.py').write_text('answer = 42\\n')\n" + "\n".join(
            f"print({json.dumps(f)!r})" for f in frames
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script], env=os.environ.copy(),
            cwd=cwd, stdin_bytes=b"", last_message_file=None, notes=[],
        )

    monkeypatch.setattr(CodexAdapter, "build_invocation", fake_invocation)
    brief = TaskBrief(goal="update core", role="implement", access=AccessMode.WRITE, write_scope=["core.py"])

    # Disabling usage_v2 alone with default evidence_delivery=true still records and links usage_events.
    phase1.put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  usage_v2: false\n")
    cfg = runner.load_perf_rollout_config(lab.paths)
    assert cfg.usage_v2 is False and cfg.evidence_delivery is True
    row1, _ = lab.db.prepare_task(
        run_id="r-write-linked", request_id="w1", project_root=str(lab.repo), brief=brief,
        agent_id="codex", family="openai", model="flagship-model", effort="high",
    )
    res1 = runner.execute_task(row1["task_id"], paths=lab.paths)
    assert res1.observed.session_id == "th-write"
    linked_usage = lab.db.list_usage_events("r-write-linked")
    assert len(linked_usage) == 1
    with sqlite3.connect(lab.paths.db_path) as conn:
        delivery_links = [
            r[0] for r in conn.execute("SELECT usage_event_id FROM evidence_delivery WHERE run_id=?", ("r-write-linked",))
        ]
    assert delivery_links and all(uid == linked_usage[0]["id"] for uid in delivery_links)

    # Disabling both usage_v2 and evidence_delivery suppresses usage_events for write tasks.
    phase1.put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  usage_v2: false\n  evidence_delivery: false\n")
    cfg_off = runner.load_perf_rollout_config(lab.paths)
    assert cfg_off.usage_v2 is False and cfg_off.evidence_delivery is False
    row2, _ = lab.db.prepare_task(
        run_id="r-write-off", request_id="w2", project_root=str(lab.repo), brief=brief,
        agent_id="codex", family="openai", model="flagship-model", effort="high",
    )
    res2 = runner.execute_task(row2["task_id"], paths=lab.paths)
    assert res2.observed.session_id == "th-write"
    assert lab.db.list_usage_events("r-write-off") == []


def test_audit_lifecycle_kpis_host_worker_split_and_legacy_db_readonly(tmp_path: Path) -> None:
    # Missing DB never creates a file and returns non-certifiable zeros.
    missing = tmp_path / "missing.db"
    empty = audit.compute_lifecycle_token_kpis(missing, lifecycle_id="L-none")
    assert not missing.exists() and empty["certifiable"] is False and empty["blocking_reasons"] == ["no_usage_events"]

    # Legacy DB without usage_events table stays read-only and returns zeros.
    legacy_db = tmp_path / "legacy.db"
    with sqlite3.connect(legacy_db) as conn:
        conn.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO schema_meta VALUES ('version', '4')")
    before = legacy_db.read_bytes()
    assert audit.compute_lifecycle_token_kpis(legacy_db, run_id="r1")["event_count"] == 0
    assert legacy_db.read_bytes() == before

    # Host + worker + unknown-semantics fail-closed aggregation.
    ledger = Ledger(tmp_path / "split.db")
    sem = AdapterUsageSemantics(input_includes_cache_read=True, input_includes_cache_write=True, output_includes_reasoning=True)
    ledger.record_usage_event_with_watermark(UsageEvent(
        lifecycle_id="L-mix", phase_id="p1", run_id="r1", source="host", adapter="antigravity",
        session_key="h1", sequence=1, event_id="h-1", counter_scope="turn_delta", semantics=sem,
        input_tokens=200, cached_input_tokens=150, output_tokens=30,
    ))
    ledger.record_usage_event_with_watermark(UsageEvent(
        lifecycle_id="L-mix", phase_id="p1", run_id="r2", source="worker", adapter="codex",
        session_key="w1", sequence=1, event_id="w-1", counter_scope="session_cumulative", new_session=True,
        semantics=sem, input_tokens=100, cached_input_tokens=80, output_tokens=40,
    ))
    mix = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="L-mix")
    assert (mix["host_total_tokens"], mix["host_net_tokens"], mix["worker_total_tokens"], mix["worker_net_tokens"]) == (230, 80, 140, 60)
    assert mix["run_ids"] == ["r1", "r2"] and mix["certifiable"] is True

    # Unknown adapter and Cursor missing cache fields both fail closed (never fabricate 0).
    runner.record_round_usage_v2(
        ledger, [NormalizedEvent(kind="final", input_tokens=50, output_tokens=10)],
        adapter_kind="unknown-cli", run_id="r3", lifecycle_id="L-mix", phase_id="p2", attempt=1,
    )
    cursor_incomplete = _parse(CursorAgentAdapter(), {
        "type": "result", "subtype": "success", "is_error": False, "session_id": "cur-miss", "result": "ok",
        "usage": {"inputTokens": 13, "outputTokens": 5},
    })
    runner.record_round_usage_v2(
        ledger, [cursor_incomplete], adapter_kind="cursor-agent",
        run_id="r4", lifecycle_id="L-mix", phase_id="p2", attempt=1,
    )
    bad = audit.compute_lifecycle_token_kpis(ledger, lifecycle_id="L-mix")
    assert bad["certifiable"] is False and bad["isolated_event_count"] == 2
    assert bad["isolation_reasons"] == {"incomplete_counters": 1, "unknown_source_or_semantics": 1}
