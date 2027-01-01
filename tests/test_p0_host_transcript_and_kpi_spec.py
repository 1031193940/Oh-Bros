import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from oh_bros import audit, bench, hooks_cmd as hooks
from oh_bros.contracts import TaskBrief
from oh_bros.paths import OhBrosPaths
from oh_bros.storage.host_context import (
    get_host_projection_bytes,
    get_run_checkpoint_epoch,
    host_context_dir,
    load_conversation_cursor,
)
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture
def paths(tmp_path: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path, config_dir=tmp_path, cache_dir=tmp_path, db_path=tmp_path / "ledger.db",
        runs_dir=tmp_path / "runs", default_worktree_root=tmp_path, global_plugin_dir=tmp_path,
    )


@pytest.fixture
def ledger(paths: OhBrosPaths) -> Ledger:
    return Ledger(paths.db_path)


def _line(step: int, kind: str = "PLANNER_RESPONSE", **fields: Any) -> bytes:
    return (json.dumps({"type": kind, "step_index": step, "created_at": "private-time", **fields},
                       ensure_ascii=False) + "\n").encode("utf-8")


def test_incremental_tail_and_single_checkpoint(paths, ledger):
    path = paths.data_dir / "transcript.jsonl"
    writer = Mock(wraps=ledger)

    def poll():
        return hooks._poll_host_transcript(
            paths, conversation_id="conversation", transcript_path=path, ledger=writer,
            bound_run_ids=["r1"], allow_inject=True,
        )

    first = _line(1, input_tokens=100, cache_read_tokens=50, output_tokens=8,
                  prompt="private-正文", thinking="private-thought", tool_args={"key": "private-secret"})
    path.write_bytes(first)
    assert poll() is None
    row, = ledger.list_host_usage("r1")
    assert row["source"] == "antigravity_transcript" and row["attribution"] == ""
    assert (row["input_tokens"], row["cached_input_tokens"], row["output_tokens"]) == (100, 50, 8)
    assert row["host_call_id"] == hashlib.sha256(b"conversation:1:private-time:PLANNER_RESPONSE").hexdigest()[:32]
    assert load_conversation_cursor(paths, "conversation")["byte_offset"] == len(first)
    assert poll() is None and writer.record_host_usage.call_count == 1

    second = _line(2, input_tokens=200, output_tokens=False)
    with path.open("ab") as stream:
        stream.write(second[:20])
    assert poll() is None and writer.record_host_usage.call_count == 1
    assert load_conversation_cursor(paths, "conversation")["byte_offset"] == len(first)
    assert get_run_checkpoint_epoch(paths, "r1") == 0
    with path.open("ab") as stream:
        stream.write(second[20:] + b"invalid\n[]\n" + _line(3, "CHECKPOINT", output_tokens=0))
    message = poll()
    assert "checkpoint step 3" in message and "r1" in message and "view='recovery'" in message
    assert len(message) <= 600 and "private" not in message
    assert get_host_projection_bytes(paths, "r1")["hook_inject"] == len(message.encode("utf-8"))
    assert poll() is None and writer.record_host_usage.call_count == 3
    assert get_run_checkpoint_epoch(paths, "r1") == 1
    rows = ledger.list_host_usage("r1")
    assert rows[1]["output_tokens"] is None
    assert rows[2]["source"] == "antigravity_checkpoint" and rows[2]["output_tokens"] == 0

    cursor_file, = host_context_dir(paths).glob("conv-*.json")
    raw = cursor_file.read_text(encoding="utf-8")
    assert "private" not in raw and "transcript.jsonl" not in raw
    cursor = json.loads(raw)
    assert set(cursor) == {"path_sha256", "file_ino", "file_size", "byte_offset", "last_step_index",
                           "last_checkpoint_step", "last_injected_checkpoint_step", "last_input_total"}
    assert cursor["byte_offset"] == cursor["file_size"] == path.stat().st_size
    assert cursor["last_injected_checkpoint_step"] == cursor["last_checkpoint_step"] == cursor["last_step_index"] == 3


def test_oversized_transcript_line_skips_without_wedging(paths, ledger, monkeypatch):
    monkeypatch.setattr(hooks, "_TRANSCRIPT_POLL_CHUNK_BYTES", 128)
    monkeypatch.setattr(hooks, "_TRANSCRIPT_POLL_SKIP_LIMIT_BYTES", 256)
    path = paths.data_dir / "transcript.jsonl"

    def poll(conversation_id):
        return hooks._poll_host_transcript(
            paths, conversation_id=conversation_id, transcript_path=path, ledger=ledger,
            bound_run_ids=["r1"], allow_inject=True,
        )

    oversized = b'{"type":"OTHER","pad":"' + b"x" * 160
    path.write_bytes(oversized)
    assert poll("conv") is None
    cursor = load_conversation_cursor(paths, "conv")
    assert cursor["skipping_oversized_line"] is True and cursor["byte_offset"] == len(oversized)
    with path.open("ab") as stream:
        stream.write(b'{"type":"CHECKPOINT","step_index":99}')
    assert poll("conv") is None
    # While skipping an oversized (>chunk) line, poll status is `backlog` -> forces full text (-1).
    assert get_run_checkpoint_epoch(paths, "r1") == -1
    with path.open("ab") as stream:
        stream.write(b'"}\n' + _line(5, "CHECKPOINT", output_tokens=2))
    assert "checkpoint step 5" in poll("conv")
    cursor = load_conversation_cursor(paths, "conv")
    assert "skipping_oversized_line" not in cursor and cursor["byte_offset"] == path.stat().st_size
    assert get_run_checkpoint_epoch(paths, "r1") == 1

    first = _line(1, input_tokens=7)
    path.write_bytes(first + b'{"pad":"' + b"y" * 600 + b'"}\n' + _line(2, "CHECKPOINT"))
    assert poll("conv2") is None
    assert any(row["input_tokens"] == 7 for row in ledger.list_host_usage("r1"))
    assert poll("conv2") is None
    assert load_conversation_cursor(paths, "conv2")["byte_offset"] == len(first) + 256
    for _ in range(3):
        message = poll("conv2")
        if message is not None:
            break
    assert "checkpoint step 2" in message
    cursor = load_conversation_cursor(paths, "conv2")
    assert "skipping_oversized_line" not in cursor and cursor["byte_offset"] == path.stat().st_size

    path.write_bytes(oversized)
    assert poll("conv3") is None
    assert load_conversation_cursor(paths, "conv3")["skipping_oversized_line"] is True
    path.write_bytes(_line(0, "CHECKPOINT"))
    assert "checkpoint step 0" in poll("conv3")
    assert "skipping_oversized_line" not in load_conversation_cursor(paths, "conv3")


@pytest.mark.parametrize("append_response", [False, True])
def test_stop_leaves_checkpoint_for_next_invocation(paths, append_response):
    path = paths.data_dir / "transcript.jsonl"
    path.write_bytes(_line(4, "CHECKPOINT"))
    options = dict(conversation_id="conv", transcript_path=path, bound_run_ids=["r1"])
    assert hooks._poll_host_transcript(paths, **options, allow_inject=False) is None
    cursor = load_conversation_cursor(paths, "conv")
    assert cursor["last_checkpoint_step"] == 4 and cursor["last_injected_checkpoint_step"] == -1
    assert cursor["byte_offset"] == path.stat().st_size
    assert get_run_checkpoint_epoch(paths, "r1") == 1
    assert not get_host_projection_bytes(paths, "r1")

    if append_response:
        with path.open("ab") as stream:
            stream.write(_line(5, "PLANNER_RESPONSE"))
    message = hooks._poll_host_transcript(paths, **options, allow_inject=True)
    assert message == hooks._checkpoint_anchor(paths.db_path, ["r1"], 4)
    cursor = load_conversation_cursor(paths, "conv")
    assert cursor["byte_offset"] == path.stat().st_size
    assert cursor["last_injected_checkpoint_step"] == 4
    assert hooks._poll_host_transcript(paths, **options, allow_inject=True) is None
    assert get_run_checkpoint_epoch(paths, "r1") == 1
    assert get_host_projection_bytes(paths, "r1")["hook_inject"] == len(message.encode("utf-8"))


def test_unbound_checkpoint_is_skipped_and_truncation_resets_steps(paths):
    path = paths.data_dir / "transcript.jsonl"
    path.write_bytes(_line(10, "CHECKPOINT"))
    options = dict(conversation_id="conv", transcript_path=path, allow_inject=True)
    assert hooks._poll_host_transcript(paths, **options, bound_run_ids=[]) is None
    assert hooks._poll_host_transcript(paths, **options, bound_run_ids=["r-late"]) is None
    assert get_run_checkpoint_epoch(paths, "r-late") == 0

    path.write_bytes(_line(0, "CHECKPOINT"))
    message = hooks._poll_host_transcript(paths, **options, bound_run_ids=["r-late"])
    assert message == hooks._checkpoint_anchor(paths.db_path, ["r-late"], 0)
    assert load_conversation_cursor(paths, "conv")["last_step_index"] == 0
    assert get_run_checkpoint_epoch(paths, "r-late") == 1


def test_truncation_and_rotation(paths, ledger):
    path = paths.data_dir / "transcript.jsonl"

    def poll():
        return hooks._poll_host_transcript(
            paths, conversation_id="conv", transcript_path=path, ledger=ledger, bound_run_ids=["r1"],
        )

    assert poll() is None
    path.write_bytes(_line(1, input_tokens=12))
    poll()
    path.write_bytes(b"")
    assert poll() is None and load_conversation_cursor(paths, "conv")["byte_offset"] == 0
    path.write_bytes(_line(2, input_tokens=12))
    poll()
    path.rename(path.with_suffix(".old"))
    path.write_bytes(_line(3, input_tokens=123))
    poll()
    path = path.with_suffix(".new")
    path.write_bytes(_line(4, input_tokens=1234))
    poll()
    assert [row["input_tokens"] for row in ledger.list_host_usage("r1")] == [12, 12, 123, 1234]


def test_multi_run_single_charge_and_shared_invalidation(paths, ledger):
    transcript = paths.data_dir / "transcript.jsonl"
    transcript.write_bytes(_line(1, "CHECKPOINT", input_tokens=4, output_tokens=1))
    anchor = hooks._poll_host_transcript(
        paths, conversation_id="conv", transcript_path=transcript, bound_run_ids=["r1", "r2"], allow_inject=True,
    )
    assert "r1" in anchor and "r2" in anchor
    row, = ledger.list_host_usage("r1")
    assert row["attribution"] == "unattributed" and not ledger.list_host_usage("r2")
    assert [get_run_checkpoint_epoch(paths, run_id) for run_id in ("r1", "r2")] == [1, 1]
    assert not get_host_projection_bytes(paths, "r2")


def test_busy_ledger_retries_tail_without_reinjecting(paths, ledger):
    path = paths.data_dir / "transcript.jsonl"
    prefix = _line(1, "OTHER")
    path.write_bytes(prefix + _line(2, input_tokens=1) + _line(3, "CHECKPOINT", output_tokens=3))
    busy = Mock()
    busy.record_host_usage.side_effect = sqlite3.OperationalError("database is locked")
    options = dict(conversation_id="conv", transcript_path=path, bound_run_ids=["r1"], allow_inject=True)
    assert "checkpoint step 3" in hooks._poll_host_transcript(paths, **options, ledger=busy)
    busy.record_host_usage.assert_called_once()
    assert load_conversation_cursor(paths, "conv")["byte_offset"] == len(prefix)
    assert hooks._poll_host_transcript(paths, **options, ledger=ledger) is None
    assert len(ledger.list_host_usage("r1")) == 2
    assert get_run_checkpoint_epoch(paths, "r1") == 1


def test_rejected_path_and_unbound_transcript_never_create_ledger(paths, monkeypatch):
    path = paths.data_dir / "transcript.jsonl"
    path.write_bytes(_line(1, "CHECKPOINT", input_tokens=42))
    options = dict(conversation_id="conv", transcript_path=path, allow_inject=True)
    with monkeypatch.context() as patch:
        patch.setattr(hooks, "_is_symlink_or_reparse", lambda path: True)
        assert hooks._poll_host_transcript(paths, **options, bound_run_ids=["r1"]) is None
    assert not host_context_dir(paths).exists()
    assert hooks._poll_host_transcript(paths, **options, bound_run_ids=[]) is None
    assert load_conversation_cursor(paths, "conv")["byte_offset"] == path.stat().st_size
    assert not paths.db_path.exists()


def test_input_drop_across_polls_includes_cache_and_requires_more_than_sixty_percent(paths, ledger):
    path = paths.data_dir / "transcript.jsonl"

    def poll():
        return hooks._poll_host_transcript(
            paths, conversation_id="conv", transcript_path=path, bound_run_ids=["r1"], ledger=ledger, allow_inject=True,
        )

    path.write_bytes(_line(1, input_tokens=500_000) + _line(2, input_tokens=10_000, cache_read_tokens=190_000))
    assert poll() is None and get_run_checkpoint_epoch(paths, "r1") == 0
    with path.open("ab") as stream:
        stream.write(_line(3, input_tokens=True) + _line(4, input_tokens=25_000))
    assert "checkpoint step 4" in poll()
    assert poll() is None and get_run_checkpoint_epoch(paths, "r1") == 1
    assert len(ledger.list_host_usage("r1")) == 3


@pytest.mark.parametrize("section", ["mode: off", 'mode: "off"', "host: {transcript_polling: false}"])
def test_disabled_polling(paths, section):
    (paths.config_dir / "preferences.yaml").write_text(f"context_budget:\n  {section}\n", encoding="utf-8")
    path = paths.data_dir / "transcript.jsonl"
    path.write_bytes(_line(1, "CHECKPOINT", output_tokens=4))
    assert hooks._poll_host_transcript(
        paths, conversation_id="conv", transcript_path=path, bound_run_ids=["r1"], allow_inject=True,
    ) is None
    assert not host_context_dir(paths).exists() and not paths.db_path.exists()


def test_hooks_merge_anchor_and_stop_observes_without_injection(paths, ledger, monkeypatch):
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setattr(hooks, "resolve_paths", lambda: paths)
    monkeypatch.setattr(hooks, "_root_supports_dirty_scan", lambda *args, **kwargs: False)
    monkeypatch.setattr(hooks, "_is_git_workspace", lambda root: False)
    monkeypatch.setattr(hooks, "_read_cached_roster", lambda db: "roster")
    ledger.ensure_run("active", str(paths.data_dir))
    ledger.ensure_run("other", str(paths.data_dir / "other"))
    ledger.ensure_run("done", str(paths.data_dir))
    ledger.set_run_applied("done", applied_state="applied")
    task, _ = ledger.prepare_task(
        run_id="active", request_id="request", project_root=str(paths.data_dir),
        brief=TaskBrief(goal="review", access="read_only"), agent_id="native:research",
        family="native", model=None, effort=None,
    )
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='needs_decision' WHERE task_id=?", (task["task_id"],))
    path = paths.data_dir / "transcript.jsonl"
    path.write_bytes(_line(1, "CHECKPOINT", input_tokens=1))
    payload = {"conversationId": "conv", "transcriptPath": str(path), "workspaceRoot": str(paths.data_dir)}
    result = hooks.handle_pre_invocation({**payload, "lastUserInput": "/bros-review changes"})
    roster, anchor = result["injectSteps"]
    assert roster == {"systemMessage": {"systemMessage": "roster"}}
    message = anchor["systemMessage"]["systemMessage"]
    assert "run_id='active'" in message and task["task_id"] in message and task["lease_token"] not in message
    assert hooks.handle_pre_invocation(payload) == {}
    with path.open("ab") as stream:
        stream.write(_line(2, "CHECKPOINT", output_tokens=2))
    assert hooks.handle_stop({"conversation_id": "conv", "transcript_path": str(path)}) == {"decision": "allow"}
    assert [get_run_checkpoint_epoch(paths, run) for run in ("active", "other", "done")] == [2, 0, 0]
    assert [row["attribution"] for row in ledger.list_host_usage("active")] == ["", ""]
    assert load_conversation_cursor(paths, "conv")["last_injected_checkpoint_step"] == 1
    with path.open("ab") as stream:
        stream.write(_line(3, "CHECKPOINT"))
    assert hooks.handle_pre_invocation(payload) == {}
    assert load_conversation_cursor(paths, "conv")["last_checkpoint_step"] == 2
    resumed = hooks.handle_pre_invocation({**payload, "lastUserInput": "/bros-review continue"})
    assert any("checkpoint step 3" in step["systemMessage"]["systemMessage"] for step in resumed["injectSteps"])
    assert load_conversation_cursor(paths, "conv")["last_injected_checkpoint_step"] == 3
    assert get_run_checkpoint_epoch(paths, "active") == 3
    assert hooks.handle_pre_invocation(payload) == {}


def test_strict_audit_requires_complete_worker_and_host(ledger):
    def complete():
        return audit.compute_run_token_kpis(ledger, "r1")["strict_end_to_end_complete"]

    worker = dict(run_id="r1", agent_id="agent", family="family", role="implement", input_tokens=2, output_tokens=1)
    ledger.record_telemetry(**worker)
    assert not complete()
    ledger.record_host_usage("r1", "call", input_tokens=0)
    assert not complete()
    ledger.record_host_usage("r1", "call", output_tokens=0)
    assert complete()
    ledger.record_telemetry(**worker, rounds_missing_usage=1)
    assert not complete()


@pytest.mark.parametrize(("extra", "rows", "legacy", "strict"), [
    ({}, 1, True, True),
    ({"host_usage_count": 0}, 0, True, False),
    ({"host_usage_count": 2}, 2, True, True),
    ({"host_tokens": None}, 0, False, False),
    ({"host_calls_missing": 1}, 1, False, False),
    ({"rounds_missing_usage": 1}, 1, False, False),
])
def test_strict_bench_preserves_legacy_determinability(extra, rows, legacy, strict):
    attempt = {"delivery_unit_id": "unit", "agent_tokens": 3, "host_tokens": 0, **extra}
    pair = {"delivery_unit_id": "unit", "kind": "report", "arm": {"attempts": [attempt, attempt]}}
    trial = bench._trial_metrics(pair, "arm")
    totals = bench._arm_totals([trial, trial])
    assert totals["host_usage_rows"] == 4 * rows
    assert totals["end_to_end_determinable"] is legacy
    assert totals["strict_end_to_end_complete"] is strict
