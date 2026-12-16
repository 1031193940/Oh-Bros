import hashlib
import json
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import BreakerState, CircuitBreakerRecord, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.artifacts import cap_mcp_json, read_artifact_slice
from oh_bros.storage.host_context import get_host_projection_bytes, record_checkpoint_invalidation
from oh_bros.storage.mission_view import render_recovery_view
from oh_bros.storage.sqlite_ledger import Ledger

RUN = "r-focus"


def _seed_tasks(states: list[str]) -> list[str]:
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    task_ids = []
    for number, state in enumerate(states):
        task, _ = ledger.prepare_task(
            run_id=RUN, request_id=f"req-{number}", project_root=str(Path.cwd()), brief=TaskBrief(goal="test"),
            agent_id="codex", family="openai", model=None, effort=None, provider_channel="openai:default",
        )
        task_ids.append(task["task_id"])
        with sqlite3.connect(paths.db_path) as connection:
            connection.execute(
                "UPDATE tasks SET state=?, updated_at=?, digest=? WHERE task_id=?",
                (state, f"2026-01-01T00:{number // 60:02d}:{number % 60:02d}Z",
                 "进度" * (100 if state == "needs_decision" else 1), task["task_id"]),
            )
    return task_ids


def test_artifact_digest_pins_the_whole_file() -> None:
    paths = resolve_paths()
    path = paths.runs_dir / RUN / "report.md"
    path.parent.mkdir(parents=True)
    data = b"a" * 65536 + b"b" * 80
    path.write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    output_size = 0
    for expected in (None, f" {digest.upper()} ", "0" * 64):
        options = {"expected_sha256": expected} if expected else {}
        page = read_artifact_slice(path, offset=65530, limit=64, **options)
        raw = mcp_server.oh_bros_artifact(str(path), offset=65530, limit=64, **options)
        output_size += len(raw.encode())
        if expected == "0" * 64:
            assert page == {
                "exists": True, "path": str(path), "offset": 65530, "bytes_read": 0,
                "total_bytes": len(data), "has_more": False, "next_offset": None, "content": "",
                "stale_artifact": True, "expected_sha256": expected, "actual_sha256": digest,
            }
            assert json.loads(raw) == {"ok": False, "error": "stale_artifact", **page}
        else:
            assert page["content"] == "a" * 6 + "b" * 58
            if expected:
                assert page["sha256"] == digest
            else:
                assert "sha256" not in page
            assert json.loads(raw) == {"ok": True, **page}
    assert get_host_projection_bytes(paths, RUN)["artifact"] == output_size


def test_focus_trims_tail_and_legacy_keeps_newest() -> None:
    payload = {"run_id": RUN, "tasks": [letter * 100 for letter in "abc"]}
    assert json.loads(cap_mcp_json(payload, 215))["tasks"] == ["c" * 100]
    assert json.loads(cap_mcp_json(payload, 215, trim_tasks_from_front=False))["tasks"] == ["a" * 100]


def test_poll_and_checkpoint_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    _seed_tasks(["running"])
    paths = resolve_paths()
    refresh = Mock(wraps=mcp_server.update_mission_file)
    monkeypatch.setattr(mcp_server, "update_mission_file", refresh)
    first = mcp_server.oh_bros_status(RUN)
    assert mcp_server.oh_bros_status(RUN, view="legacy") == first
    refresh.assert_called_once()
    full = mcp_server.oh_bros_status(RUN, view="focus")
    cursor = json.loads(full)["cursor"]
    unchanged = mcp_server.oh_bros_status(RUN, view="focus", cursor=cursor)
    assert len(unchanged.encode()) < 200
    assert json.loads(unchanged) == {"ok": True, "run_id": RUN, "view": "focus", "cursor": cursor, "changed": False}
    refresh.assert_called_once()
    assert get_host_projection_bytes(paths, RUN)["status"] == len((first * 2 + full + unchanged).encode())
    record_checkpoint_invalidation(paths, "conv-1", 42, [RUN])
    reset = json.loads(mcp_server.oh_bros_status(RUN, view="focus", cursor=cursor))
    assert reset["reset"] and reset["cursor"] != cursor and reset["tasks"]
    assert reset.get("changed") is not False


def test_focus_blocker_survives_trimming_and_breakers_are_run_scoped() -> None:
    task_ids = _seed_tasks(["needs_decision"] + ["accepted"] * 30)
    ledger = Ledger(resolve_paths().db_path)
    ledger.save_breaker(CircuitBreakerRecord(key="account:kimi:default", state=BreakerState.HALF_OPEN))
    snapshot = json.loads(mcp_server.oh_bros_status(RUN, view="focus"))
    assert snapshot["total_tasks"] == 31 and snapshot["task_counts"] == {"accepted": 30, "needs_decision": 1}
    assert snapshot["tasks"][0]["id"] == task_ids[0] and len(snapshot["tasks"]) < 31
    assert snapshot["active_breakers"] == [] and snapshot["all_breakers_count"] == 1
    selected = json.loads(mcp_server.oh_bros_status(RUN, view="focus", task_id=task_ids[2], cursor=snapshot["cursor"]))
    assert [task["id"] for task in selected["tasks"]] == [task_ids[2]]
    assert set(selected["tasks"][0]) == {"id", "role", "state", "int", "rev", "att"}
    limited = json.loads(mcp_server.oh_bros_status(RUN, view="focus", limit=2))
    assert [task["id"] for task in limited["tasks"]] == [task_ids[0], task_ids[-1]]
    assert limited["total_tasks"] == 31 and limited["cursor"] != snapshot["cursor"]
    ledger.save_breaker(CircuitBreakerRecord(key="channel:openai:default", state=BreakerState.OPEN))
    changed = json.loads(mcp_server.oh_bros_status(RUN, view="focus", cursor=snapshot["cursor"]))
    assert [entry["key"] for entry in changed["active_breakers"]] == ["channel:openai:default"]
    assert changed["cursor"] != snapshot["cursor"] and changed["all_breakers_count"] == 2
    ledger.save_breaker(CircuitBreakerRecord(key="account:omp:default", state=BreakerState.OPEN))
    updated = json.loads(mcp_server.oh_bros_status(RUN, view="focus", cursor=changed["cursor"]))
    assert updated.get("changed") is not False and updated["all_breakers_count"] == 3
    assert updated["cursor"] != changed["cursor"]
    assert [entry["key"] for entry in updated["active_breakers"]] == ["channel:openai:default"]
    unchanged = json.loads(mcp_server.oh_bros_status(RUN, view="focus", cursor=updated["cursor"]))
    assert unchanged["changed"] is False


def test_focus_priority_and_validation() -> None:
    task_ids = _seed_tasks(["queued", "succeeded", "running", "failed", "prepared", "cancelled"])
    snapshot = json.loads(mcp_server.oh_bros_status(RUN, view="focus"))
    assert [task["id"] for task in snapshot["tasks"]] == [task_ids[number] for number in (3, 2, 4, 0, 1, 5)]
    assert not json.loads(mcp_server.oh_bros_status(RUN, view="invalid"))["ok"]
    assert not json.loads(mcp_server.oh_bros_status(RUN, limit=0))["ok"]


def test_focus_preserves_first_task_and_decision_under_pressure() -> None:
    task_ids = _seed_tasks(["needs_decision"] * 15)
    snapshot = json.loads(mcp_server.oh_bros_status(RUN, view="focus"))
    assert snapshot["tasks"][0]["id"] == task_ids[-1]
    assert snapshot["pending_human_decisions"]


@pytest.mark.parametrize(("task_count", "truncated"), [(2, False), (80, True)])
def test_recovery_is_a_bounded_utf8_index(task_count: int, truncated: bool) -> None:
    _seed_tasks(["running"] * task_count)
    paths = resolve_paths()
    objective = '目标"\\' * 1300
    Ledger(paths.db_path).set_run_objective(RUN, objective, overwrite=True)
    with sqlite3.connect(paths.db_path) as connection:
        connection.execute("UPDATE tasks SET result_json=?", (json.dumps({"lease_token": "private-value"}),))
    raw = mcp_server.oh_bros_status(RUN, view="recovery")
    assert len(raw.encode()) <= 4096 and "lease_token" not in raw and "private-value" not in raw
    markdown = json.loads(raw)["recovery_markdown"]
    assert RUN in markdown and objective[:600] in markdown and "MISSION.md" in markdown
    assert f"goal_sha256={hashlib.sha256(objective.encode()).hexdigest()[:16]}" in markdown
    assert markdown.endswith("\n...[truncated]") is truncated
    short = render_recovery_view({"run_id": RUN, "lease_token": "private"}, [], max_chars=60)
    assert len(short) <= 60 and short.endswith("\n...[truncated]") and "private" not in short


def test_recovery_redacts_secrets_and_sanitizes_decision_fields() -> None:
    markdown = render_recovery_view(
        {"run_id": "r", "objective": "api_key=sk-live-SECRET keep"}, [],
        decisions={"pending_human_decisions": [
            {"reason": "check", "task_id": "Bearer tok1", "revision": "Bearer tok2", "detail": "Bearer abc123"},
        ]},
    )
    assert all(secret not in markdown for secret in ("sk-live-SECRET", "SECRET", "tok1", "tok2", "abc123"))
    assert "revision=0" in markdown and "keep" in markdown
