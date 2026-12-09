"""Spec tests for the deterministic, read-only One-Way-Door human decision projection."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from oh_bros.contracts import AccessMode, RiskLevel, TaskBrief, TaskRole
from oh_bros.mcp_server import _fit_first_pending_decision, oh_bros_status
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.runtime import load_runtime_checkpoint_readonly
from oh_bros.storage.artifacts import MCP_MAX_BYTES, cap_mcp_json
from oh_bros.storage.mission_view import (
    build_human_decisions_projection,
    render_mission_markdown,
    split_open_questions,
    update_mission_file,
)
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture()
def oh_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    monkeypatch.delenv("OH_BROS_ALLOW_WORKTREE_HOST", raising=False)
    monkeypatch.chdir(tmp_path)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _brief(*, write_scope: list[str] | None = None) -> TaskBrief:
    return TaskBrief(
        role=TaskRole.IMPLEMENT,
        risk=RiskLevel.LOW,
        goal="Exercise the one-way-door projection",
        access=AccessMode.WRITE if write_scope else AccessMode.READ_ONLY,
        write_scope=list(write_scope or []),
    )


def _task_row(
    task_id: str = "t1",
    *,
    state: str = "running",
    revision: int = 1,
    questions: list[str] | None = None,
    claimed_status: str = "done",
    write_scope: list[str] | None = None,
) -> dict[str, Any]:
    result = {
        "claimed": {"status": claimed_status, "open_questions": list(questions or [])},
        "observed": {},
    }
    return {
        "task_id": task_id,
        "run_id": "r-test",
        "request_id": f"req-{task_id}",
        "role": TaskRole.IMPLEMENT.value,
        "agent_id": "mock-agent",
        "family": "mock",
        "model": None,
        "effort": None,
        "state": state,
        "revision": revision,
        "attempt": 1,
        "brief_json": _brief(write_scope=write_scope).model_dump_json(),
        "result_json": json.dumps(result),
        "digest": "digest",
        "created_at": "2026-01-01T00:00:00+00:00",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }


def _runtime_interrupt(
    *,
    reason: str = "needs_decision",
    task_id: str = "t1",
    detail: str = "Explicit operator input is required.",
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "run_id": "r-test",
        "state": {
            "status": "interrupted_one_way_door",
            "interrupt": {
                "reason": reason,
                "task_id": task_id,
                "detail": detail,
                "escalation_payload": dict(payload or {}),
            },
        },
    }


def _seed_run(
    oh_env: OhBrosPaths,
    tmp_path: Path,
    *,
    run_id: str = "r-test",
    state: str = "running",
    revision: int = 1,
    questions: list[str] | None = None,
    claimed_status: str = "done",
    write_scope: list[str] | None = None,
) -> str:
    project = tmp_path / "project"
    project.mkdir(exist_ok=True)
    ledger = Ledger(oh_env.db_path)
    ledger.ensure_run(run_id, str(project), objective="Projection test run")
    task_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="req-projection",
        project_root=str(project),
        brief=_brief(write_scope=write_scope),
        agent_id="mock-agent",
        family="mock",
        model=None,
        effort=None,
        objective="Projection test run",
    )
    task_id = str(task_row["task_id"])
    result = {
        "claimed": {"status": claimed_status, "open_questions": list(questions or [])},
        "observed": {},
    }
    with sqlite3.connect(str(oh_env.db_path)) as conn:
        conn.execute(
            "UPDATE tasks SET state = ?, revision = ?, result_json = ? WHERE task_id = ?",
            (state, revision, json.dumps(result), task_id),
        )
    return task_id


def test_split_open_questions_separates_assumptions() -> None:
    questions, assumptions = split_open_questions(
        ["real question", "  assumption: cache stays local  ", "Assumption: no migration", "", None]
    )
    assert questions == ["real question"]
    assert assumptions == ["assumption: cache stays local", "Assumption: no migration"]
    assert split_open_questions(None) == ([], [])


def test_assumption_entries_never_trigger_pending_decisions() -> None:
    tasks = [
        _task_row("t1", state="running", questions=["assumption: use sqlite"]),
        _task_row("t2", state="accepted", questions=["Assumption: keep the public API"]),
    ]
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=tasks)
    assert projection["pending_human_decisions"] == []
    assert projection["non_blocking_questions"] == []
    assert [a["text"] for a in projection["assumptions"]] == [
        "assumption: use sqlite",
        "Assumption: keep the public API",
    ]


def test_runtime_interrupt_dedupes_same_task_revision() -> None:
    tasks = [
        _task_row("t1", state="needs_decision", revision=3, questions=["q1", "q2"]),
        _task_row("t2", state="needs_decision", revision=5, questions=["q3"]),
    ]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(payload={"affected_files": ["src/a.py", "src/b.py"]}),
    )
    pending = projection["pending_human_decisions"]
    assert len(pending) == 2
    assert [item["source"] for item in pending] == ["runtime_interrupt", "task_needs_decision"]
    assert pending[0]["task_id"] == "t1" and pending[0]["revision"] == 3
    assert pending[0]["scope"] == ["src/a.py", "src/b.py"]
    assert [option["action"] for option in pending[0]["options"]] == ["continue", "reroute", "cancel"]
    assert pending[1]["task_id"] == "t2" and pending[1]["revision"] == 5
    assert pending[1]["questions"] == ["q3"]


def test_status_surfaces_runtime_interrupt_in_mission_without_mutation(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    task_id = _seed_run(oh_env, tmp_path, state="needs_decision", revision=4, write_scope=["src/a.py"])
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = run_dir / "runtime_state.json"
    checkpoint.write_text(
        json.dumps(
            _runtime_interrupt(
                task_id=task_id,
                detail="A human must choose the contract boundary.",
                payload={"affected_files": ["src/a.py"], "scope_violations": ["legacy/b.py"]},
            )
        ),
        encoding="utf-8",
    )
    before = checkpoint.read_bytes()

    status = json.loads(oh_bros_status("r-test"))
    assert status["ok"] is True
    pending = status["pending_human_decisions"]
    assert len(pending) == 1
    decision = pending[0]
    assert decision["source"] == "runtime_interrupt"
    assert decision["reason"] == "needs_decision"
    assert decision["task_id"] == task_id
    assert decision["revision"] == 4
    assert decision["scope"] == ["src/a.py", "legacy/b.py"]
    assert [option["action"] for option in decision["options"]] == ["continue", "reroute", "cancel"]

    mission = (run_dir / "MISSION.md").read_text(encoding="utf-8")
    assert "### Pending Human Decisions (One-Way Doors)" in mission
    assert f"task `{task_id}` (revision 4)" in mission
    assert "A human must choose the contract boundary." in mission
    assert "`src/a.py`" in mission
    assert checkpoint.read_bytes() == before
    assert not list(run_dir.glob("runtime_state.json.*.tmp"))


def test_status_preserves_all_questions_and_segregates_assumptions(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    questions = [f"question {index}" for index in range(5)] + [
        "assumption: cache stays local",
        "Assumption: no dependency changes",
    ]
    _seed_run(
        oh_env,
        tmp_path,
        state="succeeded",
        questions=questions,
        claimed_status="done",
        write_scope=["src/one.py"],
    )
    status = json.loads(oh_bros_status("r-test"))
    assert status["pending_human_decisions"] == []
    assert [item["text"] for item in status["assumptions"]] == [
        "assumption: cache stays local",
        "Assumption: no dependency changes",
    ]
    assert status["tasks"][0]["open_questions"] == [f"question {index}" for index in range(4)]
    assert status["tasks"][0]["open_questions_truncated"] is True

    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    assert "### Worker Assumptions (Reversible / Non-Blocking)" in mission
    assert "### Other Open Questions" in mission
    assert "assumption: cache stays local" in mission
    for index in range(5):
        assert f"question {index}" in mission


def test_blocking_task_keeps_all_non_assumption_questions(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    questions = [f"blocking q{index}" for index in range(6)] + ["assumption: reversible"]
    _seed_run(
        oh_env,
        tmp_path,
        state="needs_decision",
        questions=questions,
        claimed_status="needs_decision",
    )
    status = json.loads(oh_bros_status("r-test"))
    pending = status["pending_human_decisions"]
    assert len(pending) == 1
    assert pending[0]["source"] == "task_needs_decision"
    assert pending[0]["questions"] == [f"blocking q{index}" for index in range(6)]
    assert pending[0].get("questions_truncated") is None
    assert [item["text"] for item in status["assumptions"]] == ["assumption: reversible"]


def test_cap_trims_tasks_before_pending_human_decisions() -> None:
    pending = [
        {
            "source": "runtime_interrupt",
            "reason": "needs_decision",
            "task_id": "t-critical",
            "detail": "keep this complete",
            "scope": ["src/a.py"],
            "options": [{"action": "continue", "effect": "send guidance"}],
            "revision": 7,
        }
    ]
    mission_ref = "C:/data/runs/r-cap/MISSION.md"
    payload = {
        "ok": True,
        "run_id": "r-cap",
        "mission_ref": mission_ref,
        "tasks": [{"id": f"t-{index}", "text": "中" * 200} for index in range(40)],
        "pending_human_decisions": pending,
    }
    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert parsed.get("_truncated") is True
    assert parsed["mission_ref"] == mission_ref
    assert parsed["pending_human_decisions"] == pending
    assert len(parsed["tasks"]) < 40


def test_load_runtime_checkpoint_readonly_is_safe_and_inert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "r1"
    assert load_runtime_checkpoint_readonly(run_dir) is None
    assert not run_dir.exists()

    run_dir.mkdir(parents=True)
    checkpoint = run_dir / "runtime_state.json"
    assert load_runtime_checkpoint_readonly(run_dir) is None
    checkpoint.write_bytes(b"\xff\xfe\x00")
    assert load_runtime_checkpoint_readonly(run_dir) is None
    checkpoint.write_text("not json", encoding="utf-8")
    assert load_runtime_checkpoint_readonly(run_dir) is None
    checkpoint.write_text("[1, 2]", encoding="utf-8")
    assert load_runtime_checkpoint_readonly(run_dir) is None

    expected = _runtime_interrupt()
    checkpoint.write_text(json.dumps(expected), encoding="utf-8")
    before = checkpoint.read_bytes()
    assert load_runtime_checkpoint_readonly(run_dir) == expected
    assert checkpoint.read_bytes() == before

    target = tmp_path / "outside.json"
    target.write_text(json.dumps({"run_id": "outside"}), encoding="utf-8")
    checkpoint.unlink()
    try:
        os.symlink(target, checkpoint)
    except (OSError, NotImplementedError):
        monkeypatch.setattr("oh_bros.runtime._is_symlink_or_reparse", lambda path: Path(path) == checkpoint)
        assert load_runtime_checkpoint_readonly(run_dir) is None
    else:
        assert load_runtime_checkpoint_readonly(run_dir) is None


def test_status_tolerates_corrupt_checkpoint_without_mutation(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    _seed_run(oh_env, tmp_path, state="running")
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = run_dir / "runtime_state.json"
    checkpoint.write_bytes(b"{corrupt")
    status = json.loads(oh_bros_status("r-test"))
    assert status["ok"] is True
    assert status["pending_human_decisions"] == []
    assert checkpoint.read_bytes() == b"{corrupt"


# ── Blind-review regressions: cap ordering / assumption bound ─────────────────


def test_cap_sheds_assumptions_before_tasks_and_pending_decisions() -> None:
    pending = [
        {
            "source": "runtime_interrupt",
            "reason": "needs_decision",
            "task_id": "t-critical",
            "detail": "keep this complete",
            "scope": ["src/a.py"],
            "options": [{"action": "continue", "effect": "send guidance"}],
            "revision": 7,
        }
    ]
    tasks = [{"id": f"t-{index}", "text": "x"} for index in range(20)]
    payload = {
        "ok": True,
        "run_id": "r-cap",
        "mission_ref": "C:/data/runs/r-cap/MISSION.md",
        "assumptions": [{"task_id": f"a-{index}", "text": "中" * 300} for index in range(4)],
        "tasks": tasks,
        "pending_human_decisions": pending,
    }
    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert parsed.get("_truncated") is True
    # Assumptions are non-blocking and are shed first; blocking data survives untouched.
    assert len(parsed.get("assumptions", [])) < 4
    assert parsed["tasks"] == tasks
    assert parsed["pending_human_decisions"] == pending


def test_status_bounds_huge_assumption_text(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    huge = "assumption: " + "x" * 4100
    _seed_run(oh_env, tmp_path, state="succeeded", questions=[huge], claimed_status="done")
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    assert status["pending_human_decisions"] == []
    assert len(status["assumptions"]) == 1
    text = status["assumptions"][0]["text"]
    assert text.startswith("assumption: ")
    assert len(text) <= 240


# ── Blind-review regressions: runtime-interrupt dedup must keep questions ────


def test_runtime_interrupt_dedup_merges_questions_and_scope_fallback() -> None:
    tasks = [
        _task_row(
            "t1",
            state="needs_decision",
            revision=3,
            questions=["q1", "assumption: cache stays local", "q2"],
            write_scope=["src/fallback.py"],
        )
    ]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(payload={}),
    )
    pending = projection["pending_human_decisions"]
    assert len(pending) == 1
    assert pending[0]["source"] == "runtime_interrupt"
    assert pending[0]["questions"] == ["q1", "q2"]
    assert pending[0]["scope"] == ["src/fallback.py"]
    assert [item["text"] for item in projection["assumptions"]] == ["assumption: cache stays local"]


def test_runtime_interrupt_scope_unions_payload_and_task_scope() -> None:
    tasks = [_task_row("t1", state="needs_decision", revision=3, write_scope=["src/b.py"])]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(payload={"affected_files": ["src/a.py"]}),
    )
    assert projection["pending_human_decisions"][0]["scope"] == ["src/a.py", "src/b.py"]


# ── Blind-review regressions: resolved decisions must not resurrect ──────────


@pytest.mark.parametrize("state", ["prepared", "queued", "running", "accepted", "cancelled"])
def test_claimed_needs_decision_is_not_blocking_for_active_or_resolved_states(state: str) -> None:
    tasks = [_task_row("t1", state=state, questions=["stale question"], claimed_status="needs_decision")]
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=tasks)
    assert projection["pending_human_decisions"] == []
    assert [item["text"] for item in projection["non_blocking_questions"]] == ["stale question"]


@pytest.mark.parametrize("state", ["succeeded", "failed", "interrupted"])
def test_claimed_needs_decision_still_blocks_for_terminal_states(state: str) -> None:
    tasks = [_task_row("t1", state=state, questions=["q"], claimed_status="needs_decision")]
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=tasks)
    pending = projection["pending_human_decisions"]
    assert len(pending) == 1
    assert pending[0]["source"] == "task_needs_decision"
    assert pending[0]["questions"] == ["q"]


@pytest.mark.parametrize("state", ["accepted", "cancelled", "prepared", "queued", "running"])
def test_resolved_runtime_interrupt_is_not_projected(state: str) -> None:
    tasks = [_task_row("t1", state=state, revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(),
    )
    assert projection["pending_human_decisions"] == []


@pytest.mark.parametrize("state", ["needs_decision", "failed", "interrupted"])
def test_unresolved_runtime_interrupt_still_projects(state: str) -> None:
    tasks = [_task_row("t1", state=state, revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(),
    )
    assert [item["source"] for item in projection["pending_human_decisions"]] == ["runtime_interrupt"]


def test_needs_decision_interrupt_is_resolved_by_successful_finish() -> None:
    tasks = [_task_row("t1", state="succeeded", revision=2, claimed_status="done")]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(),
    )
    assert projection["pending_human_decisions"] == []


def test_needs_decision_interrupt_stays_visible_when_success_claims_needs_decision() -> None:
    tasks = [
        _task_row(
            "t1",
            state="succeeded",
            revision=2,
            questions=["pick a boundary"],
            claimed_status="needs_decision",
        )
    ]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(),
    )
    pending = projection["pending_human_decisions"]
    assert [item["source"] for item in pending] == ["runtime_interrupt"]
    assert pending[0]["questions"] == ["pick a boundary"]


def test_non_needs_decision_interrupt_stays_visible_on_succeeded() -> None:
    tasks = [_task_row("t1", state="succeeded", revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(reason="uncontracted_api_or_security"),
    )
    pending = projection["pending_human_decisions"]
    assert [item["source"] for item in pending] == ["runtime_interrupt"]
    assert pending[0]["reason"] == "uncontracted_api_or_security"
    assert [option["action"] for option in pending[0]["options"]] == ["accept", "reroute", "cancel"]


# ── Blind-review regressions: checkpoint run identity ───────────────────────


def test_checkpoint_with_other_top_level_run_id_is_ignored() -> None:
    checkpoint = _runtime_interrupt()
    checkpoint["run_id"] = "other-run"
    tasks = [_task_row("t1", state="needs_decision", revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"}, tasks=tasks, runtime_checkpoint=checkpoint
    )
    assert [item["source"] for item in projection["pending_human_decisions"]] == ["task_needs_decision"]


def test_checkpoint_with_other_state_run_id_is_ignored() -> None:
    checkpoint = _runtime_interrupt()
    checkpoint.pop("run_id")
    checkpoint["state"]["run_id"] = "other-run"
    tasks = [_task_row("t1", state="needs_decision", revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"}, tasks=tasks, runtime_checkpoint=checkpoint
    )
    assert [item["source"] for item in projection["pending_human_decisions"]] == ["task_needs_decision"]


def test_checkpoint_with_conflicting_top_level_and_nested_run_ids_is_ignored() -> None:
    checkpoint = _runtime_interrupt()
    assert checkpoint["run_id"] == "r-test"
    # Top-level matches the run but the nested state disagrees -> the whole checkpoint is untrusted.
    checkpoint["state"]["run_id"] = "other-run"
    tasks = [_task_row("t1", state="needs_decision", revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"}, tasks=tasks, runtime_checkpoint=checkpoint
    )
    assert [item["source"] for item in projection["pending_human_decisions"]] == ["task_needs_decision"]


def test_checkpoint_with_matching_top_level_and_nested_run_ids_is_trusted() -> None:
    checkpoint = _runtime_interrupt()
    checkpoint["state"]["run_id"] = "r-test"
    tasks = [_task_row("t1", state="needs_decision", revision=2)]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"}, tasks=tasks, runtime_checkpoint=checkpoint
    )
    assert [item["source"] for item in projection["pending_human_decisions"]] == ["runtime_interrupt"]


def test_update_mission_file_none_checkpoint_does_not_reread_disk(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "r-test"
    run_dir.mkdir(parents=True)
    calls: list[Path] = []

    def _forbidden(path: Path) -> dict[str, Any] | None:
        calls.append(path)
        raise AssertionError("update_mission_file must not re-read runtime_state.json")

    monkeypatch.setattr("oh_bros.storage.mission_view.load_runtime_checkpoint_readonly", _forbidden)
    mission = update_mission_file(
        run_dir,
        run={"run_id": "r-test", "status": "running", "updated_at": "now"},
        tasks=[],
        runtime_checkpoint=None,
    )
    assert mission.is_file()
    assert calls == []


def test_update_mission_file_default_still_reads_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "r-test"
    run_dir.mkdir(parents=True)
    calls: list[Path] = []

    def _read(path: Path) -> dict[str, Any] | None:
        calls.append(path)
        return None

    monkeypatch.setattr("oh_bros.storage.mission_view.load_runtime_checkpoint_readonly", _read)
    update_mission_file(
        run_dir,
        run={"run_id": "r-test", "status": "running", "updated_at": "now"},
        tasks=[],
    )
    assert calls == [run_dir]


# ── Blind-review regressions: Markdown assumptions & scope leakage ──────────


def test_split_open_questions_strips_markdown_wrapped_assumptions() -> None:
    raw = [
        "`assumption: cache stays local`",
        "**Assumption**: no migration",
        "**assumption:** keep the public API",
        "*_assumption_*: reversible",
        "** real question **",
    ]
    questions, assumptions = split_open_questions(raw)
    assert questions == ["** real question **"]
    assert assumptions == raw[:4]


def test_markdown_wrapped_assumptions_never_create_pending_decisions() -> None:
    tasks = [
        _task_row(
            "t1",
            state="needs_decision",
            questions=["`assumption: cache`", "**Assumption**: no migration", "real q"],
        )
    ]
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=tasks)
    assert projection["pending_human_decisions"][0]["questions"] == ["real q"]
    assert [item["text"] for item in projection["assumptions"]] == [
        "`assumption: cache`",
        "**Assumption**: no migration",
    ]


def test_interrupt_scope_ignores_unlisted_payload_lists() -> None:
    tasks = [_task_row("t1", state="needs_decision", write_scope=["src/fallback.py"])]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(
            payload={
                "violations": ["head_moved"],
                "trigger_ids": ["A1"],
                "contract_paths": ["src/contract.py"],
                "affected_files": ["src/a.py"],
            }
        ),
    )
    # Unlisted payload lists are diagnostics only; the payload path and task write scope union.
    assert projection["pending_human_decisions"][0]["scope"] == ["src/a.py", "src/fallback.py"]


def test_interrupt_scope_ignores_task_and_slice_id_payloads() -> None:
    tasks = [_task_row("t1", state="needs_decision", write_scope=["src/fallback.py"])]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(
            payload={
                "pending_deps_tasks": ["t-build"],
                "missing_slices": ["api-slice"],
                "blocked_slices": ["worker-slice"],
                "unfinished_slices": ["ui-slice"],
                "slices": [{"id": "slice-1"}],
            }
        ),
    )
    # Task/slice IDs are diagnostics, never file scope; the task's own write scope still wins.
    assert projection["pending_human_decisions"][0]["scope"] == ["src/fallback.py"]


def test_interrupt_scope_falls_back_to_task_scope_without_path_payload() -> None:
    tasks = [_task_row("t1", state="needs_decision", write_scope=["src/fallback.py"])]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=tasks,
        runtime_checkpoint=_runtime_interrupt(payload={"violations": ["head_moved"]}),
    )
    assert projection["pending_human_decisions"][0]["scope"] == ["src/fallback.py"]


# ── Blind-review regression: checkpoint symlink swap after lexical check ─────


def test_checkpoint_read_rejects_symlink_swap_after_lexical_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "r1"
    run_dir.mkdir(parents=True)
    outside = tmp_path / "outside.json"
    outside.write_text(json.dumps({"run_id": "outside"}), encoding="utf-8")
    checkpoint = run_dir / "runtime_state.json"
    try:
        os.symlink(outside, checkpoint)
    except (OSError, NotImplementedError):
        if os.name != "nt":
            pytest.skip("symlink creation unavailable on this platform")
        # Cannot create a real link here: write a readable checkpoint and make the
        # descriptor-bound open observe a reparse point while the lexical pre-check
        # (patched below) is blind to it.
        checkpoint.write_text(json.dumps({"run_id": "outside"}), encoding="utf-8")
        monkeypatch.setattr(
            "oh_bros.workspace.context_pack.is_reparse_or_symlink",
            lambda path: Path(path) == checkpoint,
        )
    # Simulate the TOCTOU race: the lexical pre-check now sees a harmless path.
    monkeypatch.setattr("oh_bros.runtime._is_symlink_or_reparse", lambda path: False)
    assert load_runtime_checkpoint_readonly(run_dir) is None


# ── Blind-review regressions: 4 KiB envelope vs. verbose questions ───────────


def test_status_bounds_task_question_previews_but_keeps_all_questions(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    questions = ["q0", "q1", "q2", "q" * 4100, "q4"]
    _seed_run(oh_env, tmp_path, state="succeeded", questions=questions, claimed_status="done")
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    entry = status["tasks"][0]
    preview = entry["open_questions"]
    # Count and UTF-8 bytes are both bounded (the full text remains in MISSION.md).
    assert len(preview) == 4
    assert preview[:3] == ["q0", "q1", "q2"]
    assert len(preview[3].encode("utf-8")) <= 240
    assert entry["open_questions_truncated"] is True
    # MISSION.md still carries every question, including the oversized one.
    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    for question in questions:
        assert question in mission


def test_status_keeps_verbose_blocking_decision_inline_at_4k(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    questions = [f"question {index}: " + "x" * 4100 for index in range(8)]
    task_id = _seed_run(
        oh_env,
        tmp_path,
        state="needs_decision",
        revision=9,
        questions=questions,
        claimed_status="needs_decision",
        write_scope=["src/a.py"],
    )
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    assert status["mission_ref"]
    pending = status["pending_human_decisions"]
    assert len(pending) == 1
    decision = pending[0]
    # Blocking metadata must survive inline; only the verbose questions are bounded.
    assert decision["reason"] == "needs_decision"
    assert decision["source"] == "task_needs_decision"
    assert decision["task_id"] == task_id
    assert decision["revision"] == 9
    assert decision["scope"] == ["src/a.py"]
    assert [option["action"] for option in decision["options"]] == ["continue", "reroute", "cancel"]
    assert decision.get("questions_truncated") is True
    # 2 x 240 UTF-8 bytes fit the 700-byte total; a 3rd (720 bytes) would not.
    assert len(decision["questions"]) == 2
    assert sum(len(text.encode("utf-8")) for text in decision["questions"]) <= 700
    assert all(len(text.encode("utf-8")) <= 240 for text in decision["questions"])


# ── Blind-review regressions: UTF-8 byte budgets / full MISSION text / scope ──


def test_status_keeps_cjk_blocking_decision_inline_at_4k(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    questions = ["问" * 150 for _ in range(6)]
    detail = "界" * 500
    task_id = _seed_run(
        oh_env, tmp_path, state="needs_decision", revision=11, questions=questions,
        claimed_status="needs_decision", write_scope=["src/a.py"],
    )
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "runtime_state.json").write_text(
        json.dumps(_runtime_interrupt(task_id=task_id, detail=detail)), encoding="utf-8"
    )
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    assert len(status["pending_human_decisions"]) == 1
    decision = status["pending_human_decisions"][0]
    # The door and its blocking metadata survive inline; only free text is byte-bounded.
    assert decision["source"] == "runtime_interrupt" and decision["task_id"] == task_id
    assert decision["scope"] == ["src/a.py"]
    assert [option["action"] for option in decision["options"]] == ["continue", "reroute", "cancel"]
    assert decision["detail_truncated"] is True
    assert len(decision["detail"].encode("utf-8")) <= 300
    assert decision["questions_truncated"] is True
    assert sum(len(text.encode("utf-8")) for text in decision["questions"]) <= 700
    assert all(len(text.encode("utf-8")) <= 240 for text in decision["questions"])
    # MISSION.md (via `mission_ref`) carries the full unclipped CJK text.
    mission = (run_dir / "MISSION.md").read_text(encoding="utf-8")
    assert detail in mission and questions[0] in mission


def test_status_bounds_many_task_questions_by_count_and_utf8_bytes(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    questions = [f"q{index}-" + "x" * 240 for index in range(18)]
    _seed_run(oh_env, tmp_path, state="succeeded", questions=questions, claimed_status="done")
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    entry = json.loads(raw)["tasks"][0]
    assert entry["open_questions_truncated"] is True
    assert 1 <= len(entry["open_questions"]) <= 4
    assert all(len(text.encode("utf-8")) <= 240 for text in entry["open_questions"])
    assert sum(len(text.encode("utf-8")) for text in entry["open_questions"]) <= 600


def test_mission_carries_full_question_when_status_preview_is_truncated(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    question = "how " + "q" * 446  # 450 chars
    _seed_run(
        oh_env, tmp_path, state="needs_decision", revision=3, questions=[question],
        claimed_status="needs_decision",
    )
    decision = json.loads(oh_bros_status("r-test"))["pending_human_decisions"][0]
    assert len(decision["questions"][0].encode("utf-8")) == 240
    assert decision.get("questions_truncated") is True
    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    assert question in mission


def test_task_scope_prefers_concrete_paths_and_never_leaks_task_ids() -> None:
    task = _task_row("t1", state="needs_decision")
    task["brief_json"] = TaskBrief(
        role=TaskRole.VERIFY_REVIEW, risk=RiskLevel.LOW, goal="Review the integration diff",
        access=AccessMode.READ_ONLY, write_scope=[], review_target="integration",
    ).model_dump_json()
    task["result_json"] = json.dumps({
        "claimed": {"status": "done", "open_questions": []},
        "observed": {"diff_files": ["src/a.py"], "untracked_files": ["tests/test_a.py"]},
    })
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=[task])
    # Concrete observed paths outrank the coarse `review_target="integration"`.
    assert projection["pending_human_decisions"][0]["scope"] == ["src/a.py", "tests/test_a.py"]

    # A nested scope dict's `task_id` is a diagnostic, never file scope.
    scoped = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[_task_row("t2", state="needs_decision", write_scope=["src/fallback.py"])],
        runtime_checkpoint=_runtime_interrupt(
            task_id="t2", payload={"scope": [{"task_id": "t-other", "path": "src/a.py"}]}
        ),
    )
    assert scoped["pending_human_decisions"][0]["scope"] == ["src/a.py", "src/fallback.py"]


# ── Round 4 surgical regressions: scope bytes / full detail / pipe prose / review_paths ──


def test_status_bounds_cjk_decision_scope_by_utf8_bytes_and_mission_keeps_full_paths(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    task_id = _seed_run(oh_env, tmp_path, state="failed", revision=2)
    paths = [("目" * 60 + "/") * 3 + f"{index}.py" for index in range(8)]
    # 8 CJK paths are ~4.4 KiB raw: a char-based bound would let cap_mcp_json evict the door.
    assert sum(len(path.encode("utf-8")) for path in paths) > 4000
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "runtime_state.json").write_text(json.dumps(
        _runtime_interrupt(task_id=task_id, payload={"affected_files": paths})), encoding="utf-8")

    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    assert len(status["pending_human_decisions"]) == 1
    decision = status["pending_human_decisions"][0]
    assert decision["source"] == "runtime_interrupt"
    scope = decision["scope"]
    assert decision["scope_truncated"] is True
    assert 1 <= len(scope) <= 8
    assert sum(len(item.encode("utf-8")) for item in scope) <= 600
    assert all(len(item.encode("utf-8")) <= 160 for item in scope)

    # MISSION.md (via `mission_ref`) is the full-text source: every path survives unclipped.
    mission = (run_dir / "MISSION.md").read_text(encoding="utf-8")
    for path in paths:
        assert path in mission


def test_status_bounds_cjk_detail_while_mission_keeps_full_tail(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    detail = "甲" * 600 + "请保留旧接口"
    task_id = _seed_run(oh_env, tmp_path, state="failed", revision=3)
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "runtime_state.json").write_text(
        json.dumps(_runtime_interrupt(task_id=task_id, detail=detail)), encoding="utf-8")

    decision = json.loads(oh_bros_status("r-test"))["pending_human_decisions"][0]
    assert decision["detail_truncated"] is True
    assert len(decision["detail"].encode("utf-8")) <= 300
    assert "请保留旧接口" not in decision["detail"]

    # The MISSION.md detail is no longer clipped at 600 chars, so the tail survives.
    mission = (run_dir / "MISSION.md").read_text(encoding="utf-8")
    assert detail in mission
    assert "请保留旧接口" in mission


def test_mission_prose_preserves_pipes_across_decisions_and_questions() -> None:
    pipe_text = "是否保留 `build | tee log`？"
    blocking = _task_row(
        "t-block", state="needs_decision", questions=[pipe_text, f"assumption: {pipe_text}"],
        claimed_status="needs_decision",
    )
    other = _task_row("t-other", state="succeeded", questions=[pipe_text], claimed_status="done")
    mission = render_mission_markdown(
        run={"run_id": "r-test", "objective": "Pipe prose", "project_root": "/project",
             "base_commit": None, "status": "running", "updated_at": "2026-01-01T00:00:00+00:00"},
        tasks=[blocking, other],
        runtime_checkpoint=_runtime_interrupt(task_id="t-block", detail=pipe_text),
    )
    # Detail, blocking questions, assumptions, and non-blocking questions all keep the shell pipe.
    assert mission.count("`build | tee log`") >= 4
    assert "build / tee log" not in mission


def test_task_scope_prefers_review_paths_over_coarse_review_target() -> None:
    task = _task_row("t1", state="needs_decision")
    task["brief_json"] = TaskBrief(
        role=TaskRole.VERIFY_REVIEW, risk=RiskLevel.LOW, goal="Review the implementation diff",
        access=AccessMode.READ_ONLY, write_scope=[], review_target="t-impl-1", review_paths=["src/a.py"],
    ).model_dump_json()
    task["result_json"] = json.dumps({"claimed": {"status": "done", "open_questions": []}})
    projection = build_human_decisions_projection(run={"run_id": "r-test"}, tasks=[task])
    scope = projection["pending_human_decisions"][0]["scope"]
    assert scope == ["src/a.py"]
    assert "t-impl-1" not in scope


def test_load_runtime_checkpoint_readonly_rejects_nonstandard_json_constants(tmp_path: Path) -> None:
    run_dir = tmp_path / "runs" / "r-constants"
    run_dir.mkdir(parents=True)
    checkpoint = run_dir / "runtime_state.json"
    for payload in ('{"progress": NaN}', '{"progress": Infinity}', '{"progress": -Infinity}'):
        checkpoint.write_text(payload, encoding="utf-8")
        assert load_runtime_checkpoint_readonly(run_dir) is None
    # A strict-JSON object still parses.
    checkpoint.write_text('{"progress": 1.5}', encoding="utf-8")
    assert load_runtime_checkpoint_readonly(run_dir) == {"progress": 1.5}


# ── Round 5 surgical regressions: JSON-escape bytes / unclipped scope / prose ──


def test_status_survives_json_escaped_door_bomb(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    detail = "D" + "\x1fX" * 149
    questions = ["A/B/C" + "\x1fX" * 116 for _ in range(3)]
    paths = [f"src/{'界' * 20}{index}.py" for index in range(8)]
    # Raw UTF-8 lengths sit far below the budgets; only JSON-escaped sizes exceed them.
    assert len(detail) == 299 and len(questions[0]) == 237
    task_id = _seed_run(
        oh_env, tmp_path, state="needs_decision", revision=5, questions=questions,
        claimed_status="needs_decision",
    )
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "runtime_state.json").write_text(
        json.dumps(_runtime_interrupt(task_id=task_id, detail=detail, payload={"affected_files": paths})),
        encoding="utf-8",
    )
    raw = oh_bros_status("r-test")
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(raw)
    pending = status["pending_human_decisions"]
    assert status["mission_ref"] and len(pending) == 1
    decision = pending[0]
    assert (decision["source"], decision["reason"]) == ("runtime_interrupt", "needs_decision")
    assert (decision["task_id"], decision["revision"]) == (task_id, 5)
    assert [option["action"] for option in decision["options"]] == ["continue", "reroute", "cancel"]
    assert decision["detail_truncated"] is True
    assert decision["questions_truncated"] is True
    mission = (run_dir / "MISSION.md").read_text(encoding="utf-8")
    assert detail in mission and questions[0] in mission


def test_mission_keeps_all_nine_paths_while_status_bounds_scope(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    paths = [f"src/f{index}.py" for index in range(9)]
    _seed_run(
        oh_env, tmp_path, state="needs_decision", revision=2, questions=["which files?"],
        claimed_status="needs_decision", write_scope=paths,
    )
    decision = json.loads(oh_bros_status("r-test"))["pending_human_decisions"][0]
    assert decision["scope"] == paths[:8] and decision["scope_truncated"] is True
    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    for path in paths:
        assert path in mission


def test_interrupt_scope_never_mixes_coarse_review_target_with_payload_paths() -> None:
    task = _task_row("t1", state="needs_decision", revision=2)
    task["brief_json"] = TaskBrief(
        role=TaskRole.VERIFY_REVIEW, risk=RiskLevel.LOW, goal="Review the integration diff",
        access=AccessMode.READ_ONLY, write_scope=[], review_target="integration",
    ).model_dump_json()
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"}, tasks=[task],
        runtime_checkpoint=_runtime_interrupt(payload={"affected_files": ["src/a.py"]}),
    )
    pending = projection["pending_human_decisions"]
    assert len(pending) == 1 and pending[0]["source"] == "runtime_interrupt"
    assert pending[0]["scope"] == ["src/a.py"]


def test_mission_prose_preserves_double_spaces_and_pipes_everywhere() -> None:
    pipe_text = "git diff -- 'src/a  b.py' | cat"
    blocking = _task_row(
        "t-block", state="needs_decision", questions=[pipe_text, f"assumption: {pipe_text}"],
        claimed_status="needs_decision",
    )
    other = _task_row("t-other", state="succeeded", questions=[pipe_text], claimed_status="done")
    run = {"run_id": "r-test", "objective": "Prose", "project_root": "/project",
           "base_commit": None, "status": "running", "updated_at": "2026-01-01T00:00:00+00:00"}
    mission = render_mission_markdown(
        run=run, tasks=[blocking, other],
        runtime_checkpoint=_runtime_interrupt(task_id="t-block", detail=pipe_text),
    )
    # Detail, blocking question, assumption, and non-blocking question all keep exact prose.
    assert mission.count(pipe_text) >= 4
    assert mission.count("src/a  b.py") >= 4


# ── Round 6 surgical regressions: ready queue / exact cap / conflict IDs / spaces ──


def test_status_sheds_ready_tasks_before_pending_human_decisions(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ready = [f"t-{index:010x}" for index in range(300)]
    assert len(json.dumps(ready).encode("utf-8")) > 4500
    pending = [
        {
            "source": "runtime_interrupt",
            "reason": "needs_decision",
            "task_id": "t-critical",
            "detail": "keep this complete",
            "scope": ["src/a.py"],
            "options": [{"action": "continue", "effect": "send guidance"}],
            "revision": 7,
        }
    ]
    mission_ref = "C:/data/runs/r-cap/MISSION.md"
    raw = cap_mcp_json(
        {
            "ok": True,
            "run_id": "r-cap",
            "mission_ref": mission_ref,
            "ready_tasks": ready,
            "pending_human_decisions": pending,
        }
    )
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert parsed["mission_ref"] == mission_ref
    assert parsed["pending_human_decisions"] == pending
    assert len(parsed["ready_tasks"]) < len(ready)

    # End-to-end: a flood of ready task IDs must never evict the blocking door from status.
    _seed_run(
        oh_env, tmp_path, state="needs_decision", revision=2, questions=["which file?"],
        claimed_status="needs_decision", write_scope=["src/a.py"],
    )
    monkeypatch.setattr("oh_bros.mcp_server._compute_ready_tasks", lambda tasks: list(ready))
    status_raw = oh_bros_status("r-test")
    assert len(status_raw.encode("utf-8")) <= MCP_MAX_BYTES
    status = json.loads(status_raw)
    assert status["mission_ref"] and len(status["ready_tasks"]) < len(ready)
    assert len(status["pending_human_decisions"]) == 1
    assert status["pending_human_decisions"][0]["task_id"]
    assert status["pending_human_decisions"][0]["scope"] == ["src/a.py"]


def test_fit_first_pending_decision_binary_searches_detail_with_flag_pre_set() -> None:
    decision: dict[str, Any] = {
        "source": "runtime_interrupt",
        "reason": "needs_decision",
        "task_id": "t-critical",
        "revision": 7,
        "detail": "x" * 280,
        "options": [
            {"action": "continue", "effect": "send explicit guidance and re-run the same task"},
            {"action": "reroute", "effect": "start a fresh attempt with a revised brief or agent"},
            {"action": "cancel", "effect": "abandon the task without integrating its work"},
        ],
    }
    mission_ref = "C:/data/runs/r-cap/MISSION.md"

    def shell_size(detail: str) -> int:
        frame = {
            "ok": True,
            "run_id": "r-cap",
            "mission_ref": mission_ref,
            "assumptions": [],
            "tasks": [],
            "padding": "",
            "pending_human_decisions": [{**decision, "detail": detail, "detail_truncated": True}],
            "_truncated": True,
            "_trimmed_count": {"assumptions": 99, "tasks": 99, "pending_human_decisions": 99},
        }
        return len(json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    # Size the non-sheddable shell so detail=280 exceeds 4 KiB but detail=0 comfortably fits.
    padding = "p" * (4200 - shell_size("x" * 280))
    payload: dict[str, Any] = {
        "ok": True,
        "run_id": "r-cap",
        "mission_ref": mission_ref,
        "padding": padding,
        "assumptions": [{"task_id": "a-0", "text": "assumption: reversible"}],
        "tasks": [{"id": "t-0"}],
        "pending_human_decisions": [decision],
    }
    _fit_first_pending_decision(payload)
    fitted = payload["pending_human_decisions"][0]
    assert fitted["detail_truncated"] is True
    assert 0 < len(fitted["detail"]) < 280

    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    first = parsed["pending_human_decisions"][0]
    assert first["task_id"] == "t-critical"
    assert first["detail_truncated"] is True
    assert first["detail"] == fitted["detail"]


def test_merge_conflict_scope_resolves_task_ids_to_concrete_paths() -> None:
    conflict = _task_row("t-0123456789", state="succeeded", write_scope=["src/conflict.py"])
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[conflict],
        runtime_checkpoint=_runtime_interrupt(
            reason="merge_conflict", task_id="", payload={"conflicts": ["t-0123456789"]}
        ),
    )
    pending = projection["pending_human_decisions"]
    assert len(pending) == 1
    assert pending[0]["scope"] == ["src/conflict.py"]
    assert "t-0123456789" not in pending[0]["scope"]

    # Missing row: a conflicting task ID must still never masquerade as a file path.
    absent = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[],
        runtime_checkpoint=_runtime_interrupt(
            reason="merge_conflict", task_id="", payload={"conflicts": ["t-0123456789"]}
        ),
    )
    assert absent["pending_human_decisions"][0]["scope"] == []


def test_scope_paths_preserve_leading_spaces_in_projection_status_and_mission(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    scopes = ["  notes.md", "notes.md"]
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[_task_row("t1", state="needs_decision", write_scope=scopes)],
    )
    assert projection["pending_human_decisions"][0]["scope"] == scopes

    _seed_run(
        oh_env, tmp_path, state="needs_decision", questions=["which file?"],
        claimed_status="needs_decision", write_scope=scopes,
    )
    status = json.loads(oh_bros_status("r-test"))
    assert status["pending_human_decisions"][0]["scope"] == scopes
    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    assert "`  notes.md`" in mission
    assert "`notes.md`" in mission


# ── Round 7 surgical regressions: run-level doors / full assumptions / huge refs ──


def test_run_level_apply_and_merge_conflict_doors_resolve(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    task_id = _seed_run(oh_env, tmp_path, state="succeeded")
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = run_dir / "runtime_state.json"

    def write_door(reason: str, payload: dict[str, Any] | None = None) -> None:
        checkpoint.write_text(
            json.dumps(_runtime_interrupt(reason=reason, task_id="", payload=payload)), encoding="utf-8"
        )

    write_door("apply_confirmation_required")
    status = json.loads(oh_bros_status("r-test"))
    assert [d["reason"] for d in status["pending_human_decisions"]] == ["apply_confirmation_required"]
    assert "apply_confirmation_required" in (run_dir / "MISSION.md").read_text(encoding="utf-8")

    # An unapplied run keeps the door; applying/applied resolves it in both status and MISSION.md.
    with sqlite3.connect(str(oh_env.db_path)) as conn:
        conn.execute("UPDATE runs SET applied_state = 'applied' WHERE run_id = 'r-test'")
    assert json.loads(oh_bros_status("r-test"))["pending_human_decisions"] == []
    assert "apply_confirmation_required" not in (run_dir / "MISSION.md").read_text(encoding="utf-8")

    write_door("merge_conflict", {"conflicts": [task_id]})
    status = json.loads(oh_bros_status("r-test"))
    assert [d["reason"] for d in status["pending_human_decisions"]] == ["merge_conflict"]
    with sqlite3.connect(str(oh_env.db_path)) as conn:
        conn.execute("UPDATE tasks SET state = 'accepted', integrated = 1 WHERE task_id = ?", (task_id,))
    assert json.loads(oh_bros_status("r-test"))["pending_human_decisions"] == []
    assert "merge_conflict" not in (run_dir / "MISSION.md").read_text(encoding="utf-8")


def test_mission_keeps_full_assumptions_while_status_caps(oh_env: OhBrosPaths, tmp_path: Path) -> None:
    assumption = "assumption: " + "x" * 330 + " CONDITION-PAST-240"
    assert len(assumption) >= 350
    _seed_run(oh_env, tmp_path, state="succeeded", questions=[assumption], claimed_status="done")
    status = json.loads(oh_bros_status("r-test"))
    assert len(status["assumptions"]) == 1 and len(status["assumptions"][0]["text"]) <= 240
    assert "CONDITION-PAST-240" not in status["assumptions"][0]["text"]
    mission = (oh_env.runs_dir / "r-test" / "MISSION.md").read_text(encoding="utf-8")
    assert assumption in mission
    assert "CONDITION-PAST-240" in mission


def test_fit_first_pending_decision_survives_huge_mission_ref() -> None:
    mission_ref = "/" + ("审" * 60 + "/") * 21 + "runs/r-1234567890/MISSION.md"
    assert len(mission_ref.encode("utf-8")) == 3830
    door: dict[str, Any] = {
        "source": "runtime_interrupt", "reason": "needs_decision", "task_id": "t-critical",
        "revision": 7, "detail": "operator must choose the contract boundary",
        "scope": ["src/a.py"], "questions": ["which API?"],
        "options": [
            {"action": "continue", "effect": "send explicit guidance and re-run the same task"},
            {"action": "reroute", "effect": "start a fresh attempt with a revised brief or agent"},
            {"action": "cancel", "effect": "abandon the task without integrating its work"},
        ],
    }
    payload: dict[str, Any] = {
        "ok": True, "run_id": "r-cap", "mission_ref": mission_ref,
        "tasks": [{"id": f"t-{index}", "text": "x"} for index in range(20)],
        "pending_human_decisions": [door],
    }
    _fit_first_pending_decision(payload)
    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert parsed["mission_ref"] == mission_ref
    assert parsed["pending_human_decisions"][0]["task_id"] == "t-critical"
    assert parsed["pending_human_decisions"][0]["reason"] == "needs_decision"


# ── Round 8 surgical regressions: reason-first doors / last-resort refs ──────


def test_merge_conflict_door_waits_for_every_conflicting_task_to_integrate(
    oh_env: OhBrosPaths, tmp_path: Path
) -> None:
    t1 = _seed_run(oh_env, tmp_path, state="accepted", write_scope=["src/a.py"])
    ledger = Ledger(oh_env.db_path)
    t2_row, created = ledger.prepare_task(
        run_id="r-test", request_id="req-conflict-2", project_root=str(tmp_path / "project"),
        brief=_brief(write_scope=["src/b.py"]), agent_id="mock-agent", family="mock",
        model=None, effort=None, objective="Projection test run",
    )
    assert created is True
    t2 = str(t2_row["task_id"])
    run_dir = oh_env.runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = run_dir / "runtime_state.json"

    def set_accepted_integrated(task_id: str, integrated: int) -> None:
        with sqlite3.connect(str(oh_env.db_path)) as conn:
            conn.execute(
                "UPDATE tasks SET state = 'accepted', integrated = ? WHERE task_id = ?",
                (integrated, task_id),
            )

    def write_door(task_id: str, conflicts: list[str] | None) -> None:
        payload = {"conflicts": conflicts} if conflicts is not None else None
        checkpoint.write_text(
            json.dumps(_runtime_interrupt(reason="merge_conflict", task_id=task_id, payload=payload)),
            encoding="utf-8",
        )

    # A `task_id`-only merge conflict stays blocking while the accepted task is unintegrated...
    set_accepted_integrated(t1, 0)
    write_door(t1, None)
    status = json.loads(oh_bros_status("r-test"))
    assert [door["reason"] for door in status["pending_human_decisions"]] == ["merge_conflict"]
    assert "**`merge_conflict`**" in (run_dir / "MISSION.md").read_text(encoding="utf-8")

    # ...and resolves exactly once integration lands.
    set_accepted_integrated(t1, 1)
    assert json.loads(oh_bros_status("r-test"))["pending_human_decisions"] == []
    assert "**`merge_conflict`**" not in (run_dir / "MISSION.md").read_text(encoding="utf-8")

    # BOTH `task_id` and `conflicts`: the already-integrated t1 is not enough while t2 is unintegrated.
    set_accepted_integrated(t2, 0)
    write_door(t1, [t2])
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[
            _task_row(t1, state="accepted") | {"integrated": 1},
            _task_row(t2, state="accepted") | {"integrated": 0},
        ],
        runtime_checkpoint=_runtime_interrupt(
            reason="merge_conflict", task_id=t1, payload={"conflicts": [t2]}
        ),
    )
    assert [door["reason"] for door in projection["pending_human_decisions"]] == ["merge_conflict"]
    status = json.loads(oh_bros_status("r-test"))
    assert [door["reason"] for door in status["pending_human_decisions"]] == ["merge_conflict"]
    assert "**`merge_conflict`**" in (run_dir / "MISSION.md").read_text(encoding="utf-8")

    # EVERY conflicting task must be integrated, including the second one.
    set_accepted_integrated(t2, 1)
    assert json.loads(oh_bros_status("r-test"))["pending_human_decisions"] == []
    assert "**`merge_conflict`**" not in (run_dir / "MISSION.md").read_text(encoding="utf-8")


def test_fit_first_pending_decision_drops_real_refs_before_the_only_door() -> None:
    mission_ref = "/" + ("审" * 60 + "/") * 20 + "x" * 100 + "runs/r-0123456789/MISSION.md"
    assert len(mission_ref.encode("utf-8")) == 3749
    door: dict[str, Any] = {
        "source": "runtime_interrupt", "reason": "needs_decision", "task_id": "t-critical",
        "revision": 7, "detail": "operator must choose the contract boundary",
        "scope": ["src/a.py"], "questions": ["which API?"],
        "options": [
            {"action": "continue", "effect": "send explicit guidance and re-run the same task"},
            {"action": "reroute", "effect": "start a fresh attempt with a revised brief or agent"},
            {"action": "cancel", "effect": "abandon the task without integrating its work"},
        ],
    }
    payload: dict[str, Any] = {
        "ok": True, "run_id": "r-cap", "mission_ref": mission_ref,
        "base_commit": "a" * 40,
        "integration_branch": "oh-bros/integration/r-0123456789",
        "tasks": [{"id": f"t-{index}", "text": "x"} for index in range(20)],
        "pending_human_decisions": [door],
    }
    oversized = len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    assert oversized > MCP_MAX_BYTES
    _fit_first_pending_decision(payload)
    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert parsed["mission_ref"] == mission_ref
    assert parsed["pending_human_decisions"][0]["task_id"] == "t-critical"
    assert parsed["pending_human_decisions"][0]["reason"] == "needs_decision"


# ── Round 9 closure: pigeonhole mission_ref / falsy conflicts / integration branch ──


def test_fit_first_pending_decision_omits_pigeonhole_mission_ref_for_the_door() -> None:
    mission_ref = "/" + ("a" * 200 + "/") * 20 + "r-0123456789/MISSION.md"
    assert len(mission_ref.encode("utf-8")) == 4044
    door: dict[str, Any] = {
        "source": "runtime_interrupt",
        "reason": "apply_confirmation_required",
        "task_id": "",
        "detail": "Apply the verified run to the main workspace?",
        "scope": ["src/a.py"],
        "options": [
            {"action": "apply", "effect": "operator explicitly applies the verified run to the main workspace"},
            {"action": "cancel", "effect": "keep the main workspace untouched and abandon the run"},
        ],
        "revision": 0,
    }
    payload: dict[str, Any] = {
        "ok": True,
        "run_id": "r-cap",
        "mission_ref": mission_ref,
        "tasks": [{"id": f"t-{index}", "text": "x"} for index in range(20)],
        "pending_human_decisions": [door],
    }
    oversized = len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    assert oversized > MCP_MAX_BYTES
    _fit_first_pending_decision(payload)
    raw = cap_mcp_json(payload)
    parsed = json.loads(raw)
    assert len(raw.encode("utf-8")) <= MCP_MAX_BYTES
    assert "mission_ref" not in parsed
    assert parsed["mission_ref_omitted"] is True
    assert parsed["run_id"] == "r-cap"
    first = parsed["pending_human_decisions"][0]
    assert first["source"] == "runtime_interrupt"
    assert first["reason"] == "apply_confirmation_required"


@pytest.mark.parametrize("conflicts", [{}, False, ""])
def test_merge_conflict_with_malformed_falsy_conflicts_stays_blocking(conflicts: Any) -> None:
    projection = build_human_decisions_projection(
        run={"run_id": "r-test"},
        tasks=[_task_row("t1", state="accepted") | {"integrated": 1}],
        runtime_checkpoint=_runtime_interrupt(
            reason="merge_conflict", task_id="t1", payload={"conflicts": conflicts}
        ),
    )
    pending = projection["pending_human_decisions"]
    assert [door["reason"] for door in pending] == ["merge_conflict"]
    assert pending[0]["task_id"] == "t1"


def test_render_mission_markdown_includes_integration_branch() -> None:
    base_commit = "a" * 40
    run: dict[str, Any] = {
        "run_id": "r-branch",
        "objective": "Expose the integration branch",
        "project_root": "/project",
        "base_commit": base_commit,
        "integration_branch": "oh-bros/test/integration",
        "status": "running",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }
    mission = render_mission_markdown(run=run, tasks=[])
    assert f"- **Base Commit**: `{base_commit}`" in mission
    assert "- **Integration Branch**: `oh-bros/test/integration`" in mission
    assert mission.index("- **Base Commit**") < mission.index("- **Integration Branch**")

    without_branch = render_mission_markdown(run={**run, "integration_branch": None}, tasks=[])
    assert "Integration Branch" not in without_branch

