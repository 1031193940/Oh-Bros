"""Wave 3A host-side MCP pagination, reroute handoff, prepare budget, gate hint, and Stop cap."""

from __future__ import annotations

import inspect
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

from oh_bros import hooks_cmd
from oh_bros import mcp_server
from oh_bros.contracts import AgentRecord, ModelOption, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.handoff import RerouteHandoff
from oh_bros.routing.router import RouteDecision
from oh_bros.storage.artifacts import ARTIFACT_MAX_BYTES, MCP_MAX_BYTES, cap_mcp_json
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator

RUN = "r-wave3-host"


def _artifact_path(name: str, data: bytes) -> Path:
    path = resolve_paths().runs_dir / RUN / "artifacts" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


def test_artifact_pages_fit_the_16k_envelope_without_touching_the_4k_mcp_cap() -> None:
    assert MCP_MAX_BYTES == 4096
    assert ARTIFACT_MAX_BYTES == 16_384
    assert len(cap_mcp_json({"ok": True, "text": "x" * 10_000}).encode("utf-8")) <= MCP_MAX_BYTES

    twelve_k = _artifact_path("report-12k.md", b"a" * 12_000)
    first = json.loads(mcp_server.oh_bros_artifact(str(twelve_k)))
    assert first["ok"] is True and first["exists"] is True
    assert first["bytes_read"] == 12_000
    assert first["has_more"] is False

    sixteen_k = _artifact_path("report-16k.md", b"b" * 16_000)
    raw = mcp_server.oh_bros_artifact(str(sixteen_k))
    assert len(raw.encode("utf-8")) <= ARTIFACT_MAX_BYTES
    page = json.loads(raw)
    assert page["bytes_read"] == 12_000 and page["has_more"] is True
    assert page["next_offset"] == 12_000

    second_raw = mcp_server.oh_bros_artifact(str(sixteen_k), offset=page["next_offset"])
    assert len(second_raw.encode("utf-8")) <= ARTIFACT_MAX_BYTES
    second = json.loads(second_raw)
    assert second["bytes_read"] == 4_000 and second["has_more"] is False

    oversized_limit = json.loads(mcp_server.oh_bros_artifact(str(sixteen_k), limit=10**9))
    assert oversized_limit["bytes_read"] <= 14_800
    assert oversized_limit["has_more"] is True


def test_prepare_forwards_max_tool_calls_into_the_persisted_brief(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    reply = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-wave3-budget",
            request_id="budget",
            project_root=str(project),
            goal="Keep the per-task tool budget configurable",
            role="explore",
            access="read_only",
            max_tool_calls=9,
        )
    )
    assert reply["ok"] is True
    task = Ledger(resolve_paths().db_path).get_task(reply["task_id"])
    assert task is not None
    assert TaskBrief.model_validate_json(task["brief_json"]).max_tool_calls == 9


def _seed_failed_reroute_task(paths, project: Path) -> tuple[str, dict, dict]:
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(
        goal="Resume the interrupted host MCP work",
        background="operator notes\n\n[Handoff old] stale handoff summary\n\nkeep this note",
        upstream_refs=["artifact://keep-me", str(paths.runs_dir / RUN / "handoffs" / "old.md")],
        access="write",
        write_scope=["src/"],
    )
    task, run = ledger.prepare_task(
        run_id=RUN,
        request_id="reroute-seed",
        project_root=str(project),
        brief=brief,
        agent_id="writer",
        family="openai",
        model="writer-model",
        effort="high",
    )
    old_handoff = paths.runs_dir / RUN / "handoffs" / "old.md"
    old_handoff.parent.mkdir(parents=True, exist_ok=True)
    old_handoff.write_text("# old handoff\n", encoding="utf-8")
    return task["task_id"], task, run


def _mark_failed(paths, task_id: str, attempt: int, diff_text: str) -> None:
    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / f"a{attempt}"
    attempt_dir.mkdir(parents=True, exist_ok=True)
    diff_path = attempt_dir / "diff.patch"
    diff_path.write_text(diff_text, encoding="utf-8")
    result = {
        "run_id": RUN,
        "task_id": task_id,
        "attempt": attempt,
        "state": "failed",
        "observed": {
            "failure_kind": "error",
            "test_tampering_detected": False,
            "head_moved": False,
            "reparse_violations": [],
            "revert_failures": [],
            "scope_violations": [],
            "diff_artifact_ref": str(diff_path),
            "diff_files": ["src/app.py"],
        },
        "claimed": {"summary": "interrupted"},
    }
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET state = 'failed', attempt = ?, result_json = ? WHERE task_id = ?",
            (attempt, json.dumps(result), task_id),
        )


def _agent(agent_id: str, family: str) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor=family,
        family=family,
        executor="cli",
        selected_binary=sys.executable,
        health="L3",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug=f"{agent_id}-model",
                family=family,
                tier="flagship",
                credential="verified",
                efforts=["high", "xhigh"],
            )
        ],
    )


def test_reroute_resolves_carry_patch_before_handoff_and_dedups_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = resolve_paths()
    project = tmp_path / "project"
    project.mkdir()
    task_id, _task, _run = _seed_failed_reroute_task(paths, project)
    _mark_failed(paths, task_id, 1, "diff --git a/src/app.py b/src/app.py\n")

    agents = [_agent("writer", "openai"), _agent("reviewer", "deepseek")]
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda self, **kwargs: agents)

    def fake_route(self, brief, discovered):
        return RouteDecision(
            selected_agent=discovered[1],
            selected_model="reviewer-model",
            selected_effort="high",
            selected_tier="flagship",
            selected_family="deepseek",
        )

    monkeypatch.setattr(mcp_server.Router, "route", fake_route)
    builds: list[dict] = []

    def fake_build(**kwargs):
        builds.append(kwargs)
        row = kwargs["task_row"]
        token = kwargs.get("unique_token", "token")
        stem = f"{row['task_id']}-a{row.get('attempt', 0)}-{token}"
        doc = paths.runs_dir / RUN / "handoffs" / f"{stem}.md"
        doc.parent.mkdir(parents=True, exist_ok=True)
        mode = kwargs["effective_handoff_mode"]
        doc.write_text(f"# Reroute Handoff (`mode={mode}`)\n", encoding="utf-8")
        patch = doc.with_name(f"{stem}-carry.patch")
        feedback = kwargs.get("feedback", "")
        summary = f"[Reroute Handoff | mode={mode}] {feedback} latest"
        if mode == "carry_diff":
            # The already-verified bytes must be handed to the builder, not re-exported.
            precomputed = kwargs.get("precomputed_carry_patch_path")
            assert precomputed is not None and Path(precomputed) == patch
            # The patch must already exist when the handoff text is rendered.
            assert patch.is_file() and patch.stat().st_size > 0
            return RerouteHandoff(doc, summary, str(patch))
        return RerouteHandoff(doc, summary)

    monkeypatch.setattr(mcp_server, "build_reroute_handoff", fake_build)

    first = json.loads(
        mcp_server.oh_bros_decide(
            RUN,
            task_id,
            1,
            "reroute",
            feedback="resume from the partial patch",
            handoff_mode="auto",
        )
    )
    assert first["ok"] is True, first
    assert builds[-1]["handoff_mode"] == "carry_diff"
    assert builds[-1]["effective_handoff_mode"] == "carry_diff"

    ledger = Ledger(paths.db_path)
    row = ledger.get_task(task_id)
    assert row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"])
    first_ref = brief.upstream_refs[-1]
    assert Path(first_ref).name in first_ref and "handoffs" in Path(first_ref).parts
    assert brief.upstream_refs[:-1] == ["artifact://keep-me"]
    assert brief.background.count("[Reroute Handoff") == 1
    assert "[Handoff old]" not in brief.background
    assert "keep this note" in brief.background

    _mark_failed(paths, task_id, 2, "diff --git a/src/app.py b/src/app.py\n# second\n")
    second = json.loads(
        mcp_server.oh_bros_decide(
            RUN,
            task_id,
            int(row["revision"]),
            "reroute",
            feedback="second pass",
            handoff_mode="auto",
        )
    )
    assert second["ok"] is True, second
    row = ledger.get_task(task_id)
    assert row is not None
    brief = TaskBrief.model_validate_json(row["brief_json"])
    assert len([ref for ref in brief.upstream_refs if "handoffs" in Path(ref).parts]) == 1
    assert brief.upstream_refs[:-1] == ["artifact://keep-me"]
    assert brief.upstream_refs[-1] != first_ref
    assert brief.background.count("[Reroute Handoff") == 1
    assert "second pass" in brief.background


def test_high_release_gate_hint_matches_the_one_family_wave1a_gate() -> None:
    source = " ".join(inspect.getsource(integrator.apply_run_to_main).split())
    assert (
        '"RiskLevel.HIGH release gate requires current integration proof and " '
        '"1 independent passing review family."'
    ) in source
    assert "override may waive only the 2nd family" not in source


def test_stop_hook_total_block_cap_survives_new_edits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("OH_BROS_MAX_STOP_BLOCKS", raising=False)
    payload = {
        "conversationId": "conv-wave3-total",
        "cwd": str(tmp_path),
        "lastUserInput": "/bros-orchestrate wave3 stop cap",
    }

    def edit(name: str) -> None:
        hooks_cmd.handle_post_tool(
            {**payload, "toolCall": {"name": "write_file", "args": {"Path": name}}}
        )

    edit("src/first.py")
    edit("src/second.py")
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"

    burst = hooks_cmd.handle_stop(payload)
    assert burst["decision"] == "allow"
    assert "2-block burst cap" in burst["systemMessage"]
    assert "3-block session cap still applies" in burst["systemMessage"]

    state_path = resolve_paths().data_dir / "hook_sessions" / "conv-wave3-total.json"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["stop_review_blocks"] == 2
    assert state["stop_review_blocks_total"] == 2

    # Next explicit turn starts cleanly (resetting the short burst counter, not the session ceiling).
    assert hooks_cmd.handle_pre_invocation(payload) == {}
    edit("src/third.py")
    edit("src/third_b.py")
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["stop_review_blocks"] == 0
    assert state["stop_review_blocks_total"] == 2
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["stop_review_blocks_total"] == 3

    result = hooks_cmd.handle_stop(payload)
    assert result["decision"] == "allow"
    assert "3-block session cap" in result["systemMessage"]

    assert hooks_cmd.handle_pre_invocation(payload) == {}
    edit("src/fourth.py")
    edit("src/fourth_b.py")
    result = hooks_cmd.handle_stop(payload)
    assert result["decision"] == "allow"
    assert "3-block session cap" in result["systemMessage"]
