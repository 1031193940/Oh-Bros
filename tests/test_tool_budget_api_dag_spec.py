"""P5 API/DAG/decide parity plus the state-aware tool-budget reclaim guard."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from mcp.server.mcpserver.utilities.func_metadata import func_metadata
from pydantic import ValidationError

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import cli, mcp_server, runtime
from oh_bros.contracts import TaskBrief, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    Ledger,
    _row_requires_budget_decision,
)
from oh_bros.workspace.feature_partitioner import ContractStageSpec, ModuleSlice


@pytest.fixture(name="repo")
def _repo_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    # Reuse the hermetic project fixture (contract, agents, routing) from the Wave 2b harness.
    return harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]


def _ledger() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _force_row(
    task_id: str, *, state: str | None = None, result_json: str | None = None,
    failure_streak: int | None = None, attempt: int | None = None,
) -> None:
    with closing(sqlite3.connect(resolve_paths().db_path)) as conn, conn:
        for column, value in (("state", state), ("result_json", result_json),
                              ("failure_streak", failure_streak), ("attempt", attempt)):
            if value is not None:
                conn.execute(f"UPDATE tasks SET {column} = ? WHERE task_id = ?", (value, task_id))


def _budget_result(*, requires_budget_decision: bool, live_aborted: bool = True,
                   failure_kind: str = "timeout", attempt: int | None = None) -> str:
    payload = {"task_id": "seeded", "state": "interrupted", "observed": {
        "failure_kind": failure_kind,
        "failure_detail": "tool_call_budget_exceeded: role=implement mode=live 65/60 raw calls",
        "tool_budget": {"mode": "live", "raw_calls": 65, "raw_limit": 60, "step_limit": 40,
                        "work_quarters": 260, "live_aborted": live_aborted,
                        "requires_budget_decision": requires_budget_decision,
                        "abort_reason": "raw_calls>=raw_limit"}}}
    if attempt is not None:
        payload["attempt"] = attempt
    return json.dumps(payload)


def _seed_task(repo: Path, *, run_id: str, request_id: str = "seed") -> tuple[str, dict]:
    row, created = _ledger().prepare_task(
        run_id=run_id, request_id=request_id, project_root=str(repo),
        brief=TaskBrief(goal=request_id, access="read_only"),
        agent_id="writer", family="openai", model="gpt", effort="high",
    )
    assert created is True
    return str(row["task_id"]), row


def _brief_of(task_id: str) -> TaskBrief:
    row = _ledger().get_task(task_id)
    assert row is not None
    return TaskBrief.model_validate_json(row["brief_json"])


def test_cli_status_exposes_attempt_and_mode_aware_check_evidence(repo: Path, capsys) -> None:
    run_id = "r-check-evidence"
    task_id, _ = _seed_task(repo, run_id=run_id)
    check = {"id": "repro", "mode": "expect_red", "exit_code": 1, "passed": True}
    result = {"task_id": task_id, "attempt": 2, "observed": {"checks": [check]}}
    _force_row(task_id, state="succeeded", attempt=2, result_json=json.dumps(result))
    assert cli.main(["status", "--run-id", run_id, "--json"]) == 0
    task = json.loads(capsys.readouterr().out)["tasks"][0]
    observed_result = json.loads(task["result_json"])
    assert observed_result["task_id"] == task["task_id"] == task_id
    assert observed_result["attempt"] == task["attempt"] == 2
    assert observed_result["observed"]["checks"] == [check]


def _slice(name: str, *, depends_on: tuple[str, ...] = (), **extra: object) -> dict[str, object]:
    payload: dict[str, object] = {"slice_id": name, "goal": name, "access": "read_only",
                                  "write_scope": [], "depends_on": list(depends_on)}
    payload.update(extra)
    return payload


# ── 0. FastMCP transport validation (M1) ────────────────────────────────────


@pytest.mark.parametrize(("tool_name", "required", "budget_fields"), [
    ("oh_bros_prepare",
     {"run_id": "r", "request_id": "q", "project_root": ".", "goal": "g"},
     ("max_tool_calls", "tool_idle_timeout_s", "reasoning_timeout_s")),
    ("oh_bros_prepare_dag",
     {"run_id": "r", "project_root": ".", "objective": "o", "slices": [_slice("one")]},
     ("max_tool_calls", "timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s")),
    ("oh_bros_decide",
     {"run_id": "r", "task_id": "t", "revision": 1, "decision": "continue"},
     ("max_tool_calls", "timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s")),
])
def test_fastmcp_transport_rejects_bool_budget_args(
    tool_name: str, required: dict[str, object], budget_fields: tuple[str, ...],
) -> None:
    metadata = func_metadata(getattr(mcp_server, tool_name))
    properties = metadata.arg_model.model_json_schema()["properties"]
    for field_name in budget_fields:
        # Transport keeps the exact `integer | null` contract: strictness must not reshape the schema.
        assert properties[field_name]["anyOf"] == [{"type": "integer"}, {"type": "null"}]
        for bad_bool in (False, True):
            with pytest.raises(ValidationError):
                metadata.validate_arguments({**required, field_name: bad_bool})
        for good_value in (None, 0, 7):
            validated = metadata.validate_arguments({**required, field_name: good_value})
            assert validated[field_name] == good_value


# ── 1. ModuleSlice / ContractStageSpec optional budget fields ────────────────


def test_slice_budget_fields_are_optional_and_legacy_round_trips() -> None:
    module = ModuleSlice(slice_id="one", goal="one", write_scope=["one.py"], max_tool_calls=0,
                         timeout_s=120, tool_idle_timeout_s=30, reasoning_timeout_s=60,
                         task_profile="lean", salvage_on_timeout=False)
    assert (module.max_tool_calls, module.timeout_s, module.salvage_on_timeout) == (0, 120, False)
    assert ModuleSlice.model_validate_json(module.model_dump_json()) == module

    stage = ContractStageSpec(goal="contract", contract_paths=["contract.py"], max_tool_calls=7,
                              timeout_s=11, tool_idle_timeout_s=12, reasoning_timeout_s=13,
                              task_profile="deep", salvage_on_timeout=True)
    assert ContractStageSpec.model_validate_json(stage.model_dump_json()) == stage

    parsed = ModuleSlice.model_validate({"slice_id": "legacy", "goal": "legacy",
                                         "write_scope": ["legacy.py"]})
    assert (parsed.max_tool_calls, parsed.timeout_s, parsed.salvage_on_timeout) == (None, None, None)
    assert ModuleSlice.model_validate(parsed.model_dump(mode="json")) == parsed
    legacy_stage = ContractStageSpec.model_validate({"goal": "c", "contract_paths": ["c.py"]})
    assert (legacy_stage.max_tool_calls, legacy_stage.salvage_on_timeout) == (None, None)


@pytest.mark.parametrize(("field_name", "value"), [
    ("max_tool_calls", True), ("max_tool_calls", False), ("max_tool_calls", -1),
    ("timeout_s", True), ("timeout_s", 0), ("tool_idle_timeout_s", -5),
    ("reasoning_timeout_s", 0),
])
def test_slice_budget_fields_reject_bools_and_out_of_range(field_name: str, value: object) -> None:
    with pytest.raises(ValidationError):
        ModuleSlice(slice_id="one", goal="one", write_scope=["one.py"], **{field_name: value})
    with pytest.raises(ValidationError):
        ContractStageSpec(goal="contract", contract_paths=["c.py"], **{field_name: value})


# ── 2. oh_bros_prepare ──────────────────────────────────────────────────────


def test_prepare_forwards_salvage_flag_and_budget_source(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    reply = json.loads(mcp_server.oh_bros_prepare(
        run_id="r-p5-prepare", request_id="explicit-budget", project_root=str(project),
        goal="salvage partial work", role="explore", access="read_only",
        max_tool_calls=0, salvage_on_timeout=False))
    assert reply["ok"] is True, reply
    assert reply["tool_budget_source"] == "brief"
    brief = _brief_of(str(reply["task_id"]))
    assert (brief.max_tool_calls, brief.salvage_on_timeout) == (0, False)

    inherited = json.loads(mcp_server.oh_bros_prepare(
        run_id="r-p5-prepare", request_id="inherited-budget", project_root=str(project),
        goal="inherit the role budget", role="explore", access="read_only"))
    assert inherited["ok"] is True, inherited
    assert inherited["tool_budget_source"] == "inherited"
    assert _brief_of(str(inherited["task_id"])).max_tool_calls is None


@pytest.mark.parametrize("bad_budget", [True, False, -1])
def test_prepare_rejects_invalid_max_tool_calls(tmp_path: Path, bad_budget: bool | int) -> None:
    project = tmp_path / "project"
    project.mkdir()
    request_id = f"bad-{bad_budget}"
    reply = json.loads(mcp_server.oh_bros_prepare(
        run_id="r-p5-prepare-bad", request_id=request_id, project_root=str(project),
        goal="reject bad budgets", role="explore", access="read_only",
        max_tool_calls=bad_budget))  # type: ignore[arg-type]
    assert reply["ok"] is False, reply
    assert "max_tool_calls" in str(reply.get("error") or "")
    assert _ledger().find_task_by_request("r-p5-prepare-bad", request_id) is None


# ── 3. oh_bros_prepare_dag batch defaults ───────────────────────────────────


def test_prepare_dag_applies_batch_defaults_with_slice_overrides(repo: Path) -> None:
    slices = [_slice("zero", max_tool_calls=0, salvage_on_timeout=True),
              _slice("inherit", depends_on=("zero",), frozen_paths=["checks/guard.py"]),
              _slice("explicit", timeout_s=5, tool_idle_timeout_s=6, reasoning_timeout_s=7)]
    stage = {"slice_id": "stage0", "goal": "contract", "contract_paths": ["contract.txt"],
             "acceptance_criteria": [harness.CHECK]}
    reply = json.loads(mcp_server.oh_bros_prepare_dag(
        "r-p5-dag", str(repo), "batch defaults", slices, contract_stage=stage,
        max_tool_calls=40, timeout_s=111, tool_idle_timeout_s=22, reasoning_timeout_s=33,
        task_profile="lean", salvage_on_timeout=False))
    assert reply["ok"] is True, reply
    assert set(reply["slice_task_map"]) == {"stage0", "zero", "inherit", "explicit"}
    briefs = {sid: _brief_of(tid) for sid, tid in reply["slice_task_map"].items()}
    assert briefs["inherit"].frozen_paths == ["checks/guard.py"]

    # Slice-level `0` / `True` / explicit timeouts survive the DAG defaults.
    assert (briefs["zero"].max_tool_calls, briefs["zero"].salvage_on_timeout) == (0, True)
    assert briefs["zero"].timeout_s == 111
    assert (briefs["explicit"].timeout_s, briefs["explicit"].tool_idle_timeout_s,
            briefs["explicit"].reasoning_timeout_s) == (5, 6, 7)
    assert briefs["explicit"].max_tool_calls == 40
    # Unset slices and Stage 0 inherit every DAG default.
    for slice_id in ("inherit", "stage0"):
        brief = briefs[slice_id]
        assert (brief.max_tool_calls, brief.salvage_on_timeout) == (40, False)
        assert (brief.timeout_s, brief.tool_idle_timeout_s, brief.reasoning_timeout_s) == (111, 22, 33)
        assert brief.task_profile == "lean"

    plan_doc = json.loads((resolve_paths().runs_dir / "r-p5-dag" / "dag_plan.json")
                          .read_text(encoding="utf-8"))
    plan_slices = {item["slice_id"]: item for item in plan_doc["plan"]["stage1_slices"]}
    assert plan_slices["zero"]["max_tool_calls"] == 0
    assert plan_slices["zero"]["salvage_on_timeout"] is True
    assert plan_slices["inherit"]["max_tool_calls"] == 40
    assert plan_slices["inherit"]["timeout_s"] == 111
    assert plan_slices["inherit"]["task_profile"] == "lean"
    assert plan_doc["plan"]["stage0_contract"]["max_tool_calls"] == 40
    assert plan_doc["plan"]["stage0_contract"]["salvage_on_timeout"] is False


def test_prepare_dag_replay_syncs_decided_budget_into_dag_plan(repo: Path) -> None:
    run_id = "r-p5-dag-replay-budget"
    slices = [_slice("one")]
    first = json.loads(mcp_server.oh_bros_prepare_dag(
        run_id, str(repo), "replay budget", slices, max_tool_calls=40))
    assert first["ok"] is True, first
    task_id = first["slice_task_map"]["one"]
    assert _brief_of(task_id).max_tool_calls == 40

    row = _ledger().get_task(task_id)
    assert row is not None
    decided = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "continue", max_tool_calls=120))
    assert decided["ok"] is True, decided
    assert _brief_of(task_id).max_tool_calls == 120

    # Same request payload as the first call: replay must not resurrect the stale 40.
    replay = json.loads(mcp_server.oh_bros_prepare_dag(
        run_id, str(repo), "replay budget", slices, max_tool_calls=40))
    assert replay["ok"] is True, replay
    assert replay["slice_task_map"]["one"] == task_id
    assert _brief_of(task_id).max_tool_calls == 120

    plan_doc = json.loads((resolve_paths().runs_dir / run_id / "dag_plan.json")
                          .read_text(encoding="utf-8"))
    plan_slices = {item["slice_id"]: item for item in plan_doc["plan"]["stage1_slices"]}
    assert plan_slices["one"]["max_tool_calls"] == 120


@pytest.mark.parametrize("kwargs", [
    {"max_tool_calls": -1}, {"max_tool_calls": True}, {"timeout_s": 0},
    {"tool_idle_timeout_s": -3}, {"reasoning_timeout_s": False},
])
def test_prepare_dag_rejects_invalid_batch_defaults_before_creating_tasks(
    repo: Path, kwargs: dict[str, object],
) -> None:
    run_id = "r-p5-dag-invalid"
    reply = json.loads(mcp_server.oh_bros_prepare_dag(
        run_id, str(repo), "invalid defaults", [_slice("one")], **kwargs))  # type: ignore[arg-type]
    assert reply["ok"] is False, reply
    assert "Invalid" in str(reply.get("error") or "")
    ledger = _ledger()
    assert ledger.list_tasks(run_id) == []
    assert ledger.list_scope_leases(run_id) == []
    assert not (resolve_paths().runs_dir / run_id / "dag_plan.json").exists()


@pytest.mark.parametrize("stage_zero,field,value", [
    (False, "non_goals", ["avoid unrelated work"]),
    (False, "competing_group", "independent"),
    (False, "write_scpoe", ["only.py"]),
    (True, "non_goals", ["avoid unrelated work"]),
    (True, "competing_group", "independent"),
    (True, "frozen_paths", ["tests/guard.py"]),
])
def test_dag_rejects_unsupported_node_fields_before_dispatch(
    repo: Path, stage_zero: bool, field: str, value: object,
) -> None:
    run_id = "r-dag-invalid-field"
    stage = {"goal": "contract", "contract_paths": ["contract.txt"], "acceptance_criteria": [harness.CHECK]}
    slices = [_slice("first"), _slice("second")]
    node = stage if stage_zero else slices[1]
    node[field] = value
    reply = json.loads(mcp_server.oh_bros_prepare_dag(run_id, str(repo), "reject", slices, contract_stage=stage))
    assert reply["ok"] is False, reply
    assert ("invalid_contract_stage" if stage_zero else "invalid_slice") in reply["error"]
    assert field in reply["error"]
    ledger = _ledger()
    assert ledger.get_run(run_id) is None
    assert not ledger.list_tasks(run_id) and not ledger.list_scope_leases(run_id)
    assert not (resolve_paths().runs_dir / run_id / "dag_plan.json").exists()


@pytest.mark.parametrize("stage_zero", [True, False])
def test_cli_rejects_unsupported_dag_constraints_before_runtime(tmp_path, monkeypatch, capsys, stage_zero):
    plan = {"run_id": "r-bad-plan", "project_root": str(tmp_path), "objective": "check",
            "stage0_contract": {"goal": "contract", "contract_paths": ["api.py"]},
            "stage1_slices": [_slice("first")]}
    node = plan["stage0_contract"] if stage_zero else plan["stage1_slices"][0]
    node["non_goals"] = ["must not be silently dropped"]
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(json.dumps(plan), encoding="utf-8")
    monkeypatch.setattr(runtime, "AutonomousDagRuntime", lambda: pytest.fail("invalid plan reached runtime"))
    assert cli.main(["run", str(plan_file), "--json"]) == 1
    error = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert error["error"] == "invalid_plan" and "non_goals" in error["message"]


def test_prepare_dag_rolls_back_only_newly_created_tasks(
    repo: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_prepare = mcp_server.oh_bros_prepare
    calls = {"n": 0}

    def flaky_prepare(*args: object, **kwargs: object) -> str:
        raw = real_prepare(*args, **kwargs)
        calls["n"] += 1
        if calls["n"] == 2:
            receipt = json.loads(raw)
            receipt.update({"ok": False, "error": "simulated second-slice failure"})
            return json.dumps(receipt)
        return raw

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", flaky_prepare)
    run_id = "r-p5-dag-rollback"
    reply = json.loads(mcp_server.oh_bros_prepare_dag(
        run_id, str(repo), "rollback",
        [_slice("one"), _slice("two", depends_on=("one",))], max_tool_calls=12))
    assert reply["ok"] is False, reply
    assert "simulated second-slice failure" in str(reply.get("error") or "")
    ledger = _ledger()
    assert ledger.list_tasks(run_id) == []
    assert ledger.list_scope_leases(run_id) == []
    tasks_dir = resolve_paths().runs_dir / run_id / "tasks"
    assert not tasks_dir.exists() or not list(tasks_dir.iterdir())


# ── 4. oh_bros_decide budget overrides ──────────────────────────────────────


def test_decide_continue_updates_budget_timeouts_and_resets_it(repo: Path) -> None:
    run_id = "r-p5-decide-budget"
    task_id, row = _seed_task(repo, run_id=run_id)
    reply = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "continue", max_tool_calls=0,
        timeout_s=120, tool_idle_timeout_s=30, reasoning_timeout_s=60))
    assert reply["ok"] is True, reply
    brief = _brief_of(task_id)
    assert (brief.max_tool_calls, brief.timeout_s, brief.tool_idle_timeout_s,
            brief.reasoning_timeout_s) == (0, 120, 30, 60)

    updated = _ledger().get_task(task_id)
    assert updated is not None
    reset = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(updated["revision"]), "continue", reset_max_tool_calls=True))
    assert reset["ok"] is True, reset
    brief = _brief_of(task_id)
    assert brief.max_tool_calls is None
    assert (brief.timeout_s, brief.tool_idle_timeout_s, brief.reasoning_timeout_s) == (120, 30, 60)


def test_decide_rejects_reset_and_explicit_budget_together(repo: Path) -> None:
    task_id, row = _seed_task(repo, run_id="r-p5-decide-conflict")
    reply = json.loads(mcp_server.oh_bros_decide(
        "r-p5-decide-conflict", task_id, int(row["revision"]), "continue",
        max_tool_calls=10, reset_max_tool_calls=True))
    assert reply["ok"] is False, reply
    assert "reset_max_tool_calls" in str(reply.get("error") or "")
    unchanged = _ledger().get_task(task_id)
    assert unchanged is not None and int(unchanged["revision"]) == int(row["revision"])


@pytest.mark.parametrize("decision", ["accept", "cancel"])
@pytest.mark.parametrize("kwargs", [{"max_tool_calls": 5}, {"timeout_s": 5},
                                    {"reset_max_tool_calls": True}])
def test_decide_rejects_budget_args_outside_continue_or_reroute(
    repo: Path, decision: str, kwargs: dict[str, object],
) -> None:
    run_id = f"r-p5-decide-kind-{decision}"
    task_id, row = _seed_task(repo, run_id=run_id)
    reply = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), decision, **kwargs))  # type: ignore[arg-type]
    assert reply["ok"] is False, reply
    assert "continue" in str(reply.get("error") or "")
    unchanged = _ledger().get_task(task_id)
    assert unchanged is not None and unchanged["state"] == row["state"]


@pytest.mark.parametrize("kwargs", [{"max_tool_calls": -1}, {"max_tool_calls": True},
                                    {"timeout_s": 0}, {"tool_idle_timeout_s": False},
                                    {"reasoning_timeout_s": -2}])
def test_decide_rejects_invalid_budget_values(repo: Path, kwargs: dict[str, object]) -> None:
    task_id, row = _seed_task(repo, run_id="r-p5-decide-invalid")
    reply = json.loads(mcp_server.oh_bros_decide(
        "r-p5-decide-invalid", task_id, int(row["revision"]), "continue",
        **kwargs))  # type: ignore[arg-type]
    assert reply["ok"] is False, reply
    unchanged = _ledger().get_task(task_id)
    assert unchanged is not None and int(unchanged["revision"]) == int(row["revision"])


def test_decide_rejects_stale_revision_cas(repo: Path) -> None:
    task_id, row = _seed_task(repo, run_id="r-p5-decide-cas")
    reply = json.loads(mcp_server.oh_bros_decide(
        "r-p5-decide-cas", task_id, int(row["revision"]) + 5, "continue", max_tool_calls=9))
    assert reply["ok"] is False, reply
    assert "Revision mismatch" in str(reply.get("error") or "")
    assert _brief_of(task_id).max_tool_calls is None


def test_decide_hints_the_next_budget_after_a_budget_abort(repo: Path) -> None:
    run_id = "r-p5-decide-hint"
    task_id, row = _seed_task(repo, run_id=run_id)
    _force_row(task_id, state=TaskState.INTERRUPTED.value,
               result_json=_budget_result(requires_budget_decision=True))
    reply = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "continue", feedback="go on"))
    assert reply["ok"] is True, reply
    hint = reply["tool_budget_hint"]
    assert (hint["previous_mode"], hint["used_raw_calls"], hint["used_work_units"]) == ("live", 65, 65.0)
    assert (hint["previous_step_limit"], hint["previous_raw_limit"]) == (40, 60)
    assert hint["abort_reason"] == "raw_calls>=raw_limit"
    # max(60, 65) * 1.5 == 97.5 -> 97, inside the [60, 300] advisory band.
    assert hint["suggested_max_tool_calls"] == 97
    # Advisory only: the brief keeps inheriting the role budget.
    assert _brief_of(task_id).max_tool_calls is None


def test_budget_only_reroute_is_not_a_spec_revision(repo: Path) -> None:
    task_id, row = _seed_task(repo, run_id="r-p5-reroute")
    budget_only = TaskBrief.model_validate_json(row["brief_json"]).model_copy(
        update={"max_tool_calls": 120})
    assert mcp_server._reroute_spec_changed(
        row, budget_only, new_tier=None, rework_reason="", escalated_from=None) is False
    view = mcp_server._spec_view(budget_only)
    assert "max_tool_calls" not in view and "timeout_s" not in view


def test_budget_only_reroute_does_not_bypass_same_root_cause_x2(repo: Path) -> None:
    run_id = "r-p5-reroute-x2"
    task_id, row = _seed_task(repo, run_id=run_id)
    _force_row(task_id, state=TaskState.FAILED.value, failure_streak=2, result_json=json.dumps(
        {"observed": {"failure_kind": "error", "failure_detail": "deterministic failure"}}))
    blocked = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "reroute", max_tool_calls=120))
    assert blocked["ok"] is False, blocked
    assert "same_root_cause_x2" in str(blocked.get("error") or "")

    allowed = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "reroute", max_tool_calls=120,
        rework_reason="The previous budget was too small for the remaining edits."))
    assert allowed["ok"] is True, allowed
    assert _brief_of(task_id).max_tool_calls == 120


# ── 5. State-aware requires_budget_decision guard ───────────────────────────


def test_interrupted_budget_abort_blocks_claim_until_decided(repo: Path) -> None:
    run_id = "r-p5-guard"
    task_id, row = _seed_task(repo, run_id=run_id)
    _force_row(task_id, state=TaskState.INTERRUPTED.value,
               result_json=_budget_result(requires_budget_decision=True))
    with pytest.raises(ConflictError) as claim_exc:
        _ledger().claim_task_attempt(task_id=task_id, account_key="bucket", pid=os.getpid())
    assert "tool-call budget" in str(claim_exc.value)
    assert "continue/reroute/cancel" in str(claim_exc.value)

    with pytest.raises(ConflictError) as queue_exc:
        _ledger().enqueue_task_wait(task_id=task_id, bucket_key="bucket", pid=os.getpid())
    assert "tool-call budget" in str(queue_exc.value)

    # `oh_bros_decide(continue)` moves the row to PREPARED without clearing `result_json`; the
    # stale flag must then be ignored so the task is claimable again.
    decided = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "continue", max_tool_calls=150))
    assert decided["ok"] is True, decided
    prepared = _ledger().get_task(task_id)
    assert prepared is not None
    assert prepared["state"] == TaskState.PREPARED.value and prepared["result_json"]
    attempt, slot_id = _ledger().claim_task_attempt(
        task_id=task_id, account_key="bucket", pid=os.getpid())
    assert attempt >= 1 and slot_id


def test_interrupted_row_without_budget_flag_stays_claimable(repo: Path) -> None:
    task_id, _row = _seed_task(repo, run_id="r-p5-guard-legacy")
    _force_row(task_id, state=TaskState.INTERRUPTED.value,
               result_json=json.dumps({"observed": {"failure_kind": "timeout"}}))
    attempt, slot_id = _ledger().claim_task_attempt(
        task_id=task_id, account_key="bucket", pid=os.getpid())
    assert attempt >= 1 and slot_id


def test_runtime_inspect_row_interrupts_on_budget_abort(repo: Path) -> None:
    run_id = "r-p5-runtime"
    task_id, _row = _seed_task(repo, run_id=run_id)
    _force_row(task_id, state=TaskState.INTERRUPTED.value,
               result_json=_budget_result(requires_budget_decision=True))
    interrupted_row = _ledger().get_task(task_id)
    assert interrupted_row is not None

    owd = runtime.AutonomousDagRuntime._inspect_row_for_interrupt(
        task_id=task_id, row=interrupted_row, observed=None, contract_paths=())
    assert owd is not None and owd.reason == "execution_failed"
    assert "tool-call budget" in owd.detail
    assert owd.escalation_payload["requires_budget_decision"] is True

    # Same stored result on a PREPARED row: the guard is inert (post-decide resume path).
    prepared_row = dict(interrupted_row, state=TaskState.PREPARED.value)
    assert runtime.AutonomousDagRuntime._inspect_row_for_interrupt(
        task_id=task_id, row=prepared_row, observed=None, contract_paths=()) is None


def test_stale_result_json_from_earlier_attempt_does_not_gate_reclaim(repo: Path) -> None:
    run_id = "r-p5-stale-result-attempt"
    task_id, row = _seed_task(repo, run_id=run_id)
    ledger = _ledger()

    # Interrupted attempt 1: its own budget observation must gate the task.
    _force_row(task_id, state=TaskState.INTERRUPTED.value, attempt=1,
               result_json=_budget_result(requires_budget_decision=True, attempt=1))
    assert _row_requires_budget_decision(ledger.get_task(task_id)) is True

    # Decide(continue) moves to PREPARED without clearing result_json.
    decided = json.loads(mcp_server.oh_bros_decide(
        run_id, task_id, int(row["revision"]), "continue", max_tool_calls=150))
    assert decided["ok"] is True, decided
    prepared = ledger.get_task(task_id)
    assert prepared is not None and prepared["state"] == TaskState.PREPARED.value
    assert _row_requires_budget_decision(prepared) is False

    # Attempt 2 is claimed, then crashes/reclaims without writing its own result_json.
    attempt, _slot_id = ledger.claim_task_attempt(
        task_id=task_id, account_key="bucket", pid=os.getpid())
    assert attempt == 2
    assert _row_requires_budget_decision(ledger.get_task(task_id)) is False

    _force_row(task_id, state=TaskState.INTERRUPTED.value,
               result_json=_budget_result(requires_budget_decision=True, attempt=1))
    stale = ledger.get_task(task_id)
    assert stale is not None and int(stale["attempt"]) == 2
    assert _row_requires_budget_decision(stale) is False
