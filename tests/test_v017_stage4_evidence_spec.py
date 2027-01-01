"""Stage 4 evidence receipts through live task execution and DAG preparation."""

import hashlib
import json
import sqlite3
from io import BytesIO
from unittest.mock import Mock, patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner, task_ops
from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.adapters.base import AdapterCapabilities
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.contracts import CredentialStatus, NormalizedEvent, TaskBrief, UsageEvent
from oh_bros.workspace.feature_partitioner import (
    ModuleSlice, PartitionPlan, coalesce_homogeneous_micro_slices, extract_coalesced_slice_map,
)

isolated, lab, worker = phase1.isolated, phase1.lab, phase1.worker


def test_native_prefix_cache_opt_in():
    assert AdapterCapabilities(direct_read_only=False, resume=False).supports_native_prefix_cache is False
    for adapter in (AntigravityAdapter, CodexAdapter, ClaudeCodeAdapter, DeepSeekHarnessAdapter):
        assert adapter.capabilities.supports_native_prefix_cache is True


def set_rollout(lab, enabled):
    (lab.paths.config_dir / "preferences.yaml").write_text(
        f"perf_rollout: {{evidence_delivery: {str(enabled).lower()}}}", encoding="utf-8",
    )


@pytest.mark.parametrize(("enabled", "cached", "mode"), [
    (True, 18, "cache_hit"), (True, 0, "miss"), (False, 18, None),
])
def test_codex_prefix_receipt(lab, worker, monkeypatch, enabled, cached, mode):
    set_rollout(lab, enabled)
    original = CodexAdapter.build_invocation

    def invoke(self, **kwargs):
        spec = original(self, **kwargs)
        spec.stdin_bytes = kwargs["prompt_text"].encode()
        return spec

    monkeypatch.setattr(CodexAdapter, "build_invocation", invoke)
    tid = phase1.task(lab, "edit", access="write", write_scope=["core.py"])
    usage = {"input_tokens": 30, "cached_input_tokens": cached, "output_tokens": 10}
    event = json.dumps({"type": "turn.completed", "usage": usage})
    worker.scripts["edit"] = f"sys.stdin.read()\nprint({event!r}, flush=True)"
    result = runner.execute_task(tid, paths=lab.paths)
    assert worker.turns, result.observed.failure_detail
    _, prompt, directory = worker.turns[0]
    assert (prompt.index("Required Final Response") < prompt.index("Assignment:")) is enabled
    rows = [r for r in lab.db.list_evidence_deliveries("phase1", task_id=tid) if r["strategy"] == "S8-C"]
    if not enabled:
        assert rows == []
        return
    row, = rows
    persisted, = lab.db.list_usage_events("phase1")
    assert row["usage_event_id"] == persisted["id"] and persisted["cached_input_tokens"] == cached
    assert row["delivered_mode"] == mode and row["transport_confirmed"]
    prefix = prompt[:prompt.index("\n\nWRITE MODE:")].encode()
    assert prefix.endswith(b"\n```")
    assert row["source_digest"] == hashlib.sha256(prefix).hexdigest()
    meta = json.loads(row["metadata_json"])
    assert meta["prefix_bytes"] == len(prefix) and meta["enabled"] is True
    assert meta["round"] and meta["checkpoint"] == 0
    summary = json.loads((directory / "context_summary.json").read_bytes())
    assert all(item["id"] != row["id"] for item in summary["confirmed_manifest"])


def test_static_prefix_excludes_task_specific_mode():
    digests = []
    for name, limit in (("first", 100), ("second", 200)):
        prompt = runner.render_worker_prompt(
            TaskBrief(goal=name, access="write", write_scope=[f"{name}.py"], max_changed_lines=limit),
            task_id=name, attempt=1, workspace_dir=name, evidence_delivery_enabled=True,
            supports_native_prefix_cache=True,
        )
        prefix, digest, size = runner._static_prompt_prefix(prompt)
        assert prefix.endswith("\n```") and prompt.startswith(prefix + "\n\nWRITE MODE:")
        assert digest == hashlib.sha256(prefix.encode()).hexdigest() and size == len(prefix.encode())
        digests.append(digest)
    assert digests[0] == digests[1]
    assert runner._static_prompt_prefix("static\n```\n\nREAD-ONLY MODE: test")[0] == "static\n```"


@pytest.mark.parametrize("prompt", ["WRITE MODE: dynamic\nAssignment: task", "no boundary or assignment"])
def test_missing_prefix_boundary_has_no_digest(prompt):
    assert runner._static_prompt_prefix(prompt) == ("", "", 0)


def prefix_round(lab, **overrides):
    event = UsageEvent(
        lifecycle_id="run", phase_id="implement", run_id="run", task_id="edit", attempt=1, source="worker",
        adapter="codex", session_key="session", event_id="first", counter_scope="turn_delta",
        input_tokens=30, cached_input_tokens=10, output_tokens=5, semantics=CodexAdapter.usage_semantics,
    ).model_copy(update=overrides)
    assert lab.db.record_usage_event_with_watermark(event)
    scope = runner._EvidenceRound(
        lab.db, "run", "edit", 1, 0, TaskBrief(goal="edit"), [], "tree", 0, [],
        session="session", prefix_cache_enabled=True, prefix_sha256="a" * 64, prefix_bytes=10,
    )
    return scope, event


def test_prefix_receipt_requires_persisted_final_usage(lab):
    scope, event = prefix_round(lab)
    scope.close([event, event.model_copy(update={"event_id": "missing"})])
    assert not lab.db.list_evidence_deliveries("run")


@pytest.mark.parametrize(("reason", "completeness", "cached"), [
    ("out_of_order", "complete", 10), (None, "partial", 10), (None, "complete", None),
])
def test_prefix_requires_usable_persisted_counters(lab, reason, completeness, cached):
    scope, event = prefix_round(lab)
    # Vary each persisted field independently of the complete in-memory event.
    with lab.db._tx(immediate=True) as conn:
        conn.execute("""UPDATE usage_events SET isolation_reason=?, completeness=?, cached_input_tokens=?
                        WHERE event_id=?""", (reason, completeness, cached, event.event_id))
    scope.close([event])
    assert not lab.db.list_evidence_deliveries("run")


@pytest.mark.parametrize("override", [{"session_key": "different"}, {"counter_epoch": 1}])
def test_prefix_requires_matching_usage_identity(lab, override):
    scope, event = prefix_round(lab, **override)
    scope.close([event])
    assert not lab.db.list_evidence_deliveries("run")


@pytest.mark.parametrize("case", ["compaction", "session", "transport", "epoch"])
def test_prefix_invalidated_for_rest_of_round(lab, case):
    scope, event = prefix_round(lab)
    if case == "epoch":
        scope.bound_epoch = 1
    scope.observe(NormalizedEvent(
        kind="other", raw={"type": "context_compacted"} if case == "compaction" else {},
        session_id="other" if case == "session" else None, transport_error=case == "transport",
    ))
    assert not scope.prefix_cache_enabled
    scope.observe(NormalizedEvent(kind="message", session_id=event.session_key))
    scope.close([event])
    assert not any(r["strategy"] == "S8-C" for r in lab.db.list_evidence_deliveries("run"))


def test_stdout_ledger_failure_invalidates_prefix_even_after_recovery(lab, tmp_path):
    scope, event = prefix_round(lab)
    scope.observe(NormalizedEvent(kind="message", session_id=event.session_key))
    assert scope.cursor and scope.prefix_cache_enabled
    adapter = Mock()
    adapter.parse_event_line.return_value = NormalizedEvent(kind="tool_end", exit_code=0, text="result")
    state = runner._RoundIOState(
        mp=Mock(popen=Mock(stdout=BytesIO(b"tool result\n"))), adapter=adapter, watchdog=Mock(), tracker=Mock(),
        events_file=tmp_path / "events.jsonl", stderr_file=tmp_path / "stderr.log",
        append_logs=False, sandbox_mode="native", evidence=scope,
    )
    with patch.object(lab.db, "_tx", side_effect=sqlite3.OperationalError("busy")):
        runner._run_stdout_reader(state)
    assert state.event_errors == ["Evidence ledger unavailable: busy"]
    assert state.evidence is None
    assert not scope.prefix_cache_enabled
    scope.close([event])
    assert not any(r["strategy"] == "S8-C" for r in lab.db.list_evidence_deliveries("run"))


def micro(sid, estimate, profile="micro-doc"):
    suffix = "md" if profile == "micro-doc" else "toml"
    return dict(slice_id=sid, goal=f"Edit {sid}", task_profile=profile, estimated_lines=estimate,
                write_scope=[f"files/{sid}.{suffix}"], frozen_paths=[f"proof/{sid}.txt"],
                acceptance_criteria=[dict(id=sid, text=f"Verify {sid}", check=f"echo {sid}")])


def test_external_estimates_do_not_fill_missing_slice_estimates():
    slices = [ModuleSlice.model_validate(micro("a", 10)), ModuleSlice.model_validate(micro("b", None))]
    merged = coalesce_homogeneous_micro_slices(slices, estimated_lines={"a": 10, "b": 20})
    plain, groups = extract_coalesced_slice_map(merged)
    owner, = plain
    assert groups == {"a": ["a", "b"]} and owner.estimated_lines is None
    assert type(owner) is ModuleSlice and "originals" not in owner.model_dump()


def prepare_receipt(lab, monkeypatch, slices, enabled=True, **kwargs):
    # The isolated test host can itself be nested under a worktree in CI.
    monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    agent = lab.db.get_agent_record("codex")
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    lab.db.save_agent_record(agent)
    monkeypatch.setattr(lab.server.DiscoveryEngine, "discover", lambda *args, **kwargs: [agent])
    set_rollout(lab, enabled)
    return json.loads(lab.server.oh_bros_prepare_dag("stage4", str(lab.repo), "Update files", slices, **kwargs))


def prepare(lab, monkeypatch, slices, **kwargs):
    receipt = prepare_receipt(lab, monkeypatch, slices, **kwargs)
    assert receipt["ok"], receipt
    saved = json.loads((lab.paths.runs_dir / "stage4" / "dag_plan.json").read_bytes())
    plan = PartitionPlan.model_validate(saved["plan"])
    rows = [r for r in lab.db.list_evidence_deliveries("stage4") if r["strategy"] == "S8-B-plan"]
    return receipt, saved, plan, rows


def test_prepare_replay_keeps_original_receipts(lab, monkeypatch):
    slices = [micro("a", 10), micro("b", 20)]
    initial, _, _, rows = prepare(lab, monkeypatch, slices)
    replay, _, _, repeated = prepare(lab, monkeypatch, slices)
    assert initial["slice_task_map"] == replay["slice_task_map"]
    assert len(rows) == 2 and repeated == rows


def test_plan_publication_failure_rolls_back_receipts(lab, monkeypatch):
    original = task_ops.write_text_atomic
    inserted = []

    def fail_plan(path, *args, **kwargs):
        if path.name == "dag_plan.json":
            inserted.extend(lab.db.list_evidence_deliveries("stage4"))
            raise OSError("simulated plan failure")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(task_ops, "write_text_atomic", fail_plan)
    receipt = prepare_receipt(lab, monkeypatch, [micro("a", 10), micro("b", 20)])
    assert not receipt["ok"] and "simulated plan failure" in receipt["error"]
    assert [r["strategy"] for r in inserted] == ["S8-B-plan", "S8-B-plan"]
    assert not lab.db.list_tasks("stage4") and not lab.db.list_evidence_deliveries("stage4")
    assert not (lab.paths.runs_dir / "stage4" / "dag_plan.json").exists()


def test_oversized_coalesced_map_is_optional_in_mcp_receipt():
    payload = dict(ok=True, plan_ref="dag_plan.json", slice_task_map={"a": "task"},
                   coalesced_slices={"a": [f"slice-{n}" for n in range(500)]})
    assert task_ops._json_bytes(payload) > 4096
    fitted = task_ops._fit_prepare_dag_payload(payload)
    assert task_ops._json_bytes(fitted) <= 4096
    assert fitted["_truncated"] and "coalesced_slices" not in fitted
    assert fitted["plan_ref"] == payload["plan_ref"] and fitted["slice_task_map"] == payload["slice_task_map"]
    assert "coalesced_slices" in payload


def test_dag_profile_applies_before_coalescing(lab, monkeypatch):
    a, b, c = micro("a", 10), micro("b", 20), micro("c", 30, "micro-config")
    del a["task_profile"]
    b["task_profile"] = None
    receipt, _, plan, _ = prepare(lab, monkeypatch, [a, b, c], task_profile="micro-doc")
    assert receipt["coalesced_slices"] == {"a": ["a", "b"]}
    assert [s.task_profile for s in plan.stage1_slices] == ["micro-doc", "micro-config"]


def test_coalescing_preserves_stage_zero_dependency(lab, monkeypatch):
    stage = dict(slice_id="contract", goal="Define contract", contract_paths=["contract.md"],
                 acceptance_criteria=[dict(id="contract", text="Check contract", check="echo contract")])
    slices = [dict(micro(sid, 10), depends_on=["contract"]) for sid in ("a", "b")]
    receipt, _, plan, rows = prepare(lab, monkeypatch, slices, contract_stage=stage)
    assert receipt["coalesced_slices"] == {"a": ["a", "b"]} and len(rows) == 2
    assert receipt["waves"] == [["contract"], ["a"]]
    owner, = plan.stage1_slices
    assert owner.depends_on == ["contract"]


def test_prepare_dag_rejects_contract_id_collision_before_coalescing(lab, monkeypatch):
    stage = dict(slice_id="b", goal="Define contract", contract_paths=["contract.md"],
                 acceptance_criteria=[dict(id="contract", text="Check contract", check="echo contract")])
    for enabled in (False, True):
        slices = [micro("a", 10), micro("b", 20)]
        receipt = prepare_receipt(lab, monkeypatch, slices, enabled=enabled, contract_stage=stage)
        assert not receipt["ok"], receipt
        assert receipt["error"] == "duplicate_slice_id: contract stage 'b' collides with Stage 1 slice"
    assert not lab.db.list_tasks("stage4") and not lab.db.list_evidence_deliveries("stage4")


def test_prepare_dag_merges_each_profile_and_records_originals(lab, monkeypatch):
    slices = [micro("a", "225"), micro("b", 275), micro("c", 10, "micro-config"), micro("d", 20, "micro-config")]
    receipt, saved, plan, rows = prepare(lab, monkeypatch, slices)
    groups = {"a": ["a", "b"], "c": ["c", "d"]}
    assert receipt["coalesced_slices"] == saved["coalesced_slices"] == groups
    assert set(receipt["slice_task_map"]) == set(groups)
    assert {s.slice_id: s.estimated_lines for s in plan.stage1_slices} == {"a": 500, "c": 30}
    assert len(rows) == len(slices)
    for module in plan.stage1_slices:
        owner = module.slice_id
        tid = receipt["slice_task_map"][owner]
        brief = json.loads(lab.db.get_task(tid)["brief_json"])
        assert "estimated_lines" not in brief
        originals = [s for s in slices if s["slice_id"] in groups[owner]]
        for key in ("frozen_paths", "write_scope", "acceptance_criteria"):
            expected = [v for s in originals for v in ModuleSlice.model_validate(s).model_dump(mode="json")[key]]
            assert module.model_dump(mode="json")[key] == brief[key] == expected
        for sid in groups[owner]:
            digest = hashlib.sha256(f"{owner}:{sid}".encode()).hexdigest()
            row, = [r for r in rows if r["source_digest"] == digest]
            assert row["task_id"] == tid and row["attempt"] == 0 and row["role"] == "implement"
            assert row["session_key"] == "dag:stage4" and row["transport_confirmed"]
            assert row["delivered_mode"] == "merged"
            assert json.loads(row["metadata_json"]) == {
                "original_slice_id": sid, "owner_slice_id": owner, "coalesced_count": 2,
            }


@pytest.mark.parametrize("case", ["disabled", "omitted", "partial", "oversize", "ineligible", "conflict"])
def test_prepare_dag_keeps_separate_slices(lab, monkeypatch, case):
    a, b = micro("a", 250), micro("b", 250)
    if case in ("omitted", "partial"):
        del b["estimated_lines"]
        if case == "omitted":
            del a["estimated_lines"]
    elif case == "oversize":
        b["estimated_lines"] = 251
    elif case == "ineligible":
        b["write_scope"] = ["files/b.py"]
    elif case == "conflict":
        b["frozen_paths"] = a["write_scope"]
    receipt, saved, plan, rows = prepare(lab, monkeypatch, [a, b], enabled=case != "disabled")
    assert set(receipt["slice_task_map"]) == {"a", "b"}
    assert [s.slice_id for s in plan.stage1_slices] == ["a", "b"]
    assert not receipt.get("coalesced_slices") and not saved.get("coalesced_slices") and not rows


@pytest.mark.parametrize("estimate", [True, 0, -1, 1.5])
def test_estimated_lines_requires_positive_integer(estimate):
    with pytest.raises(ValueError, match="estimated_lines"):
        ModuleSlice.model_validate(micro("a", estimate))
