"""Stage 4 evidence receipts through live task execution and DAG preparation."""

import hashlib
import json

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.adapters.base import AdapterCapabilities
from oh_bros.adapters.claude_code import ClaudeCodeAdapter
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
from oh_bros.contracts import CredentialStatus, TaskBrief, UsageEvent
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
    prefix = prompt.partition("Assignment:")[0].encode()
    assert row["source_digest"] == hashlib.sha256(prefix).hexdigest()
    meta = json.loads(row["metadata_json"])
    assert meta["prefix_bytes"] == len(prefix) and meta["enabled"] is True
    assert meta["round"] and meta["checkpoint"] == 0
    summary = json.loads((directory / "context_summary.json").read_bytes())
    assert all(item["id"] != row["id"] for item in summary["confirmed_manifest"])


def test_prefix_receipt_requires_persisted_final_usage(lab):
    event = UsageEvent(
        lifecycle_id="run", phase_id="implement", run_id="run", task_id="edit", attempt=1, source="worker",
        adapter="codex", session_key="session", event_id="first", counter_scope="turn_delta",
        input_tokens=30, cached_input_tokens=10, output_tokens=5, semantics=CodexAdapter.usage_semantics,
    )
    assert lab.db.record_usage_event_with_watermark(event)
    scope = runner._EvidenceRound(
        lab.db, "run", "edit", 1, 0, TaskBrief(goal="edit"), [], "tree", 0, [],
        session="session", prefix_cache_enabled=True, prefix_sha256="a" * 64, prefix_bytes=10,
    )
    scope.close([event, event.model_copy(update={"event_id": "missing"})])
    assert not lab.db.list_evidence_deliveries("run")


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


def prepare(lab, monkeypatch, slices, enabled=True):
    # The isolated test host can itself be nested under a worktree in CI.
    monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    agent = lab.db.get_agent_record("codex")
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    lab.db.save_agent_record(agent)
    monkeypatch.setattr(lab.server.DiscoveryEngine, "discover", lambda *args, **kwargs: [agent])
    set_rollout(lab, enabled)
    receipt = json.loads(lab.server.oh_bros_prepare_dag("stage4", str(lab.repo), "Update files", slices))
    assert receipt["ok"], receipt
    saved = json.loads((lab.paths.runs_dir / "stage4" / "dag_plan.json").read_bytes())
    plan = PartitionPlan.model_validate(saved["plan"])
    rows = [r for r in lab.db.list_evidence_deliveries("stage4") if r["strategy"] == "S8-B"]
    return receipt, saved, plan, rows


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
