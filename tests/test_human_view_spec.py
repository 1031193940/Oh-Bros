"""Contracts for human projections without dependencies on higher layers in production."""

import hashlib
import json
from decimal import Decimal
from pathlib import Path

import pytest

from oh_bros.storage import human_view as hv
from oh_bros.ui.service import _result_attempt_matches


@pytest.mark.parametrize("value", [
    1, 1.0, " 1 ", "1e0", "1.00", Decimal("1.000"), True, False, None, [], {}, 2,
    1.1, float("inf"), "NaN", "", "oops", "1e90000", "1.00000000000000000001",
])
def test_attempt_parity(value):
    for row in ({"attempt": 1}, {"attempt": "bad"}, {"attempt": 1, "result_json": "broken"}):
        res = {"attempt": value}
        assert hv.result_attempt_matches(row, res) == _result_attempt_matches(row, res)


def test_exact_attempt_and_result_parts():
    row = dict(attempt=1, run_id="r", task_id="t", result_json='{"attempt":1.000000000000000000001}')
    rounded = json.loads(row["result_json"])
    assert rounded == {"attempt": 1.0}
    assert not _result_attempt_matches(row, rounded)
    assert not hv.result_attempt_matches(row, rounded)
    data = dict(observed={"ok": True}, claimed={"text": "hi"}, run_id="r", task_id="t")
    changes = [{"run_id": "other"}, {"task_id": "other"}, {"attempt": True}, {"attempt": 2}, {"attempt": None}]
    invalid = [json.dumps(data | change) for change in changes]
    for raw in [None, "", "broken", "{}", "[]", "1", row["result_json"], *invalid]:
        assert hv.parse_current_result(dict(row, result_json=raw)) == ({}, {}, False)
    for extra in ({}, {"attempt": "1.0", "run_id": ""}):
        result = hv.parse_current_result(dict(row, result_json=json.dumps(data | extra)))
        assert result == (data["observed"], data["claimed"], not extra)
    assert hv.parse_current_result({"result_json": '{"observed":1,"claimed":[]}'} ) == ({}, {}, True)


def test_canonical_ids_and_kinds():
    identity = {"z": "中文", "a": 2}
    digest = hashlib.sha256('{"a":2,"z":"中文"}'.encode()).hexdigest()
    assert hv.canonical_sha256(identity) == digest
    assert hv.compute_view_id(identity) == f"view:{digest[:12]}"
    assert hv.VALID_REF_KINDS == frozenset("FDVTP")
    for k in hv.VALID_REF_KINDS:
        assert hv.derive_display_ref(k, identity) == f"OB-{k}-{digest[:8].upper()}"
    with pytest.raises(ValueError):
        hv.derive_display_ref("X", identity)


def test_real_prefix_collision_and_duplicate_identity():
    items = [("F", {"n": n}) for n in [7335, 13654, 1]] + [("D", {"n": 7335})]
    refs = hv.assign_unique_refs(items)
    assert refs[0][:13] == refs[1][:13] == "OB-F-8E3265B9"
    assert len(set(refs)) == 4
    assert [len(ref) for ref in refs] == [14, 14, 13, 13]
    assert hv.assign_unique_refs(items[::-1]) == refs[::-1]
    assert hv.short_display_ref(refs[0], iter(refs)) == refs[0]
    assert hv.short_display_ref(refs[-1], refs) == "OB-D-8E32"
    assert hv.short_display_ref(refs[-1], refs, min_hex=5) == "OB-D-8E326"
    duplicates = hv.assign_unique_refs(items * 2)
    assert len(set(duplicates)) == 8
    assert all(ref.startswith(base[:13]) and len(ref) > 13 for ref, base in zip(duplicates, refs * 2))


def test_finding_key_normalization():
    finding = dict(severity=" HIGH ", kind=" Bug", location=" x:2 ", detail=" a\n b\t c", criterion_id=" AC1 ")
    normalized = dict(task_id="t", severity="high", kind="bug", location="x:2", detail="a b c",
                      criterion_id="AC1", occurrence_index=0)
    key = hv.derive_finding_key("t", finding)
    assert key == "ob:f:v1:" + hv.canonical_sha256(normalized)
    assert hv.derive_finding_key("t", dict(finding, revision=2, attempt=3)) == key
    assert hv.derive_finding_key("t", dict(finding, finding_key=" keep ")) == "keep"
    assert hv.derive_finding_key("t", finding, occurrence_index=1) != key
    assert hv.derive_finding_key("t2", finding) != key
    assert hv.derive_finding_key("t", dict(finding, criterion_id=None)) != key


def test_local_paths(tmp_path, monkeypatch):
    target = tmp_path / "r 1" / "MISSION.md"
    assert hv.safe_file_uri(target) == target.as_uri()
    for bad in (None, "", "relative", "//host/share", r"\\host\share", "https://example.org"):
        assert hv.safe_file_uri(bad) is None
    assert hv.runs_relative_ref(str(target), tmp_path) == "r 1/MISSION.md"
    assert hv.runs_relative_ref(tmp_path, tmp_path) is None
    assert hv.runs_relative_ref(tmp_path / "runs/../file", tmp_path / "runs") is None
    for uri in ("file:////host", "file://host/path", "file:///a%5Cb", "http://other"):
        monkeypatch.setattr(Path, "as_uri", lambda self: uri)
        assert hv.safe_file_uri(target) is None


def test_markdown_contexts():
    raw = "[Confirm](https://a)  |\r\n````\r<img src=x>\n# fake heading"
    clean = raw.replace("\r\n", "\n").replace("\r", "\n")
    assert hv.render_literal_block(raw) == f"`````text\n{clean}\n`````"
    assert hv.render_literal_block("a\nb", indent="  ") == "  ```text\n  a\n  b\n  ```"
    assert hv.render_inline_code("a``b") == "```a``b```"
    assert hv.render_inline_code("`a ") == "`` `a  ``"
    assert hv.sanitize_inline_text("[a]\r\n<b>") == r"\[a\] \<b\>"


def test_truncate():
    for budget in range(-1, 19):
        text = "中🙂e\u0301abc"
        result = hv.truncate_utf8_bytes(text, budget)
        assert len(result.encode()) <= max(0, budget)
        assert text.startswith(result.removesuffix("…"))
        if 3 <= budget < len(text.encode()):
            assert result.endswith("…")
        if budget >= len(text.encode()):
            assert result == text


def test_overview_review_is_not_apply_ready():
    data = dict(run={"objective": "SECRET"}, tasks=[{"state": "accepted", "digest": "SECRET"}],
                pending_decisions=[], runtime_checkpoint={"state": {
                    "status": "completed_needs_review", "batch_verified": True, "interrupt": None, "error": "SECRET",
                }})
    summary = hv.summarize_run_state(**data)
    assert list(summary) == ["progress", "verification", "pending", "delivery"]
    assert "1/1" in summary["progress"] and "检查已通过" in summary["verification"]
    assert "独立评审" in summary["delivery"] and "暂不可应用" in summary["delivery"]
    brief = hv.build_reader_brief(**data)
    human = hv.format_human_summary(**data, next_step="安排盲审", mission_ref="MISSION.md")
    assert all(value in brief and value in human for value in summary.values())
    assert "SECRET" not in brief + human and len(brief.encode()) <= 500
    assert "下一步：安排盲审" in human and "MISSION.md" in human
    assert len(hv.build_reader_brief(**data, max_bytes=35).encode()) <= 35


@pytest.mark.parametrize("reason,label", [
    ("same_cause_halt", "暂停"), ("merge_conflict", "合并冲突"), ("apply_confirmation_required", "确认应用"),
])
def test_overview_interrupts(reason, label):
    data = dict(run={}, tasks=[], pending_decisions=[{"reason": reason, "detail": "SECRET"}],
                runtime_checkpoint={"state": {"batch_verified": True, "interrupt": {"reason": reason}}})
    brief = hv.build_reader_brief(**data)
    assert label in brief and "已通过" not in brief and "SECRET" not in brief and reason not in brief


def test_overview_halt_and_applied():
    data = dict(run={"run_id": "r"}, tasks=[], pending_decisions=[],
                runtime_checkpoint={"status": "completed_ready_for_apply", "batch_verified": True})
    assert "已就绪" in hv.build_reader_brief(**data)
    halted = hv.build_reader_brief(**data, review_convergence={"should_halt": True, "trigger": "SECRET"})
    assert "暂停" in halted and "已就绪" not in halted and "SECRET" not in halted
    data["runtime_checkpoint"]["run_id"] = "other"
    assert "已就绪" not in hv.build_reader_brief(**data)
    data["run"]["applied_state"] = "applied"
    assert "已应用" in hv.build_reader_brief(**data)


@pytest.mark.parametrize("state,label", [
    ("applying", "正在应用"), ("rolling_back", "正在回滚"), ("rolled_back", "已回滚"),
    ("branch_ready", "集成分支"), ("patch_exported", "导出补丁"),
])
def test_delivery_labels(state, label):
    summary = hv.summarize_run_state(run={"applied_state": state}, tasks=[], pending_decisions=[])
    assert label in summary["delivery"]


def test_waiting_task_blocks_ready():
    summary = hv.summarize_run_state(
        run={"status": "completed_ready_for_apply", "batch_verified": True},
        tasks=[{"state": "needs_decision"}], pending_decisions=[],
    )
    assert "1 项" in summary["pending"] and "暂不可应用" in summary["delivery"]


def test_explicit_integration_verified_and_delivery_ready():
    base = dict(
        run={}, tasks=[], pending_decisions=[],
        runtime_checkpoint={"state": {"status": "completed_needs_review", "batch_verified": True}},
    )
    assert "检查已通过" not in hv.summarize_run_state(
        **base, integration_verified=False, delivery_ready=True
    )["verification"]
    assert "已就绪" in hv.summarize_run_state(
        **base, integration_verified=True, delivery_ready=True
    )["delivery"]
    ready = dict(
        run={}, tasks=[], pending_decisions=[],
        runtime_checkpoint={"state": {"status": "completed_ready_for_apply", "batch_verified": True}},
    )
    assert "暂不可应用" in hv.summarize_run_state(
        **ready, integration_verified=True, delivery_ready=False
    )["delivery"]
    brief = hv.build_reader_brief(**ready, integration_verified=True, delivery_ready=False)
    human = hv.format_human_summary(**ready, integration_verified=True, delivery_ready=False)
    assert "已就绪" not in brief and "已就绪" not in human

    # Explicit integration_verified=True with delivery_ready=None must fail closed to 暂不可应用.
    partial_summary = hv.summarize_run_state(**ready, integration_verified=True, delivery_ready=None)
    assert partial_summary["verification"] == "批量检查已通过"
    assert "暂不可应用" in partial_summary["delivery"]
    assert "已就绪" not in partial_summary["delivery"]
    partial_brief = hv.build_reader_brief(**ready, integration_verified=True, delivery_ready=None)
    partial_human = hv.format_human_summary(**ready, integration_verified=True, delivery_ready=None)
    assert "暂不可应用" in partial_brief and "已就绪" not in partial_brief
    assert "暂不可应用" in partial_human and "已就绪" not in partial_human

    # Explicit delivery_ready=True with integration_verified=None must NOT fall back to checkpoint batch_verified.
    for status_name in ("completed_needs_review", "completed_ready_for_apply"):
        for run_row in ({}, {"integration_branch": "oh-bros/int"}):
            partial_deliv = dict(
                run=run_row, tasks=[], pending_decisions=[],
                runtime_checkpoint={"state": {"status": status_name, "batch_verified": True}},
            )
            sum_deliv = hv.summarize_run_state(**partial_deliv, integration_verified=None, delivery_ready=True)
            assert sum_deliv["verification"] == "尚未确认检查通过"
            assert "批量检查已通过" not in sum_deliv["verification"]
            assert "暂不可应用" in sum_deliv["delivery"]
            assert "已就绪" not in sum_deliv["delivery"]
            brief_deliv = hv.build_reader_brief(**partial_deliv, integration_verified=None, delivery_ready=True)
            human_deliv = hv.format_human_summary(**partial_deliv, integration_verified=None, delivery_ready=True)
            assert "已就绪" not in brief_deliv and "批量检查已通过" not in brief_deliv
            assert "已就绪" not in human_deliv and "批量检查已通过" not in human_deliv

    # Pure legacy call (both None) preserves legacy ready inference.
    legacy_summary = hv.summarize_run_state(**ready)
    assert "已就绪，等待应用" in legacy_summary["delivery"]


@pytest.mark.parametrize("applied_state,label", [("applied", "已应用"), ("applying", "正在应用")])
def test_applied_suppresses_stale_apply_interrupt_and_halt(applied_state, label):
    state = {
        "status": "interrupted_one_way_door",
        "interrupt": {"reason": "apply_confirmation_required"},
        "batch_verified": True,
    }
    summary = hv.summarize_run_state(
        run={"applied_state": applied_state},
        tasks=[],
        pending_decisions=[],
        review_convergence={"should_halt": True},
        runtime_checkpoint={"state": state},
        integration_verified=False,
    )
    assert label in summary["delivery"]
    assert "确认应用" not in summary["pending"]
    assert "评审未收敛" not in summary["pending"]
    assert "运行中断" not in summary["pending"]
    assert "检查已通过" not in summary["verification"]


def test_applied_keeps_merge_conflict_and_same_cause_halt():
    summary = hv.summarize_run_state(
        run={"applied_state": "applied"},
        tasks=[],
        pending_decisions=[{"reason": "merge_conflict"}],
    )
    assert "合并冲突" in summary["pending"] and "已应用" in summary["delivery"]
    repeated = hv.summarize_run_state(
        run={"applied_state": "applied"},
        tasks=[],
        pending_decisions=[{"reason": "same_cause_halt"}],
    )
    assert "暂停" in repeated["pending"] and "已应用" in repeated["delivery"]


def test_run_status_applied_overrides_stale_applied_state():
    summary = hv.summarize_run_state(
        run={"status": "applied", "applied_state": "branch_ready"},
        tasks=[],
        pending_decisions=[],
        review_convergence={"should_halt": True},
        runtime_checkpoint={"state": {"interrupt": {"reason": "apply_confirmation_required"}}},
    )
    assert "已应用" in summary["delivery"]
    assert "集成分支" not in summary["delivery"]
