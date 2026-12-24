"""P1-B1 review attribution and persistent replay/self-check evidence."""

import json
import sqlite3

import pytest

from oh_bros.contracts import ClaimedReport, ParsedFinding, ReviewReplayReceipt, SelfCheckReceipt, TaskBrief, TaskRole
from oh_bros.quality.blind_review import build_blind_review_pack, render_blind_pack_for_prompt
from oh_bros.quality.report_parser import parse_claimed_report, render_worker_prompt
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION, Ledger


def test_review_templates_separate_coverage_and_findings(tmp_path):
    ledger = Ledger(tmp_path / "ledger.db")
    ledger.ensure_run("review", str(tmp_path))
    pack = build_blind_review_pack("review", ledger=ledger)
    brief = TaskBrief(goal="inspect", role=TaskRole.VERIFY_REVIEW, review_target="integration")
    worker = render_worker_prompt(brief, task_id="t", attempt=1, workspace_dir=".")
    for text in (pack.pack_path.read_text(encoding="utf-8"), render_blind_pack_for_prompt(pack.pack_path), worker):
        assert "outside Findings" in text and "criterion: AC-NNNN" in text and "inspected path" in text
        assert "- [high][bug] src/x.py:42 — criterion_id=AC-0001 evidence" in text
        assert '"criterion_id":"AC-0001"' in text
        assert "one ID per finding" in text and "unmapped" in text


def test_markdown_uses_only_finding_markers_preserving_evidence():
    report = parse_claimed_report(
        "## Summary\ncriterion: AC-0099 inspected src/x.py:42\nVerdict: fail\n## Findings\n"
        "- [high][bug] src/x.py:42 — criterion_id=AC-0001 evidence\n  continued\n"
        "```md\n- [high][bug] src/x.py:1 — criterion_id=AC-0002 fake\n```\n"
        "- [medium][gate] src/AC-0003/foo.py:5 — see src/criterion_id=AC-0004/foo.py\n"
        "  ~~~\n  criterion_id=AC-0005\n  ~~~\n"
        "- [low][bug] src/y.py:1 — `criterion_id=DOC/1` evidence"
    )
    assert report.parse_mode == "markdown" and not report.criterion_parse_anomalies
    assert [item.criterion_id for item in report.findings] == ["AC-0001", None, "DOC/1"]
    assert report.findings[0] == ParsedFinding(
        severity="high", kind="bug", location="src/x.py:42",
        detail="criterion_id=AC-0001 evidence continued", criterion_id="AC-0001",
    )
    assert report.findings[1].location == "src/AC-0003/foo.py:5"


def test_json_uses_explicit_field_and_keeps_detail():
    detail = "evidence\n```\ncriterion_id=AC-0003\n```"
    finding = dict(severity="high", kind="bug", location="src/x.py:42", detail=detail, criterion_id="AC-0001")
    report = parse_claimed_report(json.dumps({"verdict": "fail", "findings": [finding, {"detail": detail}]}))
    assert report.parse_mode == "json" and not report.criterion_parse_anomalies
    assert report.findings == [ParsedFinding(**finding), ParsedFinding(detail=detail)]


@pytest.mark.parametrize("bad", ["", "../other", "src/AC-0001/foo.py", "src/x.py:42", "AC-1,AC-2", "x" * 129])
def test_malformed_and_path_ids_do_not_discard_findings(bad):
    for raw in (
        f"## Findings\n- [high][bug] x.py:4 — evidence criterion_id={bad}",
        json.dumps({"status": "done", "findings": [{"criterion_id": bad, "detail": "evidence"}]}),
    ):
        report = parse_claimed_report(raw)
        finding, = report.findings
        assert finding.criterion_id is None and "evidence" in finding.detail
        assert len(report.criterion_parse_anomalies) == 1


@pytest.mark.parametrize("raw", [
    "## Findings\n- criterion_id=AC-0001 evidence\n  criterion_id=AC-0002",
    "## Findings\n- criterion_id=AC-0001:AC-0002 evidence",
    '{"status":"done","findings":[{"criterion_id":"AC-0001","criterion_id":"AC-0002"}]}',
    '{"status":"done","findings":[{"criterion_id":["AC-0001","AC-0002"]}]}',
])
def test_ambiguous_criterion_never_selects_one(raw):
    report = parse_claimed_report(raw)
    assert report.findings[0].criterion_id is None and report.criterion_parse_anomalies


def test_legacy_findings_and_receipts():
    assert ClaimedReport().criterion_parse_anomalies == []
    for raw in ('{"status":"done","findings":["old"]}', "## Findings\n- old"):
        report = parse_claimed_report(raw)
        assert report.findings == [ParsedFinding(detail="old")]
        assert report.findings[0].criterion_id is None and not report.criterion_parse_anomalies
    old = ReviewReplayReceipt(criterion_id="gate", cmd="check", verdict="inconclusive", excerpt="timeout")
    assert old.cmd == "check" and old.excerpt == "timeout" and old.passed is None
    fields = dict(source="integration", criterion_id="AC-1", logical_id="l", execution_id="e",
                  binding_sha256="a" * 64, verdict="contradicted", passed=True, exit_code=0,
                  evidence_digest="b" * 64, detail="observed")
    receipt = ReviewReplayReceipt.model_validate(fields)
    assert receipt.model_dump(include=set(fields)) == fields


def test_mixed_findings_keep_attribution_local():
    report = parse_claimed_report(
        "## Findings\n- criterion_id=task:gate actual failure\n- criterion_id=unmapped missing coverage\n"
        "- criterion_id=../invalid bad marker\n- criterion_id=AC-0002 another failure"
    )
    assert [finding.criterion_id for finding in report.findings] == ["task:gate", None, None, "AC-0002"]
    assert report.criterion_parse_anomalies == ["finding 3: malformed criterion_id"]


def test_selfcheck_history_survives_reopen_and_is_scoped(tmp_path):
    ledger = Ledger(tmp_path / "ledger.db")
    assert SCHEMA_VERSION == 7
    with ledger._tx() as conn:
        for table in ("selfcheck_receipts", "review_replay_cursors"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
    assert ledger.get_latest_selfcheck_receipt("t", 1) is None
    first = SelfCheckReceipt(
        task_id="t", attempt=1, seq=1, fence="fence-1", input_digest="a" * 64, binding_sha256="b" * 64,
        candidate_fingerprint="c" * 64, summary_json='{"passed":false}', checks_json='[{"id":"unit"}]',
        preexisting_failures=["old"], newly_failed_cases=["new"], overlay_errors=["error"], hidden_added_files=["x"],
        unrestored_artifacts=["artifact"], tamper=True, red_case_ids=["red"], base_patch_replayed=True,
        kind="behavioral", log_ref="logs/check",
    )
    second = first.model_copy(update={"seq": 2})
    for receipt in [second, first, first.model_copy(update={"attempt": 2}), first.model_copy(update={"task_id": "u"})]:
        ledger.record_selfcheck_receipt(receipt)
    with pytest.raises(sqlite3.IntegrityError):
        ledger.record_selfcheck_receipt(second.model_copy(update={"tamper": False}))
    reopened = Ledger(ledger.db_path)
    assert reopened.get_latest_selfcheck_receipt("t", 1) == second
    assert reopened.list_selfcheck_receipts("t", 1) == [first, second]
    assert len(reopened.list_selfcheck_receipts("t")) == 3


def test_cursor_preserves_order_and_batch_remainder(tmp_path):
    ledger = Ledger(tmp_path / "ledger.db")
    ids = [f"AC-{i:04}" for i in range(1, 13)]
    binding = "e" * 64
    assert ledger.get_review_replay_cursor("t", 1) is None
    ledger.save_review_replay_cursor("t", 1, binding, ids, [])
    ledger.save_review_replay_cursor("t", 2, "f" * 64, ids, [])
    for offset in (5, 10, 12):
        ledger.save_review_replay_cursor("t", 1, binding, pending=ids[offset:], completed=ids[:offset])
        ledger = Ledger(ledger.db_path)
        checkpoint = ledger.get_review_replay_cursor("t", 1)
        assert checkpoint["binding_sha256"] == binding
        assert checkpoint["pending"] == ids[offset:] and checkpoint["completed"] == ids[:offset]
        assert ledger.get_review_replay_cursor("t", 2)["pending"] == ids
        assert ledger.get_review_replay_cursor("other", 1) is None
