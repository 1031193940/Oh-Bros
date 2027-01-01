"""Phase 4 verification: cross-run stable experiment keys, S8-B-plan isolation,
bidirectional ExpectedDispatch reconciliation, and four-arm paired non-inferiority evaluator.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from oh_bros.audit import compute_evidence_delivery_savings, reconcile_expected_dispatches
from oh_bros.bench import (
    CODE_INDEXING_ARMS,
    CODE_INDEXING_ARM_DESCRIPTIONS,
    evaluate_code_indexing_paired_experiment,
    map_bench_stratum_to_audit,
)
from oh_bros.contracts import AdapterUsageSemantics, UsageEvent
from oh_bros.storage.dispatch_journal import append_dispatch_event
from oh_bros.storage.sqlite_ledger import Ledger


def _record_worker_usage(
    ledger: Ledger,
    *,
    run_id: str,
    task_id: str,
    attempt: int,
    event_id: str,
    input_tokens: int,
    cached_input_tokens: int = 0,
    output_tokens: int = 100,
    completeness: str = "complete",
    counter_stream: str = "codex_usage",
) -> int:
    ev = UsageEvent(
        lifecycle_id=f"lc-{run_id}",
        run_id=run_id,
        task_id=task_id,
        attempt=attempt,
        source="worker",
        adapter="codex",
        phase_id="implement",
        session_key=f"sess-{run_id}-{task_id}",
        counter_epoch=1,
        counter_stream=counter_stream,
        counter_scope="turn_delta",
        event_id=event_id,
        completeness=completeness,  # type: ignore[arg-type]
        input_tokens=input_tokens,
        cached_input_tokens=cached_input_tokens,
        output_tokens=output_tokens,
        semantics=AdapterUsageSemantics(
            input_includes_cache_read=True,
            input_includes_cache_write=True,
            output_includes_reasoning=True,
        ),
    )
    ledger.record_usage_event_with_watermark(ev)
    return int(ledger.list_usage_events(run_id)[-1]["id"])


def test_cross_run_stable_experiment_key_pairs_distinct_task_ids_and_excludes_s8b_plan(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.sqlite")

    # Baseline run has distinct global task IDs `t-base-1` and `t-base-2`.
    b1 = _record_worker_usage(ledger, run_id="run-base", task_id="t-base-1", attempt=1, event_id="b1", input_tokens=1000)
    b2 = _record_worker_usage(ledger, run_id="run-base", task_id="t-base-2", attempt=1, event_id="b2", input_tokens=1000)

    # Candidate run coalesced both logical slices into one distinct task ID `t-cand-merged`,
    # AND also emitted attempt=0 `S8-B-plan` planning rows that MUST NOT pollute the execution denominator.
    c1 = _record_worker_usage(ledger, run_id="run-cand", task_id="t-cand-merged", attempt=1, event_id="c1", input_tokens=1100)

    # Planning rows (attempt=0, strategy='S8-B-plan') + legacy attempt=0 S8-B planning row.
    ledger.record_evidence_delivery(
        run_id="run-cand", task_id="t-cand-merged", attempt=0, role="implement",
        session_key="dag:run-cand", strategy="S8-B-plan", delivered_mode="merged",
        source_digest="plan-digest-1", transport_confirmed=True,
        metadata={"original_slice_id": "slice-a", "owner_slice_id": "slice-a"},
    )
    ledger.record_evidence_delivery(
        run_id="run-cand", task_id="t-cand-merged", attempt=0, role="implement",
        session_key="dag:run-cand", strategy="S8-B", delivered_mode="merged",
        source_digest="plan-digest-legacy", transport_confirmed=True,
        metadata={"original_slice_id": "slice-b", "owner_slice_id": "slice-a"},
    )

    # Execution receipts paired via stable experiment key (pair_id, delivery_unit_id, logical_slice_id, attempt).
    for slice_id, base_tid, base_ev in (("slice-a", "t-base-1", b1), ("slice-b", "t-base-2", b2)):
        ledger.record_evidence_delivery(
            run_id="run-base", task_id=base_tid, attempt=1, role="implement",
            session_key=f"sess-run-base-{base_tid}", counter_epoch=1, usage_event_id=base_ev,
            strategy="S8-B", delivered_mode="full", source_digest=f"src-{slice_id}",
            transport_confirmed=True,
            metadata={
                "pair_id": "pair-x1",
                "delivery_unit_id": "du-42",
                "logical_slice_id": slice_id,
                "proof_digest": "proof-abc",
            },
        )
        ledger.record_evidence_delivery(
            run_id="run-cand", task_id="t-cand-merged", attempt=1, role="implement",
            session_key="sess-run-cand-t-cand-merged", counter_epoch=1, usage_event_id=c1,
            strategy="S8-B", delivered_mode="merged", source_digest=f"src-{slice_id}",
            transport_confirmed=True,
            metadata={
                "pair_id": "pair-x1",
                "delivery_unit_id": "du-42",
                "logical_slice_id": slice_id,
                "proof_digest": "proof-abc",
            },
        )

    savings = compute_evidence_delivery_savings(ledger, baseline_run_id="run-base", candidate_run_id="run-cand")
    # Baseline total: 2 * (1000 + 100) = 2200; Candidate total: 1100 + 100 = 1200 -> saved = 1000.
    assert savings["s8_b_total"] == 1000
    assert savings["s8_b_net"] == 1000
    assert savings["total_tokens_saved"] == 1000

    # Also verify S8-A pairing works across distinct run task_ids via stable experiment key.
    ledger2 = Ledger(tmp_path / "ledger_s8a.sqlite")
    ev_b = _record_worker_usage(ledger2, run_id="r-b", task_id="t-b-99", attempt=1, event_id="eb1", input_tokens=1000, cached_input_tokens=0)
    ev_c = _record_worker_usage(ledger2, run_id="r-c", task_id="t-c-77", attempt=1, event_id="ec1", input_tokens=700, cached_input_tokens=0)
    for run_id, tid, ev_id, mode in (("r-b", "t-b-99", ev_b, "duplicate"), ("r-c", "t-c-77", ev_c, "omitted")):
        ledger2.record_evidence_delivery(
            run_id=run_id, task_id=tid, attempt=1, role="implement",
            session_key=f"sess-{run_id}-{tid}", counter_epoch=1, usage_event_id=ev_id,
            strategy="S8-A", delivered_mode=mode, source_digest="sha-file-1",
            rel_path="src/mod.py", start_line=1, end_line=40,
            token_span_start=100, token_span_end=400, transport_confirmed=True,
            metadata={"pair_id": "p-a1", "delivery_unit_id": "du-7", "logical_slice_id": "slice-main"},
        )
    s8a = compute_evidence_delivery_savings(ledger2, baseline_run_id="r-b", candidate_run_id="r-c")
    assert s8a["s8_a_first_input"] == 300
    assert s8a["total_tokens_saved"] == 300


def test_reconcile_expected_dispatches_bidirectional_and_pre_dispatch_abort(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "reconcile.sqlite")
    run_dir = tmp_path / "runs" / "r1"
    run_dir.mkdir(parents=True)

    # Dispatch 1: intent -> sent + complete usage -> reconciled!
    append_dispatch_event(
        run_dir, dispatch_id="d1", run_id="r1", task_id="t1", attempt=1,
        round_id=1, transport="cli", phase_id="implement", state="intent",
    )
    append_dispatch_event(
        run_dir, dispatch_id="d1", run_id="r1", task_id="t1", attempt=1,
        round_id=1, transport="cli", phase_id="implement", state="sent",
    )
    _record_worker_usage(ledger, run_id="r1", task_id="t1", attempt=1, event_id="u1", input_tokens=500)

    # Dispatch 2: intent -> proven pre_dispatch_abort -> excluded from sent denominator!
    append_dispatch_event(
        run_dir, dispatch_id="d2", run_id="r1", task_id="t2", attempt=1,
        round_id=1, transport="native", phase_id="implement", state="intent",
    )
    append_dispatch_event(
        run_dir, dispatch_id="d2", run_id="r1", task_id="t2", attempt=1,
        round_id=1, transport="native", phase_id="implement", state="pre_dispatch_abort",
        reason="ack_rejected_before_send",
    )

    ok_res = reconcile_expected_dispatches(ledger, run_dir, "r1")
    assert ok_res["certifiable"] is True
    assert ok_res["expected_sent_count"] == 1
    assert ok_res["aborted_pre_dispatch_count"] == 1
    assert ok_res["missing_usage"] == []
    assert ok_res["unlogged_usage"] == []

    # Unlogged usage (usage without sent dispatch) fails closed.
    _record_worker_usage(ledger, run_id="r1", task_id="t-ghost", attempt=1, event_id="u-ghost", input_tokens=200)
    ghost_res = reconcile_expected_dispatches(ledger, run_dir, "r1")
    assert ghost_res["certifiable"] is False
    assert ("t-ghost", 1) in ghost_res["unlogged_usage"]

    # Sent dispatch without usage + partial usage + unknown dispatch all fail closed.
    run_dir2 = tmp_path / "runs" / "r2"
    run_dir2.mkdir(parents=True)
    append_dispatch_event(
        run_dir2, dispatch_id="d-sent-no-usage", run_id="r2", task_id="t-miss", attempt=1,
        round_id=1, transport="acp", phase_id="implement", state="sent",
    )
    append_dispatch_event(
        run_dir2, dispatch_id="d-unk", run_id="r2", task_id="t-unk", attempt=1,
        round_id=1, transport="native", phase_id="implement", state="unknown",
    )
    _record_worker_usage(
        ledger, run_id="r2", task_id="t-part", attempt=1, event_id="u-part",
        input_tokens=400, completeness="partial",
    )
    bad_res = reconcile_expected_dispatches(ledger, run_dir2, "r2")
    assert bad_res["certifiable"] is False
    assert ("t-miss", 1) in bad_res["missing_usage"]
    assert bad_res["partial_usage_ids"]
    assert any("unknown_dispatch" in e for e in bad_res["errors"])


def test_code_indexing_arms_and_stratum_mapping() -> None:
    assert tuple(CODE_INDEXING_ARMS) == ("I0", "Is", "I1", "I2")
    assert set(CODE_INDEXING_ARM_DESCRIPTIONS) == set(CODE_INDEXING_ARMS)
    for arm, cfg in CODE_INDEXING_ARMS.items():
        assert cfg["usage_v2"] is True, arm
        assert cfg["micro_coalescing"] is False, arm
    assert CODE_INDEXING_ARMS["I0"]["context_pack_v5"] is False
    assert CODE_INDEXING_ARMS["Is"] == {
        "usage_v2": True, "context_pack_v5": True, "code_index": False, "prefix_cache": False, "micro_coalescing": False,
    }
    assert CODE_INDEXING_ARMS["I1"]["code_index"] is True and CODE_INDEXING_ARMS["I1"]["prefix_cache"] is False
    assert CODE_INDEXING_ARMS["I2"]["prefix_cache"] is True

    assert map_bench_stratum_to_audit("cold") == "cold"
    assert map_bench_stratum_to_audit("warm") == "hot"
    with pytest.raises(ValueError):
        map_bench_stratum_to_audit("lukewarm")


def _make_pair(
    idx: int,
    *,
    stratum: str = "warm",
    base_t: float = 10000.0,
    cand_t: float = 8000.0,
    base_n: float = 8000.0,
    cand_n: float = 6000.0,
    base_w: float = 20.0,
    cand_w: float = 15.0,
    base_pass: bool = True,
    cand_pass: bool = True,
    cand_extra: dict[str, object] | None = None,
) -> dict[str, object]:
    cand: dict[str, object] = {
        "total_tokens": cand_t,
        "net_tokens": cand_n,
        "wall_s": cand_w,
        "passed": cand_pass,
        "usage_complete": True,
        "partial_usage": False,
        "dispatch_reconciled": True,
    }
    if cand_extra:
        cand.update(cand_extra)
    return {
        "pair_id": f"p-{idx:03d}",
        "delivery_unit_id": f"du-{idx:03d}",
        "stratum": stratum,
        "baseline": {
            "total_tokens": base_t,
            "net_tokens": base_n,
            "wall_s": base_w,
            "passed": base_pass,
            "usage_complete": True,
            "partial_usage": False,
            "dispatch_reconciled": True,
        },
        "candidate": cand,
    }


def test_paired_non_inferiority_evaluator_passes_clear_win_and_maps_strata() -> None:
    # 200 warm pairs where I2 saves 20% T, 25% N, 25% W with 0 regressions (n11=190, n10=10, n01=0)
    pairs = [
        _make_pair(i, stratum="warm", base_pass=(i >= 10), cand_pass=True)
        for i in range(200)
    ]
    res = evaluate_code_indexing_paired_experiment(pairs, comparison="I0->I2", bootstrap_samples=400, min_pairs=20)
    assert res["ok"] is True
    assert res["verdict"] == "pass"
    assert res["strata_audit_map"] == {"warm": "hot"}
    assert res["metrics"]["total_tokens"]["upper_ci_bonferroni"] <= 0.95
    assert res["metrics"]["net_tokens"]["upper_ci_bonferroni"] <= 0.95
    assert res["metrics"]["wall_s"]["upper_ci_bonferroni"] <= 0.95
    assert res["quality"]["n10"] == 10 and res["quality"]["n01"] == 0
    assert res["quality"]["newcombe_lower"] >= -0.02


def test_paired_non_inferiority_evaluator_enforces_cold_ceiling_red_lines_and_inconclusive() -> None:
    # Cold stratum allows wall_s <= 1.10 for Is->I1, rejects > 1.10.
    cold_ok = [_make_pair(i, stratum="cold", cand_t=10000.0, cand_n=8000.0, cand_w=21.5) for i in range(200)]
    res_cold = evaluate_code_indexing_paired_experiment(
        cold_ok, comparison="Is->I1", bootstrap_samples=300, quality_non_inferiority_margin=-0.05,
    )
    assert res_cold["verdict"] == "pass"
    assert res_cold["strata_audit_map"] == {"cold": "cold"}

    # Quality regression fails McNemar + Newcombe.
    regressed = [_make_pair(i, stratum="warm", base_pass=True, cand_pass=(i >= 12)) for i in range(100)]
    res_reg = evaluate_code_indexing_paired_experiment(regressed, comparison="I0->I2", bootstrap_samples=300)
    assert res_reg["verdict"] == "fail"
    assert any("quality_mcnemar_regression" in f for f in res_reg["gate_failures"])

    # Hard red-line (false_omission) fails immediately even with partial usage.
    red = [_make_pair(0, cand_extra={"false_omission": True, "partial_usage": True})]
    res_red = evaluate_code_indexing_paired_experiment(red, comparison="I0->I2", bootstrap_samples=100)
    assert res_red["verdict"] == "fail"
    assert "p-000:false_omission" in res_red["red_line_failures"]

    # Partial usage (e.g. acp_cached_tokens_missing) or missing dispatch reconciliation -> inconclusive.
    inc_partial = [_make_pair(i, cand_extra={"partial_usage": (i == 0)}) for i in range(10)]
    res_inc1 = evaluate_code_indexing_paired_experiment(inc_partial, comparison="I0->I2", bootstrap_samples=100)
    assert res_inc1["verdict"] == "inconclusive"
    assert any("incomplete_or_partial_usage" in r for r in res_inc1["inconclusive_reasons"])

    inc_disp = [_make_pair(i, cand_extra={"dispatch_reconciled": (i != 0)}) for i in range(10)]
    res_inc2 = evaluate_code_indexing_paired_experiment(inc_disp, comparison="I0->I2", bootstrap_samples=100)
    assert res_inc2["verdict"] == "inconclusive"
    assert any("dispatch_not_reconciled" in r for r in res_inc2["inconclusive_reasons"])
