"""M4 Wave 1B: Kimi usage telemetry and baseline cache-hit propagation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.adapters.kimi_code import KimiCodeAdapter, _extract_kimi_usage
from oh_bros.contracts import AcceptanceCriterion, VerificationCheckResult
from oh_bros.quality import baseline, verifier
from oh_bros.quality.verifier import VerificationSummary
from oh_bros.runner import _extract_round_usage
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import ProjectContract


def _ac(cid: str, check: str = "pytest -q") -> AcceptanceCriterion:
    return AcceptanceCriterion(id=cid, text=cid, check=check, mode="must_pass")


def _parse(payload: dict[str, Any]) -> NormalizedEvent:
    event = KimiCodeAdapter().parse_event_line(json.dumps(payload))
    assert isinstance(event, NormalizedEvent)
    return event


@pytest.mark.parametrize(("payload", "expected"), [
    (
        {"role": "assistant", "content": "done", "cost_usd": 0.0125, "usage": {
            "prompt_tokens": 100, "completion_tokens": 20,
            "prompt_tokens_details": {"cached_tokens": 40},
            "completion_tokens_details": {"reasoning_tokens": 5},
        }},
        (100, 40, 20, 5, 0.0125),
    ),
    (
        {"role": "assistant", "content": "ok", "message": {"usage": {
            "input_tokens": 100, "cache_read_input_tokens": 30,
            "cache_creation_input_tokens": 10, "output_tokens": 20,
            "reasoning_output_tokens": 7, "total_cost_usd": 0.5,
        }}},
        (140, 30, 20, 7, 0.5),
    ),
    (
        {"role": "assistant", "content": "x", "token_usage": {
            "prompt_tokens": 11, "completion_tokens": 4, "cached_tokens": 6,
        }},
        (11, 6, 4, None, None),
    ),
    (
        {"role": "assistant", "content": "x", "metrics": {"prompt_tokens": 8, "completion_tokens": 2}},
        (8, None, 2, None, None),
    ),
])
def test_kimi_usage_field_families(payload: dict[str, Any], expected: tuple[Any, ...]) -> None:
    event = _parse(payload)
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens,
            event.reasoning_output_tokens) == expected[:4]
    if expected[4] is None:
        assert event.cost_usd is None
    else:
        assert event.cost_usd == pytest.approx(expected[4])


@pytest.mark.parametrize(("payload", "kind", "sid", "tokens"), [
    (
        {"role": "meta", "type": "session.resume_hint", "session_id": "kimi-1",
         "stats": {"usage": {"prompt_tokens": 13, "completion_tokens": 2}}, "total_cost_usd": 0.25},
        "final", "kimi-1", (13, None, 2, None, 0.25),
    ),
    (
        {"role": "meta", "type": "summary", "meta": {"usage": {
            "input_tokens": 7, "cache_read_input_tokens": 3, "output_tokens": 2,
        }}},
        "other", None, (10, 3, 2, None, None),
    ),
])
def test_kimi_meta_usage_frames(
    payload: dict[str, Any], kind: str, sid: str | None, tokens: tuple[Any, ...],
) -> None:
    event = _parse(payload)
    assert (event.kind, event.session_id) == (kind, sid)
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens,
            event.reasoning_output_tokens) == tokens[:4]
    assert event.cost_usd == (None if tokens[4] is None else pytest.approx(tokens[4]))


def test_kimi_openai_responses_cached_tokens_are_not_double_counted() -> None:
    top_level = _parse({
        "role": "assistant", "content": "x",
        "usage": {"input_tokens": 100, "cached_input_tokens": 40, "output_tokens": 5},
    })
    nested = _parse({
        "role": "assistant", "content": "x",
        "usage": {"input_tokens": 100, "input_tokens_details": {"cached_tokens": 40},
                  "output_tokens": 5},
    })
    for event in (top_level, nested):
        assert (event.input_tokens, event.cached_input_tokens, event.output_tokens) == (100, 40, 5)

    # Anthropic's input_tokens stays exclusive of cache reads/writes, so those are still added.
    anthropic = _parse({
        "role": "assistant", "content": "x",
        "usage": {"input_tokens": 100, "cache_read_input_tokens": 30,
                  "cache_creation_input_tokens": 10, "output_tokens": 5},
    })
    assert (anthropic.input_tokens, anthropic.cached_input_tokens) == (140, 30)


def test_kimi_tool_frame_forwards_usage_to_tool_end() -> None:
    event = _parse({
        "role": "tool", "tool_call_id": "call-9", "content": "result",
        "usage": {"input_tokens": 10, "cached_input_tokens": 3, "output_tokens": 2},
    })
    assert (event.kind, event.call_id, event.text) == ("tool_end", "call-9", "result")
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens) == (10, 3, 2)


def test_kimi_top_level_result_usage_frame_is_parsed() -> None:
    event = _parse({
        "type": "result", "total_cost_usd": 0.3,
        "usage": {"prompt_tokens": 9, "completion_tokens": 5,
                  "prompt_tokens_details": {"cached_tokens": 2},
                  "completion_tokens_details": {"reasoning_tokens": 1}},
    })
    assert event.kind == "other"
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens,
            event.reasoning_output_tokens) == (9, 2, 5, 1)
    assert event.cost_usd == pytest.approx(0.3)


@pytest.mark.parametrize(("content", "expect_message"), [("calling tools", True), (None, False)])
def test_kimi_tool_call_usage_attached_once_per_frame(content: str | None, expect_message: bool) -> None:
    payload: dict[str, Any] = {
        "role": "assistant",
        "usage": {"prompt_tokens": 50, "completion_tokens": 9,
                  "prompt_tokens_details": {"cached_tokens": 20}},
        "tool_calls": [
            {"id": "c1", "function": {"name": "Read", "arguments": "{}"}},
            {"id": "c2", "function": {"name": "Grep", "arguments": "{}"}},
        ],
    }
    if content is not None:
        payload["content"] = content
    events = KimiCodeAdapter().parse_event_line(json.dumps(payload))
    assert isinstance(events, list)
    assert len(events) == (3 if expect_message else 2)
    assert (events[0].kind == "message") is expect_message
    assert (events[0].input_tokens, events[0].cached_input_tokens, events[0].output_tokens) == (50, 20, 9)
    assert all(event.input_tokens is None for event in events[1:])
    # The runner aggregates normalized events: exactly one usage-bearing event is required.
    assert _extract_round_usage(events, adapter_kind="kimi-code") == (50, 20, 9, None, None)


@pytest.mark.parametrize("usage", [
    {"prompt_tokens": True, "input_tokens": False, "completion_tokens": -1,
     "cached_tokens": "3", "reasoning_tokens": 2.0, "cost_usd": True},
    {"prompt_tokens": -5, "completion_tokens": True, "cached_tokens": 1.5,
     "reasoning_tokens": -2, "total_cost_usd": "0.2"},
])
def test_kimi_malformed_and_bool_usage_values_are_ignored(usage: dict[str, Any]) -> None:
    event = _parse({"role": "assistant", "content": "x", "usage": usage})
    assert (event.input_tokens, event.cached_input_tokens, event.output_tokens,
            event.reasoning_output_tokens, event.cost_usd) == (None, None, None, None, None)


def test_kimi_usage_helper_rejects_bool_cost_nan_and_empty_usage() -> None:
    assert _extract_kimi_usage({}) == (None, None, None, None, None)
    assert _extract_kimi_usage({
        "usage": {"prompt_tokens": 5, "completion_tokens": 1}, "total_cost_usd": True,
    }) == (5, None, 1, None, None)
    assert _extract_kimi_usage({"usage": {"cost_usd": float("nan")}}) == (None, None, None, None, None)


def _fake_run(calls: list[str]):
    def run(cmd: str, **kwargs: Any) -> tuple[int, str, list[str]]:
        calls.append(cmd)
        return 1, "FAILED tests/test_demo.py::test_known - AssertionError", [
            "tests/test_demo.py::test_known",
        ]
    return run


def test_ensure_baseline_marks_cold_then_warm_cache_hits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root, ledger = tmp_path / "repo", Ledger(tmp_path / "ledger.sqlite")
    root.mkdir()
    criterion, calls = _ac("unit", "pytest tests/test_demo.py -q"), []
    monkeypatch.setattr(baseline, "run_trusted_check_command", _fake_run(calls))
    monkeypatch.setattr(baseline, "baseline_identity", lambda cwd, base_commit, *, extra_excludes: ("deadbeef", True))
    kwargs: dict[str, Any] = {
        "ledger": ledger, "project_root": root, "base_commit": "deadbeef",
        "baseline_cwd": root, "contract": ProjectContract(),
    }
    cold = baseline.ensure_baseline(checks=[criterion], **kwargs)
    assert cold["unit"]["cache_hit"] is False
    assert cold["unit"]["exit_code"] == 1
    assert cold["unit"]["failed_cases"] == ["tests/test_demo.py::test_known"]
    assert set(cold["unit"]) == {"exit_code", "failed_cases", "excerpt", "cache_hit"}

    warm = baseline.ensure_baseline(checks=[criterion], **kwargs)
    assert warm["unit"]["cache_hit"] is True
    assert len(calls) == 1

    cache_only = baseline.ensure_baseline(checks=[], cache_only_checks=[criterion], **kwargs)
    assert cache_only["unit"]["cache_hit"] is True
    assert cache_only["unit"]["exit_code"] == 1
    assert len(calls) == 1


def _fake_execute(ac: AcceptanceCriterion, **kwargs: Any) -> verifier._CheckExecution:
    return verifier._CheckExecution(
        result=VerificationCheckResult(
            id=ac.id, cmd=ac.check or "", exit_code=0, passed=True, excerpt="ok", mode="must_pass",
        ),
        preexisting=[], new_fails=[],
    )


def test_verify_summary_propagates_baseline_cache_hits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work_dir, project_root = tmp_path / "work", tmp_path / "project"
    work_dir.mkdir()
    project_root.mkdir()
    baseline_map: dict[str, dict[str, object]] = {
        "cached": {"exit_code": 0, "failed_cases": [], "excerpt": "", "cache_hit": True},
        "fresh": {"exit_code": 0, "failed_cases": [], "excerpt": "", "cache_hit": False},
    }
    monkeypatch.setattr(verifier, "_execute_check", _fake_execute)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work_dir, project_root=project_root,
        checks=[_ac("cached"), _ac("fresh"), _ac("missing")],
        contract=ProjectContract(), baseline_map=baseline_map,
    )
    assert summary.cache_hits == {"cached": True, "fresh": False, "missing": False}
    assert summary.all_passed is True
    assert VerificationSummary().cache_hits == {}


def test_verify_summary_defaults_all_checks_to_uncached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    work_dir, project_root = tmp_path / "work", tmp_path / "project"
    work_dir.mkdir()
    project_root.mkdir()
    monkeypatch.setattr(verifier, "_execute_check", _fake_execute)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work_dir, project_root=project_root,
        checks=[_ac("one")], contract=ProjectContract(),
    )
    assert summary.cache_hits == {"one": False}
