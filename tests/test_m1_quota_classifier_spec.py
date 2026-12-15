"""M1-B P1-1: quota/balance failure classification and adapter error passthrough.

Regressions fixed here (production `cold-start-tier1-v055b`):
- DeepSeek ``Insufficient Balance (request_id: ...)`` and Kimi ``resource_exhausted:
  insufficient balance`` were classified ``CRASH`` instead of ``QUOTA_EXHAUSTED``.
- ``[403] insufficient_balance`` matched the numeric ``403`` auth pattern before the
  quota phrase, misclassifying quota exhaustion as ``AUTH_EXPIRED``.

Adapters must also preserve structured error codes so the classifier can see them, and
Kimi JSONL error frames must surface as ``kind="error"`` events (which reach
``event_errors``) instead of ``other`` / ``_non_json_lines``-filtered stderr.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import BreakerState, FailureKind
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, classify_failure
from oh_bros.storage.sqlite_ledger import Ledger


def test_deepseek_insufficient_balance_classifies_quota() -> None:
    kind, detail = classify_failure(
        exit_code=1,
        stdout_text="",
        stderr_text="",
        event_errors=["Insufficient Balance (request_id: req-abc123)"],
    )
    assert kind == FailureKind.QUOTA_EXHAUSTED, detail


def test_kimi_resource_exhausted_balance_plain_stderr_classifies_quota() -> None:
    kind, detail = classify_failure(
        exit_code=1, stdout_text="", stderr_text="resource_exhausted: insufficient balance",
    )
    assert kind == FailureKind.QUOTA_EXHAUSTED, detail


def test_kimi_jsonl_quota_error_reaches_event_errors_and_classifies_quota() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    event = adapter.parse_event_line(json.dumps({"type": "error", "error": "resource_exhausted: insufficient balance"}))
    assert isinstance(event, NormalizedEvent)
    assert event.kind == "error"
    assert event.text == "resource_exhausted: insufficient balance"

    kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text="", event_errors=[event.text or ""])
    assert kind == FailureKind.QUOTA_EXHAUSTED, detail


def test_403_insufficient_balance_quota_beats_numeric_403() -> None:
    kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text="[403] insufficient_balance")
    assert kind == FailureKind.QUOTA_EXHAUSTED, detail
    kind2, _ = classify_failure(exit_code=1, stdout_text="", stderr_text="HTTP 403: Insufficient Balance")
    assert kind2 == FailureKind.QUOTA_EXHAUSTED


def test_explicit_quota_phrases_classify_without_numeric_codes() -> None:
    cases = (
        "insufficient_quota",
        "insufficient-balance",
        "account balance is insufficient",
        "credit balance is too low",
        "usage limit reached",
        "weekly limit",
        "billing hard limit",
        "billing_cycle maximum limit",
        "quota_exceeded",
        "out of credits",
        "plan limit",
        "resource_exhausted: credit",
        "quota: resource_exhausted",
    )
    for stderr in cases:
        kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)
        assert kind == FailureKind.QUOTA_EXHAUSTED, (stderr, kind, detail)
    assert classify_failure(
        exit_code=1, stdout_text="", stderr_text="account_balance"
    )[0] == FailureKind.CRASH


@pytest.mark.parametrize("hint_in_stderr", [True, False])
def test_rate_limit_keeps_retry_hint_outside_excerpt(hint_in_stderr: bool) -> None:
    hint = "Retry-After: 93"
    message = "HTTP429 " + "x" * 300
    kind, detail = classify_failure(
        exit_code=1, stdout_text="", stderr_text=hint if hint_in_stderr else "",
        event_errors=[message if hint_in_stderr else f"{message} {hint}"],
    )
    assert kind == FailureKind.RATE_LIMITED and hint in detail


def test_429_requires_a_numeric_boundary() -> None:
    kind, _ = classify_failure(exit_code=1, stdout_text="", stderr_text="request_id: req-1429")
    assert kind == FailureKind.CRASH


def test_402_requires_a_numeric_boundary() -> None:
    for stderr in (
        "request_id: req-1402",
        "HTTP 401 Unauthorized (request_id: req-1402)",
        "invalid_api_key at 20260402",
    ):
        kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)
        assert kind != FailureKind.QUOTA_EXHAUSTED, (stderr, kind, detail)
    assert classify_failure(
        exit_code=1, stdout_text="", stderr_text="HTTP 401 Unauthorized (request_id: req-1402)"
    )[0] == FailureKind.AUTH_EXPIRED
    assert classify_failure(
        exit_code=1, stdout_text="", stderr_text="invalid_api_key at 20260402"
    )[0] == FailureKind.AUTH_EXPIRED


def test_auth_code_precedes_numeric_402_but_not_explicit_quota_phrase() -> None:
    auth_kind, auth_detail = classify_failure(
        exit_code=1, stdout_text="", stderr_text="HTTP 401 Unauthorized; 402 Payment Required",
    )
    assert auth_kind == FailureKind.AUTH_EXPIRED, auth_detail
    quota_kind, quota_detail = classify_failure(
        exit_code=1, stdout_text="", stderr_text="402 Payment Required; [403] insufficient_balance",
    )
    assert quota_kind == FailureKind.QUOTA_EXHAUSTED, quota_detail


def test_exit_zero_event_errors_keep_quota_auth_402_ordering() -> None:
    cases = (
        ("[403] insufficient_balance", FailureKind.QUOTA_EXHAUSTED),
        ("quota_exceeded", FailureKind.QUOTA_EXHAUSTED),
        ("HTTP 401 Unauthorized (request_id: req-1402)", FailureKind.AUTH_EXPIRED),
        ("402 Payment Required", FailureKind.QUOTA_EXHAUSTED),
        ("HTTP 401 Unauthorized; 402 Payment Required", FailureKind.AUTH_EXPIRED),
    )
    for event_error, expected in cases:
        kind, detail = classify_failure(
            exit_code=0, stdout_text="", stderr_text="", event_errors=[event_error],
        )
        assert kind == expected, (event_error, kind, detail)


def test_pure_403_forbidden_remains_auth_expired() -> None:
    for stderr in ("403 Forbidden", "HTTP 401 Unauthorized", "invalid_api_key", "token expired"):
        kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)
        assert kind == FailureKind.AUTH_EXPIRED, (stderr, kind, detail)


def test_account_balance_requires_tight_modifier_adjacency() -> None:
    kind, detail = classify_failure(
        exit_code=1, stdout_text="",
        stderr_text="403 Forbidden: Insufficient permissions to view account balance",
    )
    assert kind == FailureKind.AUTH_EXPIRED, detail
    for stderr in ("account balance is insufficient", "account balance too low", "insufficient account balance"):
        kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)
        assert kind == FailureKind.QUOTA_EXHAUSTED, (stderr, kind, detail)


def test_balance_inside_balancer_is_not_a_quota_phrase() -> None:
    kind, detail = classify_failure(
        exit_code=1, stdout_text="", stderr_text="resource_exhausted: load balancer unavailable",
    )
    assert kind == FailureKind.RATE_LIMITED, detail

    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    event = KimiCodeAdapter().parse_event_line(json.dumps({
        "role": "meta", "type": "turn.step.retrying",
        "reason": "resource_exhausted: load balancer unavailable",
    }))
    assert isinstance(event, NormalizedEvent) and event.kind == "warning"


def test_insufficient_balancer_permissions_is_auth_expired() -> None:
    kind, detail = classify_failure(
        exit_code=1,
        stdout_text="",
        stderr_text="HTTP 403 Forbidden: insufficient balancer permissions",
    )
    assert kind == FailureKind.AUTH_EXPIRED, detail


@pytest.mark.parametrize("stderr", ["resource-exhausted", "resource exhausted"])
def test_resource_exhausted_separator_variants_are_rate_limited(stderr: str) -> None:
    kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)
    assert kind == FailureKind.RATE_LIMITED, (stderr, kind, detail)


def test_kimi_assistant_structured_code_without_error_field_is_error() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    event = adapter.parse_event_line(json.dumps({"role": "assistant", "code": "insufficient_balance"}))
    assert isinstance(event, NormalizedEvent)
    assert (event.kind, event.text) == ("error", "insufficient_balance")
    prose = adapter.parse_event_line(json.dumps({
        "role": "assistant", "content": "The account balance is insufficient, so I will stop here.",
    }))
    assert isinstance(prose, NormalizedEvent) and prose.kind == "message"


@pytest.mark.parametrize("code", [402, "insufficient_quota"])
def test_kimi_assistant_terminal_quota_code_is_error(code: int | str) -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    event = adapter.parse_event_line(json.dumps({"role": "assistant", "code": code}))
    assert isinstance(event, NormalizedEvent)
    assert (event.kind, event.text) == ("error", str(code))
    prose = adapter.parse_event_line(json.dumps({
        "role": "assistant", "content": "The API said insufficient_quota (402); I will stop here.",
    }))
    assert isinstance(prose, NormalizedEvent) and prose.kind == "message"


def test_generic_resource_exhausted_is_rate_limited_not_crash() -> None:
    kind, detail = classify_failure(exit_code=1, stdout_text="", stderr_text="resource_exhausted")
    assert kind == FailureKind.RATE_LIMITED, detail


def test_deepseek_structured_error_preserves_code_prefix() -> None:
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter

    adapter = DeepSeekHarnessAdapter()
    event = adapter.parse_event_line(json.dumps({
        "type": "status",
        "phase": "step_end",
        "reason": {
            "kind": "error",
            "error": {"code": "insufficient_balance", "message": "Insufficient Balance (request_id: req-abc123)"},
        },
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.kind == "error"
    assert event.text == "[insufficient_balance] Insufficient Balance (request_id: req-abc123)"


def test_deepseek_structured_error_skips_code_already_in_message() -> None:
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter

    adapter = DeepSeekHarnessAdapter()
    event = adapter.parse_event_line(json.dumps({
        "type": "status",
        "phase": "step_end",
        "reason": {
            "kind": "error",
            "error": {"code": "resource_exhausted", "message": "resource_exhausted: quota exceeded"},
        },
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.text == "resource_exhausted: quota exceeded"


def test_deepseek_structured_error_uses_type_when_code_missing() -> None:
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter

    adapter = DeepSeekHarnessAdapter()
    event = adapter.parse_event_line(json.dumps({
        "type": "status",
        "phase": "step_end",
        "reason": {
            "kind": "error",
            "error": {"type": "resource_exhausted", "message": "out of quota"},
        },
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.text == "[resource_exhausted] out of quota"


def test_deepseek_structured_error_preserves_distinct_code_and_type() -> None:
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter

    adapter = DeepSeekHarnessAdapter()
    event = adapter.parse_event_line(json.dumps({
        "type": "status",
        "phase": "step_end",
        "reason": {
            "kind": "error",
            "error": {"code": 403, "type": "insufficient_balance", "message": "Forbidden"},
        },
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.text == "[403] [insufficient_balance] Forbidden"


def test_kimi_jsonl_error_frames_emit_error_events() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    cases = {
        json.dumps({"type": "error", "error": "resource_exhausted: insufficient balance"}):
            "resource_exhausted: insufficient balance",
        json.dumps({"type": "turn.failed", "reason": "resource_exhausted: insufficient balance"}):
            "resource_exhausted: insufficient balance",
        json.dumps({"error": {"code": "resource_exhausted", "message": "insufficient balance"}}):
            "resource_exhausted: insufficient balance",
    }
    for line, expected in cases.items():
        event = adapter.parse_event_line(line)
        assert isinstance(event, NormalizedEvent), line
        assert event.kind == "error", line
        assert event.text == expected, (line, event.text)


def test_kimi_structured_quota_reason_without_error_field_is_error() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    event = adapter.parse_event_line(json.dumps({"code": "resource_exhausted", "message": "insufficient balance"}))
    assert isinstance(event, NormalizedEvent)
    assert event.kind == "error"
    assert event.text == "resource_exhausted: insufficient balance"


def test_kimi_error_frame_preserves_distinct_code_and_type() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    event = adapter.parse_event_line(json.dumps({
        "type": "error",
        "error": {"code": 403, "type": "insufficient_balance", "message": "Forbidden"},
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.kind == "error"
    assert event.text == "403: insufficient_balance: Forbidden"


def test_kimi_retrying_meta_only_emits_error_for_terminal_quota() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    for payload in (
        {"role": "meta", "type": "turn.step.retrying", "error": "502 Bad Gateway"},
        {"role": "meta", "type": "turn.step.retrying", "reason": "resource_exhausted"},
        {"role": "meta", "type": "turn.step.retrying", "error": {"code": "resource_exhausted"}},
    ):
        event = adapter.parse_event_line(json.dumps(payload))
        assert isinstance(event, NormalizedEvent) and event.kind == "warning", payload
    terminal = adapter.parse_event_line(json.dumps({
        "role": "meta", "type": "turn.step.retrying", "reason": "resource_exhausted: credit",
    }))
    assert isinstance(terminal, NormalizedEvent) and terminal.kind == "error"


def test_kimi_explicit_error_type_beats_assistant_message_role() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    for ev_type in ("turn.failed", "error", "session.error"):
        event = adapter.parse_event_line(json.dumps({
            "role": "assistant", "type": ev_type, "error": "insufficient_balance",
        }))
        assert isinstance(event, NormalizedEvent), ev_type
        assert event.kind == "error", ev_type
        assert event.text == "insufficient_balance"


def test_kimi_retrying_meta_still_warning_unless_terminal_quota() -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    adapter = KimiCodeAdapter()
    retrying = adapter.parse_event_line(json.dumps({"role": "meta", "type": "turn.step.retrying", "attempt": 1}))
    assert isinstance(retrying, NormalizedEvent) and retrying.kind == "warning"
    terminal = adapter.parse_event_line(json.dumps({
        "role": "meta", "type": "turn.step.retrying", "reason": "resource_exhausted: insufficient balance",
    }))
    assert isinstance(terminal, NormalizedEvent) and terminal.kind == "error"


def test_quota_exhausted_opens_immediately_with_hour_cooldown(tmp_path: Path) -> None:
    breakers = CircuitBreakerManager(Ledger(tmp_path / "breaker.sqlite"))
    quota = breakers.record_failure(
        key="channel:moonshot:default", failure_kind=FailureKind.QUOTA_EXHAUSTED, reason="insufficient balance",
    )
    assert quota.state == BreakerState.OPEN
    assert quota.failure_kind == FailureKind.QUOTA_EXHAUSTED
    assert quota.cooldown_until is not None
    until = datetime.fromisoformat(quota.cooldown_until.replace("Z", "+00:00"))
    seconds = (until - datetime.now(timezone.utc)).total_seconds()
    assert 3550 <= seconds <= 3660, seconds

    crash = breakers.record_failure(
        key="channel:moonshot:alt", failure_kind=FailureKind.CRASH, reason="worker crashed",
    )
    assert crash.state == BreakerState.CLOSED, "first CRASH must not open the breaker"


@pytest.mark.parametrize(("stderr", "expected"), [
    ("HTTP 402 Payment Required (req-1403)", FailureKind.QUOTA_EXHAUSTED),
    ("resource_exhausted (req-1401)", FailureKind.RATE_LIMITED),
    ("403 Forbidden: not allowed to view account balance", FailureKind.AUTH_EXPIRED),
    ("expired token", FailureKind.AUTH_EXPIRED),
])
def test_auth_quota_numeric_and_phrase_boundaries(stderr: str, expected: FailureKind) -> None:
    assert classify_failure(exit_code=1, stdout_text="", stderr_text=stderr)[0] == expected


@pytest.mark.parametrize(("payload", "kind", "text"), [
    ({"type": "error", "code": 402, "reason": "402"}, "error", "402"),
    ({"code": "resource_exhausted"}, "error", "resource_exhausted"),
    ({"role": "meta", "type": "turn.step.retrying", "reason": "resource_exhausted"}, "warning", None),
    ({"role": "assistant", "content": "partial", "error": {"code": "insufficient_balance"}},
     "error", "insufficient_balance"),
])
def test_kimi_error_frame_regressions(payload: dict, kind: str, text: str | None) -> None:
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    event = KimiCodeAdapter().parse_event_line(json.dumps(payload))
    assert isinstance(event, NormalizedEvent) and event.kind == kind
    assert text is None or event.text == text
    if payload.get("code") == "resource_exhausted":
        assert classify_failure(
            exit_code=1, stdout_text="", stderr_text="", event_errors=[event.text or ""],
        )[0] == FailureKind.RATE_LIMITED


def test_kimi_tool_error_result_still_emits_tool_end() -> None:
    """A tool result carrying `error` must close its call id instead of being an error event."""
    from oh_bros.adapters.kimi_code import KimiCodeAdapter

    event = KimiCodeAdapter().parse_event_line(json.dumps({
        "role": "tool", "tool_call_id": "A", "error": "file not found",
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.kind == "tool_end"
    assert event.call_id == "A"


def test_deepseek_error_code_inside_request_id_is_not_dropped() -> None:
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter

    event = DeepSeekHarnessAdapter().parse_event_line(json.dumps({
        "type": "status", "phase": "step_end",
        "reason": {"kind": "error", "error": {"code": "402", "message": "Payment Required (req-1402)"}},
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.text == "[402] Payment Required (req-1402)"
