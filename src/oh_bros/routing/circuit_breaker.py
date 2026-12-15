"""Public routing path for circuit breaker persistence and policy."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

from oh_bros.contracts import BreakerState, CircuitBreakerRecord, FailureKind
from oh_bros.discovery.circuit_breaker import CircuitBreakerManager
from oh_bros.runtime_primitives import (
    _non_json_lines as _non_json_lines,
    _QUOTA_PATTERNS as _QUOTA_PATTERNS, account_breaker_key, channel_breaker_key, classify_failure,
    is_model_catalog_error, liveness_breaker_key, mode_breaker_key, model_breaker_key,
    parse_cooldown_seconds, resolve_channel_key,
)

__all__ = [
    "CircuitBreakerManager", "account_breaker_key", "breaker_exclusive_agent_id",
    "breaker_remediation_hint", "channel_breaker_key", "classify_failure",
    "is_model_catalog_error", "liveness_breaker_key", "mode_breaker_key", "model_breaker_key",
    "parse_cooldown_seconds", "project_breaker_record", "project_breakers_for_display",
    "resolve_channel_key",
]


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_instant(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        return _as_utc(datetime.fromisoformat(raw.replace("Z", "+00:00")))
    except ValueError:
        return None


def _record_mapping(record: CircuitBreakerRecord | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(record, CircuitBreakerRecord):
        return record.model_dump(mode="json")
    return dict(record)


def breaker_exclusive_agent_id(key: str) -> str | None:
    """Return the agent id for exclusive `mode:` / `liveness:` keys, else None."""
    text = str(key or "")
    if text.startswith("mode:") or text.startswith("liveness:"):
        parts = text.split(":")
        if len(parts) >= 2 and parts[1]:
            return parts[1]
    return None


def breaker_remediation_hint(record: CircuitBreakerRecord | Mapping[str, Any]) -> str:
    """Prefer a stored remediation; otherwise emit a short failure-kind hint."""
    payload = _record_mapping(record)
    stored = str(payload.get("remediation") or "").strip()
    if stored:
        return stored
    kind = str(payload.get("failure_kind") or FailureKind.NONE.value)
    hints = {
        FailureKind.AUTH_EXPIRED.value: "Re-authenticate the agent, then retry a half-open probe.",
        FailureKind.QUOTA_EXHAUSTED.value: "Wait for quota reset or switch to another healthy channel.",
        FailureKind.RATE_LIMITED.value: "Wait for the rate-limit cooldown, then retry.",
        FailureKind.UNINSTALLED.value: "Reinstall or repair the agent binary, then rediscover.",
        FailureKind.SANDBOX_BROKEN.value: "Repair the sandbox, then re-probe the agent mode.",
        FailureKind.PERMISSION_BLOCKED.value: "Grant the missing permission, then retry.",
        FailureKind.IDLE_TIMEOUT.value: "Inspect the stalled agent and retry after the liveness cooldown.",
        FailureKind.TIMEOUT.value: "Inspect the timed-out agent and retry after cooldown.",
    }
    return hints.get(kind, "Inspect the breaker reason and retry after cooldown.")


def project_breaker_record(
    record: CircuitBreakerRecord | Mapping[str, Any],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Project one breaker for display. Elapsed OPEN cooldowns become HALF_OPEN; SQLite is untouched."""
    payload = _record_mapping(record)
    state = str(payload.get("state") or BreakerState.CLOSED.value)
    clock = _as_utc(now) if now is not None else datetime.now(timezone.utc)
    until = _parse_instant(payload.get("cooldown_until"))
    if state == BreakerState.OPEN.value and until is not None and clock >= until:
        payload["state"] = BreakerState.HALF_OPEN.value
        if not str(payload.get("reason") or "").strip():
            payload["reason"] = "Cooldown expired; ready for half-open probe."
    hint = breaker_remediation_hint(payload)
    if hint and not str(payload.get("remediation") or "").strip():
        payload["remediation"] = hint
    return payload


def project_breakers_for_display(
    breakers: Iterable[CircuitBreakerRecord | Mapping[str, Any]],
    disabled_agents: Iterable[str] = (),
    now: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split projected non-closed breakers into active alerts vs disabled-agent exclusive alerts."""
    disabled = {str(agent_id) for agent_id in disabled_agents}
    active: list[dict[str, Any]] = []
    informational: list[dict[str, Any]] = []
    for record in breakers:
        projected = project_breaker_record(record, now=now)
        if str(projected.get("state") or "") == BreakerState.CLOSED.value:
            continue
        agent_id = breaker_exclusive_agent_id(str(projected.get("key") or ""))
        if agent_id is not None and agent_id in disabled:
            informational.append(projected)
        else:
            active.append(projected)
    return active, informational
