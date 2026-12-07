"""6-class failure classifier and 3-state (CLOSED / OPEN / HALF_OPEN) circuit breaker.

Supports:
- Automatic recovery on credential metadata fingerprint change (AUTH_EXPIRED -> HALF_OPEN)
- Automatic recovery on parsed `reset_at` / `Retry-After` cooldown expiry (QUOTA_EXHAUSTED / RATE_LIMITED -> HALF_OPEN)
- Granular per-mode circuit breaking for SANDBOX_BROKEN / TOOL_DEGRADED without disabling healthy modes
- Manual reset (`oh_bros_discover(reset_breaker=...)`)
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import Tuple

from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS
from oh_bros.contracts import (
    BreakerState,
    CircuitBreakerRecord,
    CredentialFingerprint,
    FailureKind,
    utc_now_iso,
)
from oh_bros.discovery.credentials import EMPTY_CREDENTIAL_DIGEST, capture_default_channel_fingerprint
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, detect_sandbox_error_signature
from oh_bros.storage.sqlite_ledger import Ledger

_AUTH_PHRASES = re.compile(
    r"(unauthorized|invalid[_\s-]?api[_\s-]?key|authentication\s+failed|"
    r"not\s+logged\s+in|please\s+run\s+.*login|session\s+expired|token\s+expired|"
    r"expiredtoken|unrecognizedclientexception|accessdeniedexception|"
    r"missing[_\s-]?credential|missing\s+api\s+key|no\s+api\s+key)",
    re.IGNORECASE,
)

_AUTH_PATTERNS = re.compile(r"(?:401|403)\b|" + _AUTH_PHRASES.pattern, re.IGNORECASE)

_QUOTA_PATTERNS = re.compile(
    r"(402\b|insufficient[_\s-]?quota|credit\s+balance\s+is\s+too\s+low|"
    r"usage\s+limit\s+reached|weekly\s+limit|daily\s+limit|monthly\s+limit|"
    r"billing\s+hard\s+limit|quota\s+exceeded|out\s+of\s+credits|plan\s+limit)",
    re.IGNORECASE,
)

_RATE_LIMIT_PATTERNS = re.compile(
    r"(429\b|rate[_\s-]?limit|too\s+many\s+requests|throttl|overloaded|capacity\s+exceeded)",
    re.IGNORECASE,
)

_PERMISSION_PATTERNS = re.compile(
    r"(permission\s+denied|approval\s+required|requires?\s+user\s+approval|sandbox\s+denied)",
    re.IGNORECASE,
)

_TRANSIENT_PATTERNS = re.compile(
    r"(502\b|503\b|504\b|econnreset|econnrefused|etimedout|connection\s+reset|network\s+error|bad\s+gateway)",
    re.IGNORECASE,
)

_MODEL_CATALOG_PATTERNS = re.compile(
    r"\b(?:model|deployment)[_ -](?:not[_ -]found|deprecated|retired)\b|"
    r"\b(?:unknown|unsupported|deprecated|retired)\s+(?:model|deployment)\b|"
    r"\b(?:model|deployment)\b[^\n]{0,100}\b(?:404|not found|does not exist|deprecated|retired)\b|"
    r"\b404\b[^\n]{0,100}\b(?:model|deployment)\b",
    re.IGNORECASE,
)

_RETRY_AFTER_SECS_RE = re.compile(
    r"(?:retry[- ]after|try\s+again\s+in|wait)\s*[:=]?\s*(\d+)\s*(s|sec|seconds|m|min|minutes|h|hr|hours)?",
    re.IGNORECASE,
)

_RESET_ISO_RE = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))")


def parse_cooldown_seconds(text: str, default_s: int) -> Tuple[int, str | None]:
    """Attempt to extract explicit `reset_at` ISO timestamp or retry-after seconds from error text."""
    iso_m = _RESET_ISO_RE.search(text)
    if iso_m:
        try:
            dt = datetime.fromisoformat(iso_m.group(1).replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            delta = int((dt - now).total_seconds())
            if 5 <= delta <= 7 * 86400:
                return delta, dt.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass

    m = _RETRY_AFTER_SECS_RE.search(text)
    if m:
        val = int(m.group(1))
        unit = (m.group(2) or "s").lower()
        if unit.startswith("h"):
            val *= 3600
        elif unit.startswith("m"):
            val *= 60
        val = max(10, min(val, 7 * 86400))
        until = (datetime.now(timezone.utc) + timedelta(seconds=val)).isoformat()
        return val, until

    until = (datetime.now(timezone.utc) + timedelta(seconds=default_s)).isoformat()
    return default_s, until


def classify_failure(
    *,
    exit_code: int,
    stdout_text: str,
    stderr_text: str,
    timed_out_reason: str = "",
    tool_degraded: bool = False,
    binary_missing: bool = False,
    event_errors: list[str] | None = None,
    tool_outputs: list[str] | None = None,
) -> Tuple[FailureKind, str]:
    """Classify a CLI run outcome into one of the canonical failure kinds.

    Windows sandbox failure signatures (see `oh_bros.execution.sandbox_policy`) classify as SANDBOX_BROKEN:
    - from explicit structured channels (`tool_outputs`, `event_errors`) regardless of the exit code;
    - from raw process output only when the process failed (`exit_code != 0`), and then only from stderr and
      non-JSON stdout lines, so model prose / tool transcripts that merely mention the signatures never match.
    Callers should pass only FAILED tool outputs (non-zero exit / error status) in `tool_outputs`.
    """
    if binary_missing:
        return FailureKind.UNINSTALLED, "Agent executable not found or inaccessible."
    if tool_degraded:
        return FailureKind.TOOL_DEGRADED, "Model emitted raw tool XML (<invoke>) instead of structured tool calls."
    if timed_out_reason == "idle_timeout":
        return FailureKind.IDLE_TIMEOUT, "Event-stream activity watchdog triggered (likely hung tool/sandbox)."
    if timed_out_reason == "timeout":
        return FailureKind.TIMEOUT, "Total execution timeout exceeded."

    event_text = "\n".join(event_errors or [])
    diagnostics = ""

    sandbox_sources = [text for text in (tool_outputs or []) if isinstance(text, str)]
    sandbox_sources.append(event_text)
    if exit_code:
        raw_stderr = stderr_text[-12000:]
        raw_stdout = _non_json_lines(stdout_text)[-12000:]
        sandbox_sources.extend((raw_stderr, raw_stdout))
        diagnostics = f"{raw_stderr}\n{raw_stdout}".strip()
    for source in sandbox_sources:
        tag = detect_sandbox_error_signature(source)
        if tag:
            return FailureKind.SANDBOX_BROKEN, f"windows_sandbox:{tag}: {_excerpt(source)}"[:400]

    patterns = (
        (_AUTH_PATTERNS, FailureKind.AUTH_EXPIRED),
        (_QUOTA_PATTERNS, FailureKind.QUOTA_EXHAUSTED),
        (_RATE_LIMIT_PATTERNS, FailureKind.RATE_LIMITED),
        (_PERMISSION_PATTERNS, FailureKind.PERMISSION_BLOCKED),
        (_TRANSIENT_PATTERNS, FailureKind.TRANSIENT_ERROR),
    )
    messages = (event_text, diagnostics) if exit_code else (event_text,)
    for message in messages:
        for pattern, kind in patterns:
            if pattern.search(message):
                return kind, _excerpt(message)

    if exit_code == 0:
        auth_pattern = _AUTH_PATTERNS if event_errors else _AUTH_PHRASES
        if auth_pattern.search(stderr_text):
            return FailureKind.AUTH_EXPIRED, _excerpt(stderr_text)
        if not event_errors:
            return FailureKind.NONE, ""
        return FailureKind.CRASH, _excerpt(event_text) or "Worker emitted an error event."

    return FailureKind.CRASH, _excerpt(
        event_text or diagnostics or f"Exited with code {exit_code}"
    )


def _excerpt(text: str, max_len: int = 240) -> str:
    cleaned = " ".join(text.strip().split())
    return cleaned[:max_len]


def _non_json_lines(text: str) -> str:
    """Raw CLI log lines only: drop JSON event lines, which carry model prose and tool transcripts."""
    kept = []
    for line in (text or "").splitlines():
        if line.lstrip().startswith(("{", "[")):
            try:
                json.loads(line)
                continue
            except (ValueError, RecursionError):
                pass
        kept.append(line)
    return "\n".join(kept)


def is_model_catalog_error(text: str) -> bool:
    return bool(_MODEL_CATALOG_PATTERNS.search(text))


def account_breaker_key(vendor: str, account_fingerprint: str = "default") -> str:
    return f"account:{vendor}:{account_fingerprint}"


def resolve_channel_key(provider: str, account_fp: str = "default", provider_channel: str | None = None) -> str:
    channel = (provider_channel or "").strip()
    if ":" in channel:
        provider, _, channel = channel.partition(":")
    return f"{provider.strip().lower()}:{channel.strip() or (account_fp or '').strip() or 'default'}"


def channel_breaker_key(channel_key: str) -> str:
    return f"channel:{channel_key}"


def model_breaker_key(channel_key: str, model: str) -> str:
    return f"model:{channel_key}#{model}"


def mode_breaker_key(agent_id: str, version: str, mode: str, sandbox_mode: str = "native") -> str:
    """Per-(agent, version, mode) breaker key; non-native sandbox modes get their own isolated key.

    Native keys are unchanged (`mode:<agent>:<version>:<mode>`), so an unconfined probe/run can never clear
    or trip the native breaker (Blocker B2).
    """
    base = f"mode:{agent_id}:{version}:{mode}"
    sandbox = (sandbox_mode or "").strip()
    if not sandbox or sandbox == SANDBOX_NATIVE:
        return base
    return f"{base}@{sandbox}"


class CircuitBreakerManager:
    """Manages 3-state circuit breakers persisted in SQLite."""

    def __init__(self, ledger: Ledger) -> None:
        self.ledger = ledger

    def evaluate(
        self,
        key: str,
        *,
        current_cred_fingerprint: CredentialFingerprint | None = None,
    ) -> CircuitBreakerRecord:
        """Read breaker state and automatically transition OPEN -> HALF_OPEN when eligible."""
        rec = self.ledger.get_breaker(key)
        if rec is None:
            return CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)

        if rec.state != BreakerState.OPEN:
            return rec

        # Trigger 1: Credential metadata fingerprint changed -> user re-authenticated!
        if (
            rec.failure_kind == FailureKind.AUTH_EXPIRED
            and current_cred_fingerprint is not None
            and rec.credential_digest
            and current_cred_fingerprint.digest != rec.credential_digest
        ):
            rec.state = BreakerState.HALF_OPEN
            rec.reason = "Credential metadata changed; ready for half-open verification."
            rec.credential_digest = current_cred_fingerprint.digest
            self.ledger.save_breaker(rec)
            return rec

        # Trigger 2: Cooldown / reset_at elapsed -> move to HALF_OPEN!
        if rec.cooldown_until:
            try:
                until = datetime.fromisoformat(rec.cooldown_until.replace("Z", "+00:00"))
                if datetime.now(timezone.utc) >= until:
                    rec.state = BreakerState.HALF_OPEN
                    rec.reason = f"Cooldown expired ({rec.failure_kind.value}); ready for half-open probe."
                    self.ledger.save_breaker(rec)
                    return rec
            except ValueError:
                pass

        return rec

    def record_success(self, key: str) -> CircuitBreakerRecord:
        rec = CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)
        self.ledger.save_breaker(rec)
        return rec

    def record_failure(
        self,
        *,
        key: str,
        failure_kind: FailureKind,
        reason: str,
        remediation: str = "",
        cred_fingerprint: CredentialFingerprint | None = None,
    ) -> CircuitBreakerRecord:
        """Update breaker according to the 6-class failure policy."""
        # Transient errors do not trip the account circuit breaker
        if failure_kind in (
            FailureKind.NONE, FailureKind.TRANSIENT_ERROR, FailureKind.CANCELLED, FailureKind.LEASE_TIMEOUT,
        ):
            return self.evaluate(key, current_cred_fingerprint=cred_fingerprint)

        prev = self.ledger.get_breaker(key)
        retries = (prev.retry_count + 1) if prev and prev.failure_kind == failure_kind else 1
        now = utc_now_iso()
        cooldown_until: str | None = None

        if failure_kind == FailureKind.AUTH_EXPIRED:
            # A runtime capture by custom agent ID alone can have no credential sources.
            if key.startswith("channel:") and cred_fingerprint and cred_fingerprint.digest == EMPTY_CREDENTIAL_DIGEST:
                cred_fingerprint = capture_default_channel_fingerprint(
                    key.removeprefix("channel:"),
                    (self.ledger.get_agent_record(adapter) for adapter in ADAPTER_AUTH_ENV_KEYS),
                ) or cred_fingerprint
        elif failure_kind == FailureKind.QUOTA_EXHAUSTED:
            default_s = min(3600 * (2 ** min(retries - 1, 3)), 24 * 3600)
            _, cooldown_until = parse_cooldown_seconds(reason, default_s=default_s)
        elif failure_kind == FailureKind.RATE_LIMITED:
            backoff_ladder = (60, 180, 600, 1800)
            default_s = backoff_ladder[min(retries - 1, len(backoff_ladder) - 1)]
            _, cooldown_until = parse_cooldown_seconds(reason, default_s=default_s)
        elif failure_kind in (FailureKind.SANDBOX_BROKEN, FailureKind.TOOL_DEGRADED):
            # Mode-level breaker stays open for this specific (agent, version, mode) until version changes or manual reset
            cooldown_until = None
        else:
            # Repeated crashes/timeouts open a brief 120s cooldown after 2+ failures
            failed_probe = prev is not None and prev.state == BreakerState.HALF_OPEN
            immediate_model_failure = key.startswith("model:") and failure_kind != FailureKind.IDLE_TIMEOUT
            if retries < 2 and not failed_probe and not immediate_model_failure:
                rec = CircuitBreakerRecord(
                    key=key,
                    state=BreakerState.CLOSED,
                    failure_kind=failure_kind,
                    reason=reason,
                    remediation=remediation,
                    retry_count=retries,
                    credential_digest=cred_fingerprint.digest if cred_fingerprint else "",
                )
                self.ledger.save_breaker(rec)
                return rec
            cooldown_until = (datetime.now(timezone.utc) + timedelta(seconds=120)).isoformat()

        rec = CircuitBreakerRecord(
            key=key,
            state=BreakerState.OPEN,
            failure_kind=failure_kind,
            reason=reason,
            remediation=remediation,
            opened_at=now,
            cooldown_until=cooldown_until,
            retry_count=retries,
            credential_digest=cred_fingerprint.digest if cred_fingerprint else "",
        )
        self.ledger.save_breaker(rec)
        return rec

    def reset(self, target: str) -> list[str]:
        """Reset breakers matching `target` (agent_id, vendor, key, or 'all')."""
        exact_keys = {target, f"channel:{target}", f"account:{target}"}
        prefixes = (
            f"channel:{target}:", f"account:{target}:", f"model:{target}:",
            f"model:{target}#", f"mode:{target}:",
        )
        cleared: list[str] = []
        for b in self.ledger.list_breakers():
            if target == "all" or b.key in exact_keys or b.key.startswith(prefixes):
                self.ledger.delete_breaker(b.key)
                cleared.append(b.key)
        return cleared
