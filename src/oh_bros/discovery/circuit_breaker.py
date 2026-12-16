"""Persist circuit breaker transitions and resolve credential changes."""
from __future__ import annotations

import time
from collections.abc import Callable

from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS
from oh_bros.contracts import BreakerState, CircuitBreakerRecord, CredentialFingerprint, FailureKind
from oh_bros.discovery.credentials import EMPTY_CREDENTIAL_DIGEST, capture_default_channel_fingerprint
from oh_bros.runtime_primitives import _next_liveness_record, _try_half_open_record, failure_breaker_record
from oh_bros.storage.sqlite_ledger import Ledger, _parse_iso


class CircuitBreakerManager:
    """Manages 3-state circuit breakers persisted in SQLite."""

    def __init__(self, ledger: Ledger) -> None:
        self.ledger = ledger

    _try_half_open_record = staticmethod(_try_half_open_record)

    def evaluate(
        self,
        key: str,
        *,
        current_cred_fingerprint: CredentialFingerprint | None = None,
    ) -> CircuitBreakerRecord:
        """Read breaker state and atomically transition OPEN -> HALF_OPEN when eligible."""
        rec = self.ledger.get_breaker(key)
        if rec is None:
            return CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)

        if rec.state != BreakerState.OPEN:
            return rec

        candidate = self._try_half_open_record(rec, current_cred_fingerprint=current_cred_fingerprint)
        if candidate is None:
            return rec

        tx = getattr(self.ledger, "_tx", None)
        if callable(tx):
            with tx(immediate=True) as conn:
                fresh = Ledger._get_breaker_in_tx(conn, key)
                if fresh is None:
                    return CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)
                if fresh.state != BreakerState.OPEN:
                    return fresh
                transitioned = self._try_half_open_record(fresh, current_cred_fingerprint=current_cred_fingerprint)
                if transitioned is None:
                    # A concurrent writer already recorded a fresh non-expired OPEN; never clobber it.
                    return fresh
                Ledger._save_breaker_in_tx(conn, transitioned)
                return transitioned

        self.ledger.save_breaker(candidate)
        return candidate

    def _update(
        self, key: str, transition: Callable[[CircuitBreakerRecord | None], CircuitBreakerRecord],
    ) -> CircuitBreakerRecord:
        """Read and write under one lock. Returning the current record skips the write."""
        tx = getattr(self.ledger, "_tx", None)
        if callable(tx):
            with tx(immediate=True) as conn:
                prev = Ledger._get_breaker_in_tx(conn, key)
                rec = transition(prev)
                if rec is not prev:
                    Ledger._save_breaker_in_tx(conn, rec)
                return rec
        prev = self.ledger.get_breaker(key)
        rec = transition(prev)
        if rec is not prev:
            self.ledger.save_breaker(rec)
        return rec

    def record_success(self, key: str, *, expected_opened_at: str | None = None) -> CircuitBreakerRecord:
        def close(prev: CircuitBreakerRecord | None) -> CircuitBreakerRecord:
            if expected_opened_at is not None and prev and prev.state == BreakerState.OPEN and prev.opened_at:
                opened, expected = _parse_iso(prev.opened_at), _parse_iso(expected_opened_at)
                if opened is None or expected is None or opened > expected:
                    return prev
            return CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)

        return self._update(key, close)

    def try_acquire_half_open_probe(self, key: str, owner: str, ttl_s: float = 120.0) -> bool:
        """Allow only one live probe for a breaker that is still HALF_OPEN."""
        with self.ledger._tx(immediate=True) as conn:
            rec = Ledger._get_breaker_in_tx(conn, key)
            if rec is None or rec.state != BreakerState.HALF_OPEN:
                return False
            now = time.time()
            claimed = conn.execute(
                """INSERT INTO half_open_probes(breaker_key, owner, expires_at) VALUES (?, ?, ?)
                   ON CONFLICT(breaker_key) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at
                   WHERE half_open_probes.expires_at <= ?""",
                (key, owner, now + ttl_s, now),
            )
            return claimed.rowcount == 1

    def release_half_open_probe(self, key: str, owner: str) -> None:
        with self.ledger._tx(immediate=True) as conn:
            conn.execute("DELETE FROM half_open_probes WHERE breaker_key = ? AND owner = ?", (key, owner))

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

        if failure_kind == FailureKind.AUTH_EXPIRED:
            # A runtime capture by custom agent ID alone can have no credential sources.
            if key.startswith("channel:") and cred_fingerprint and cred_fingerprint.digest == EMPTY_CREDENTIAL_DIGEST:
                cred_fingerprint = capture_default_channel_fingerprint(
                    key.removeprefix("channel:"),
                    (self.ledger.get_agent_record(adapter) for adapter in ADAPTER_AUTH_ENV_KEYS),
                ) or cred_fingerprint
        return self._update(key, lambda prev: failure_breaker_record(
            prev, key=key, failure_kind=failure_kind, reason=reason,
            remediation=remediation, cred_fingerprint=cred_fingerprint,
        ))

    _next_liveness_record = staticmethod(_next_liveness_record)

    def record_liveness_strike(
        self,
        key: str,
        task_id: str,
        *,
        failure_kind: FailureKind = FailureKind.IDLE_TIMEOUT,
        reason: str = "",
        cooldown_s: float = 300.0,
    ) -> CircuitBreakerRecord:
        """Atomically record a liveness strike keyed by distinct `task_id`; open only after 3 distinct tasks."""
        tx = getattr(self.ledger, "_tx", None)
        if callable(tx):
            with tx(immediate=True) as conn:
                prev = Ledger._get_breaker_in_tx(conn, key)
                rec, should_save = self._next_liveness_record(
                    prev,
                    key=key,
                    task_id=task_id,
                    failure_kind=failure_kind,
                    reason=reason,
                    cooldown_s=cooldown_s,
                )
                if should_save:
                    Ledger._save_breaker_in_tx(conn, rec)
                return rec

        prev = self.evaluate(key)
        rec, should_save = self._next_liveness_record(
            prev,
            key=key,
            task_id=task_id,
            failure_kind=failure_kind,
            reason=reason,
            cooldown_s=cooldown_s,
        )
        if should_save:
            self.ledger.save_breaker(rec)
        return rec

    def reset(self, target: str) -> list[str]:
        """Reset breakers matching `target` (agent_id, vendor, key, or 'all')."""
        exact_keys = {target, f"channel:{target}", f"account:{target}"}
        prefixes = (
            f"channel:{target}:", f"account:{target}:", f"model:{target}:",
            f"model:{target}#", f"mode:{target}:", f"liveness:{target}:",
        )
        cleared: list[str] = []
        for b in self.ledger.list_breakers():
            if target == "all" or b.key in exact_keys or b.key.startswith(prefixes):
                self.ledger.delete_breaker(b.key)
                cleared.append(b.key)
        return cleared
