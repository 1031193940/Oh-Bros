"""Persist circuit breaker transitions and resolve credential changes."""
from __future__ import annotations

from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS
from oh_bros.contracts import BreakerState, CircuitBreakerRecord, CredentialFingerprint, FailureKind, utc_now_iso
from oh_bros.discovery.credentials import EMPTY_CREDENTIAL_DIGEST, capture_default_channel_fingerprint
from oh_bros.runtime_primitives import _next_liveness_record, _try_half_open_record, failure_breaker_record
from oh_bros.storage.sqlite_ledger import Ledger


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
                row = conn.execute(
                    "SELECT record_json FROM circuit_breakers WHERE breaker_key = ?", (key,)
                ).fetchone()
                if not row:
                    return CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)
                fresh = CircuitBreakerRecord.model_validate_json(row["record_json"])
                if fresh.state != BreakerState.OPEN:
                    return fresh
                transitioned = self._try_half_open_record(fresh, current_cred_fingerprint=current_cred_fingerprint)
                if transitioned is None:
                    # A concurrent writer already recorded a fresh non-expired OPEN; never clobber it.
                    return fresh
                conn.execute(
                    """
                    INSERT INTO circuit_breakers(breaker_key, record_json, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(breaker_key) DO UPDATE SET
                        record_json = excluded.record_json,
                        updated_at = excluded.updated_at
                    """,
                    (transitioned.key, transitioned.model_dump_json(), utc_now_iso()),
                )
                return transitioned

        self.ledger.save_breaker(candidate)
        return candidate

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
        if failure_kind == FailureKind.AUTH_EXPIRED:
            # A runtime capture by custom agent ID alone can have no credential sources.
            if key.startswith("channel:") and cred_fingerprint and cred_fingerprint.digest == EMPTY_CREDENTIAL_DIGEST:
                cred_fingerprint = capture_default_channel_fingerprint(
                    key.removeprefix("channel:"),
                    (self.ledger.get_agent_record(adapter) for adapter in ADAPTER_AUTH_ENV_KEYS),
                ) or cred_fingerprint
        rec = failure_breaker_record(prev, key=key, failure_kind=failure_kind, reason=reason,
                                    remediation=remediation, cred_fingerprint=cred_fingerprint)
        self.ledger.save_breaker(rec)
        return rec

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
                row = conn.execute(
                    "SELECT record_json FROM circuit_breakers WHERE breaker_key = ?", (key,)
                ).fetchone()
                prev = CircuitBreakerRecord.model_validate_json(row["record_json"]) if row else None
                rec, should_save = self._next_liveness_record(
                    prev,
                    key=key,
                    task_id=task_id,
                    failure_kind=failure_kind,
                    reason=reason,
                    cooldown_s=cooldown_s,
                )
                if should_save:
                    conn.execute(
                        """
                        INSERT INTO circuit_breakers(breaker_key, record_json, updated_at)
                        VALUES (?, ?, ?)
                        ON CONFLICT(breaker_key) DO UPDATE SET
                            record_json = excluded.record_json,
                            updated_at = excluded.updated_at
                        """,
                        (rec.key, rec.model_dump_json(), utc_now_iso()),
                    )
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
