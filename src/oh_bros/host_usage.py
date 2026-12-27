"""Antigravity host accounting from complete transcript records."""

from __future__ import annotations

import json
from contextlib import closing
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

from oh_bros.ports import parse_utc_iso

if TYPE_CHECKING:
    from oh_bros.contracts import UsageEvent
    from oh_bros.storage.sqlite_ledger import Ledger


def antigravity_host_call_id(conversation_id: str, step: int, created_at: str, event_type: str) -> str:
    identity = f"{conversation_id}:{step}:{created_at}:{event_type}"
    return sha256(identity.encode("utf-8")).hexdigest()[:32]


def _tokens(value: Any) -> int | None:
    # Both UsageEvent and SQLite require counters to fit a signed 64-bit integer.
    return value if type(value) is int and 0 <= value < 2**63 else None


def transcript_reasoning(value: Any, outputs: int | None) -> int | None:
    reasoning = _tokens(value)
    return reasoning if reasoning is not None and outputs is not None and reasoning <= outputs else None


def build_antigravity_host_usage_event(
    *, run_id: str, lifecycle_id: str, conversation_id: str, step_index: int, host_call_id: str,
    input_tokens: int | None, cached_input_tokens: int | None, output_tokens: int | None,
    reasoning_output_tokens: int | None = None, phase_id: str = "orchestrate",
    counter_epoch: int = 0, counter_stream: str = "transcript",
) -> UsageEvent:
    from oh_bros.adapters.antigravity import AntigravityAdapter
    from oh_bros.contracts import UsageEvent

    inputs, cached, outputs = _tokens(input_tokens), _tokens(cached_input_tokens), _tokens(output_tokens)
    reasoning = transcript_reasoning(reasoning_output_tokens, outputs)
    complete = (inputs is not None and cached is not None and outputs is not None
                and (reasoning_output_tokens is None or reasoning is not None))
    return UsageEvent(
        run_id=run_id, lifecycle_id=lifecycle_id, phase_id=phase_id, source="host", adapter="antigravity",
        session_key=conversation_id, counter_epoch=counter_epoch, counter_stream=counter_stream,
        # Independent deltas can arrive in any order. Only the event identity deduplicates them.
        sequence=None, event_id=f"{conversation_id}:{step_index}:{host_call_id}", counter_scope="turn_delta",
        completeness="complete" if complete else "partial", semantics=AntigravityAdapter.usage_semantics,
        input_tokens=inputs, cached_input_tokens=cached, output_tokens=outputs, reasoning_output_tokens=reasoning,
    )


def _validate_conversation_id(conversation_id: str) -> None:
    if (not isinstance(conversation_id, str) or not conversation_id.strip() or conversation_id.strip() == "."
            or any(part in conversation_id for part in ("..", "/", "\\", ":", "\0"))):
        raise ValueError("invalid conversation_id")


def resolve_antigravity_transcript_path(conversation_id: str, *, app_data_dir: Path | None = None) -> Path:
    _validate_conversation_id(conversation_id)
    root = app_data_dir or Path.home() / ".gemini" / "antigravity"
    return root / "brain" / conversation_id / ".system_generated" / "logs" / "transcript.jsonl"


def _timestamp(value: Any) -> datetime | None:
    try:
        return parse_utc_iso(value)
    except OverflowError:
        return None


def _check_usage_lifecycle(ledger: Ledger, run_id: str, lifecycle_id: str) -> None:
    from oh_bros.storage.sqlite_ledger import ConflictError

    # Events can predate an explicit binding and already use the run ID as their lifecycle.
    with ledger._tx() as conn:
        if conn.execute(
            "SELECT 1 FROM usage_events WHERE run_id=? AND lifecycle_id!=? LIMIT 1",
            (run_id, lifecycle_id),
        ).fetchone():
            raise ConflictError("lifecycle_id_usage_split")


def sync_antigravity_transcript_usage(
    ledger: Ledger, *, run_id: str, conversation_id: str, transcript_path: Path | str | None = None,
    lifecycle_id: str | None = None, phase_id: str = "orchestrate", after: str | None = None,
    before: str | None = None, min_step: int | None = None, max_step: int | None = None,
    attribution: str = "transcript_sync", app_data_dir: Path | None = None, record_v2: bool = True,
) -> dict[str, Any]:
    """Report matched usage including replays. Only newly inserted v2 rows count as recorded_usage_events."""
    from oh_bros.storage.sqlite_ledger import ConflictError
    from oh_bros.workspace.isolation import is_reparse_or_symlink

    run = ledger.get_run(run_id)
    if run is None:
        raise ValueError("unknown_run")
    if transcript_path is None:
        path = resolve_antigravity_transcript_path(conversation_id, app_data_dir=app_data_dir)
    else:
        _validate_conversation_id(conversation_id)
        path = Path(transcript_path)
    if not attribution or not attribution.strip():
        raise ValueError("attribution must be non-empty")
    start, end = _timestamp(after), _timestamp(before)
    if ((after is not None and start is None) or (before is not None and end is None)
            or (start is not None and end is not None and start > end)):
        raise ValueError("invalid after/before time window")
    if is_reparse_or_symlink(path.parent) or is_reparse_or_symlink(path) or not path.is_file():
        raise ValueError("unsafe or missing transcript file")

    bound = run.get("lifecycle_id")
    lid = lifecycle_id if lifecycle_id is not None else (bound or run_id)
    for key in (conversation_id, phase_id, lid):
        if not isinstance(key, str) or not key or any(c.isspace() for c in key):
            raise ValueError("usage event identifiers cannot be empty or contain whitespace")
    if bound and bound != lid:
        raise ConflictError("run already belongs to another lifecycle")
    _check_usage_lifecycle(ledger, run_id, lid)

    totals = dict.fromkeys(("input_tokens", "cached_input_tokens", "output_tokens", "total_tokens", "net_tokens"), 0)
    matched = recorded_host = recorded_v2 = duplicates = conflicts = incomplete = 0
    with path.open("rb") as stream, closing(ledger._connect()) as conn:
        if lifecycle_id is not None and not bound:
            ledger.set_run_lifecycle_id(run_id, lid)
        for line in stream:
            if not line.endswith(b"\n"):
                break
            try:
                event = json.loads(line)
            except (ValueError, RecursionError):
                continue
            if not isinstance(event, dict) or event.get("type") not in ("PLANNER_RESPONSE", "CHECKPOINT"):
                continue
            step = event.get("step_index")
            if type(step) is not int or step < 0:
                continue
            if (min_step is not None and step < min_step) or (max_step is not None and step > max_step):
                continue
            created = event.get("created_at")
            created_at = created if isinstance(created, str) else ""
            if start is not None or end is not None:
                stamp = _timestamp(created_at)
                if stamp is None or (start is not None and stamp < start) or (end is not None and stamp > end):
                    continue
            matched += 1
            inputs = _tokens(event.get("input_tokens"))
            cached = _tokens(event.get("cache_read_tokens"))
            outputs = _tokens(event.get("output_tokens"))
            if inputs is None or cached is None or outputs is None:
                incomplete += 1
                continue
            reasoning = transcript_reasoning(event.get("thinking_tokens"), outputs)
            event_type = event["type"]
            try:
                call_id = antigravity_host_call_id(conversation_id, step, created_at, event_type)
            except UnicodeEncodeError:  # JSON can contain escaped, unpaired surrogates.
                incomplete += 1
                continue
            status = ledger.record_host_usage_checked(
                run_id, call_id, attribution=attribution, input_tokens=inputs, cached_input_tokens=cached,
                output_tokens=outputs, reasoning_output_tokens=reasoning,
                source="antigravity_checkpoint" if event_type == "CHECKPOINT" else "antigravity_transcript",
            )
            if not status["recorded"] or status["conflict"]:
                conflicts += 1
                continue
            # A replay can fill counters without changing the original attribution.
            stored = conn.execute(
                "SELECT attribution FROM host_usage WHERE run_id=? AND host_call_id=?", (run_id, call_id),
            ).fetchone()
            if stored is None or stored["attribution"] == "unattributed":
                conflicts += 1
                continue
            recorded_host += 1
            if record_v2:
                usage = build_antigravity_host_usage_event(
                    run_id=run_id, lifecycle_id=lid, phase_id=phase_id, conversation_id=conversation_id,
                    step_index=step, host_call_id=call_id, input_tokens=inputs, cached_input_tokens=cached,
                    output_tokens=outputs, reasoning_output_tokens=reasoning,
                )
                if ledger.record_usage_event_with_watermark(usage):
                    recorded_v2 += 1
                else:
                    duplicates += 1
            totals["input_tokens"] += inputs + cached
            totals["cached_input_tokens"] += cached
            totals["output_tokens"] += outputs
            totals["total_tokens"] += inputs + cached + outputs
            totals["net_tokens"] += inputs + outputs
    return {
        "ok": True, "run_id": run_id, "lifecycle_id": lid, "conversation_id": conversation_id,
        "transcript_path": str(path), "matched": matched, "recorded_host_usage": recorded_host,
        "recorded_usage_events": recorded_v2, "skipped_duplicates": duplicates, "skipped_conflicts": conflicts,
        "skipped_incomplete": incomplete, "totals": totals,
    }
