"""Deterministic human-facing projections of ledger rows and runtime snapshots."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

VALID_REF_KINDS = frozenset({"F", "D", "V", "T", "P"})
_PREFIX_LEN = len("OB-F-")
_DEFAULT_HEX = 8
_Row = Mapping[str, Any]


def _exact_float(token: str) -> Decimal | float:
    try:
        return Decimal(token)
    except InvalidOperation:
        return float(token)


def _attempt(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            try:
                value = Decimal(value.strip())
            except InvalidOperation:
                return None
    if isinstance(value, Decimal) and value.is_finite() and (not value or value.adjusted() <= 18):
        if value == value.to_integral_value():
            return int(value)
    return None


def result_attempt_matches(row: _Row, parsed_res: _Row) -> bool:
    """Match the dashboard's exact decimal check, also binding any declared IDs."""
    for key in ("run_id", "task_id"):
        if parsed_res.get(key) not in (None, "", row.get(key)):
            return False
    # Ordinary json.loads can round a fractional attempt to the current integer.
    try:
        raw = json.loads(row.get("result_json") or "{}", parse_float=_exact_float)
    except (TypeError, ValueError, RecursionError):
        raw = None
    source = raw if isinstance(raw, dict) and "attempt" in raw else parsed_res
    if "attempt" not in source:
        return True
    try:
        return _attempt(source["attempt"]) == int(row.get("attempt") or 0)
    except (TypeError, ValueError, OverflowError, InvalidOperation):
        return False


def parse_current_result(row: _Row) -> tuple[dict[str, Any], dict[str, Any], bool]:
    try:
        result = json.loads(row.get("result_json") or "")
    except (TypeError, ValueError, RecursionError):
        return {}, {}, False
    if not result or not isinstance(result, dict) or not result_attempt_matches(row, result):
        return {}, {}, False
    obs, claim = result.get("observed"), result.get("claimed")
    return obs if isinstance(obs, dict) else {}, claim if isinstance(claim, dict) else {}, "attempt" not in result


def canonical_sha256(data: Any) -> str:
    encoded = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def derive_display_ref(kind: str, identity: _Row, *, hex_len: int = _DEFAULT_HEX) -> str:
    if kind not in VALID_REF_KINDS or not 1 <= hex_len <= 64:
        raise ValueError("Invalid display ref kind or length")
    return f"OB-{kind}-{canonical_sha256(dict(identity))[:hex_len].upper()}"


def assign_unique_refs(items: Sequence[tuple[str, _Row]]) -> list[str]:
    full = [derive_display_ref(kind, identity, hex_len=64) for kind, identity in items]
    initial = _PREFIX_LEN + _DEFAULT_HEX
    # Identical identities cannot be separated by length. Distinguish repeated occurrences.
    seen: Counter[str] = Counter()
    for i, ref in enumerate(full):
        seen[ref] += 1
        if seen[ref] > 1:
            suffix = canonical_sha256([ref, seen[ref]]).upper()
            full[i] = ref[:initial] + suffix[_DEFAULT_HEX:]
    refs = [ref[:initial] for ref in full]
    for length in range(initial + 1, _PREFIX_LEN + 65):
        counts = Counter(refs)
        if len(counts) == len(refs):
            break
        refs = [digest[:length] if counts[ref] > 1 else ref for digest, ref in zip(full, refs)]
    if len(set(refs)) != len(refs):
        raise ValueError("Unresolvable display ref collision")
    return refs


def short_display_ref(full_ref: str, all_refs: Iterable[str], *, min_hex: int = 4) -> str:
    others = [ref for ref in all_refs if ref != full_ref]
    for end in range(_PREFIX_LEN + max(1, min_hex), len(full_ref)):
        if not any(ref.startswith(full_ref[:end]) for ref in others):
            return full_ref[:end]
    return full_ref


def derive_finding_key(task_id: str, finding: _Row, *, occurrence_index: int = 0) -> str:
    key = finding.get("finding_key")
    if isinstance(key, str) and key.strip():
        return key.strip()

    def field(name: str) -> str:
        return str(finding.get(name) or "").strip()

    identity = {
        "task_id": task_id,
        "severity": field("severity").lower(),
        "kind": field("kind").lower(),
        "location": field("location"),
        "detail": " ".join(field("detail").split()),
        "criterion_id": field("criterion_id"),
        "occurrence_index": occurrence_index,
    }
    return "ob:f:v1:" + canonical_sha256(identity)


def safe_file_uri(raw_path: str | Path | None) -> str | None:
    if not raw_path or str(raw_path).replace("\\", "/").startswith("//"):
        return None
    try:
        path = Path(raw_path)
        if not path.is_absolute():
            return None
        uri = path.as_uri()
    except (OSError, ValueError, RuntimeError):
        return None
    if not uri.startswith(("file:///", "file://localhost/")) or uri.startswith("file:////") or "%5c" in uri.lower():
        return None
    return uri


def runs_relative_ref(raw_path: str | Path, runs_dir: str | Path) -> str | None:
    try:
        root, target = Path(runs_dir).resolve(), Path(raw_path).resolve()
        return target.relative_to(root).as_posix() if root in target.parents else None
    except (OSError, ValueError, RuntimeError):
        return None


def _fence(text: str, minimum: int) -> str:
    longest = max(map(len, re.findall("`+", text)), default=0)
    return "`" * max(minimum, longest + 1)


def render_literal_block(text: str, *, indent: str = "") -> str:
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    fence = _fence(text, 3)
    return "\n".join(indent + line for line in [fence + "text", *text.split("\n"), fence])


def render_inline_code(text: str) -> str:
    fence = _fence(text, 1)
    if text.startswith(("`", " ")) or text.endswith(("`", " ")):
        text = f" {text} "
    return fence + text + fence


def sanitize_inline_text(text: str) -> str:
    flat = re.sub(r"\r\n?|\n", " ", text)
    return re.sub(r"([\\\[\]<>])", r"\\\1", flat)


def compute_view_id(snapshot_payload: _Row) -> str:
    return "view:" + canonical_sha256(dict(snapshot_payload))[:12]


def truncate_utf8_bytes(text: str, max_bytes: int) -> str:
    raw = text.encode("utf-8", errors="replace")
    if len(raw) <= max_bytes:
        return raw.decode()
    if max_bytes < 3:
        return raw[:max(0, max_bytes)].decode(errors="ignore")
    return raw[:max_bytes - 3].decode(errors="ignore") + "…"


def summarize_run_state(
    *, run: _Row, tasks: Sequence[_Row], pending_decisions: Sequence[_Row],
    review_convergence: _Row | None = None, runtime_checkpoint: _Row | None = None,
    integration_verified: bool | None = None, delivery_ready: bool | None = None,
) -> dict[str, str]:
    """Only counts and fixed labels may cross from untrusted rows into the overview."""
    checkpoint = runtime_checkpoint or {}
    state = checkpoint.get("state", checkpoint)
    if not isinstance(state, Mapping) or any(
        src.get("run_id") and src["run_id"] != run.get("run_id") for src in (checkpoint, state)
    ):
        state = {}
    status = state.get("status") or run.get("status")
    interrupt = state.get("interrupt") or run.get("interrupt")
    raw_status = str(run.get("status") or "").strip().lower()
    applied = "applied" if raw_status == "applied" else (run.get("applied_state") or run.get("status"))
    is_applied_or_applying = str(applied or "").strip().lower() in ("applied", "applying")
    stale_apply_interrupt = (
        isinstance(interrupt, Mapping)
        and interrupt.get("reason") == "apply_confirmation_required"
        and is_applied_or_applying
    )
    effective_interrupt = None if stale_apply_interrupt else interrupt
    reasons = [item.get("reason") for item in pending_decisions]
    if isinstance(effective_interrupt, Mapping):
        reasons.append(effective_interrupt.get("reason"))
    done = sum(t.get("state") in ("accepted", "succeeded", "findings_logged") for t in tasks)
    failed = sum(t.get("state") in ("failed", "interrupted") for t in tasks)
    waiting = sum(t.get("state") == "needs_decision" for t in tasks)
    progress = f"已完成 {done}/{len(tasks)} 项任务"
    if failed:
        progress += f"，失败或中断 {failed} 项"
    elif status == "failed":
        progress += "，运行失败"
    halted = False if is_applied_or_applying else ((review_convergence or {}).get("should_halt") is True)
    repeated = "same_cause_halt" in reasons or status == "same_cause_halt"
    interrupted = bool(effective_interrupt) or (
        status == "interrupted_one_way_door" and not stale_apply_interrupt
    )
    if integration_verified is None and delivery_ready is None:
        verified = state.get("batch_verified", run.get("batch_verified")) is True and not interrupted
    else:
        verified = integration_verified is True
    verification = "批量检查已通过" if verified else "尚未确认检查通过"
    count = len(pending_decisions) or waiting
    pending = f"待人工决策 {count} 项" if count else "暂无待决策事项"
    if repeated:
        pending = "同一原因反复失败，已暂停，需人工处理"
    elif halted:
        pending = "评审未收敛，已暂停，需人工裁决"
    elif "merge_conflict" in reasons:
        pending = "需解决合并冲突"
    elif "apply_confirmation_required" in reasons:
        pending = "等待人工确认应用"
    elif interrupted:
        pending = "运行中断，需人工处理"
    effective_delivery_ready = (
        False if (integration_verified is not None and delivery_ready is None) else delivery_ready
    )
    if applied == "applied":
        delivery = "已应用到主分支"
    elif applied == "applying":
        delivery = "正在应用到主分支"
    elif applied == "rolling_back":
        delivery = "正在回滚"
    elif applied == "rolled_back":
        delivery = "已回滚"
    elif effective_delivery_ready is not None and status in ("completed_needs_review", "completed_ready_for_apply"):
        if verified and effective_delivery_ready is True and not (halted or repeated or interrupted or count or failed):
            delivery = "已就绪，等待应用"
        else:
            delivery = "暂不可应用"
    elif status == "completed_needs_review":
        delivery = "仍需独立评审，暂不可应用"
    elif halted or repeated or interrupted or count or failed:
        delivery = "暂不可应用"
    elif status == "completed_ready_for_apply" and verified:
        delivery = "已就绪，等待应用"
    elif applied == "branch_ready":
        delivery = "已生成集成分支，尚未应用"
    elif applied == "patch_exported":
        delivery = "已导出补丁，尚未应用"
    else:
        delivery = "尚未应用"
    return dict(progress=progress, verification=verification, pending=pending, delivery=delivery)


def _summary_lines(summary: Mapping[str, str]) -> list[str]:
    return [f"{label}：{summary[key]}" for key, label in (
        ("progress", "进度"), ("verification", "验证"), ("pending", "待决策"), ("delivery", "交付")
    )]


def build_reader_brief(
    *, run: _Row, tasks: Sequence[_Row], pending_decisions: Sequence[_Row],
    review_convergence: _Row | None = None, runtime_checkpoint: _Row | None = None, max_bytes: int = 500,
    integration_verified: bool | None = None, delivery_ready: bool | None = None,
) -> str:
    summary = summarize_run_state(
        run=run, tasks=tasks, pending_decisions=pending_decisions,
        review_convergence=review_convergence, runtime_checkpoint=runtime_checkpoint,
        integration_verified=integration_verified, delivery_ready=delivery_ready,
    )
    return truncate_utf8_bytes("；".join(_summary_lines(summary)), max_bytes)


def format_human_summary(
    *, run: _Row, tasks: Sequence[_Row], pending_decisions: Sequence[_Row],
    review_convergence: _Row | None = None, runtime_checkpoint: _Row | None = None,
    next_step: str | None = None, mission_ref: str | None = None,
    integration_verified: bool | None = None, delivery_ready: bool | None = None,
) -> str:
    summary = summarize_run_state(
        run=run, tasks=tasks, pending_decisions=pending_decisions,
        review_convergence=review_convergence, runtime_checkpoint=runtime_checkpoint,
        integration_verified=integration_verified, delivery_ready=delivery_ready,
    )
    lines = _summary_lines(summary)
    if next_step:
        lines.append("下一步：" + sanitize_inline_text(next_step))
    if mission_ref:
        lines.append("任务详情：" + sanitize_inline_text(mission_ref))
    return "\n".join(lines)
