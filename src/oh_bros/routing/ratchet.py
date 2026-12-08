"""Upward-only risk ratchet, deterministic diff scanner and hard delivery gate."""

from __future__ import annotations

import re
from pathlib import Path
from time import perf_counter
from typing import Sequence

from pydantic import BaseModel, Field

from oh_bros.contracts import ObservedReport, RiskLevel, TaskBrief
from oh_bros.storage.sqlite_ledger import Ledger

_RISK_ORDER = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)
_RISK_RANK = {risk: index for index, risk in enumerate(_RISK_ORDER)}

_SKIP_DIRS = {".git", ".venv", "venv", "node_modules", "__pycache__", ".mypy_cache", ".pytest_cache"}

_DEF_RE = re.compile(r"^(?P<indent>\s*)(?:async\s+)?def\s+([A-Za-z_]\w*)\s*\(")
_A1_MARKERS = re.compile(
    r"(@\s*mcp\.tool\b"
    r"|@\s*(?:app|router|blueprint|bp)\.(?:get|post|put|patch|delete|route)\b"
    r"|\badd_argument\s*\("
    r"|@click\.(?:command|group)\b"
    r"|\btyper\.Typer\b)",
    re.IGNORECASE,
)
_A2_RE = re.compile(
    r"(\b(?:threading|asyncio|multiprocessing)\s*\."
    r"|\b(?:RLock|Lock|Semaphore|Condition|Event)\s*\("
    r"|\bre\.compile\s*\("
    r"|\btransactions?\b"
    r"|\b(?:SELECT|INSERT|UPDATE|DELETE|CREATE|ALTER)\b)",
)
_A3_RE = re.compile(
    r"(\bsubprocess\b"
    r"|\bshell\s*=\s*True\b"
    r"|\beval\s*\("
    r"|\bexec\s*\("
    r"|\bos\.remove\b"
    r"|\bos\.unlink\b"
    r"|\bshutil\.rmtree\b"
    r"|\bgit\s+clean\b"
    r"|\bgit\s+reset\s+--hard\b"
    r"|\bchmod\b"
    r"|\bO_NOFOLLOW\b"
    r"|\bsandbox_mode\b"
    r"|\bevaluate_acp_permission\b"
    r"|\bdisable_shell_tools\b)",
)
_A4_BARE_EXCEPT = re.compile(r"^\s*except(?:\s+Exception)?\s*:\s*(?:pass\s*)?$")
_ASSERT_RE = re.compile(r"^\s*assert\b")
_RAISES_RE = re.compile(r"pytest\.raises\s*\(")
_SKIP_RE = re.compile(r"(?:@pytest\.mark\.(?:skip|xfail)\b|pytest\.skip\s*\()")
_IMPORT_RE = re.compile(r"^\s*(?:from\s+([A-Za-z_][\w.]*)\s+import\b|import\s+([A-Za-z_][\w.]*))")


class RatchetEvent(BaseModel):
    trigger_id: str
    old_risk: str
    new_risk: str
    evidence_ref: str = ""
    detail: str = ""


class RatchetOutcome(BaseModel):
    risk_before: RiskLevel
    risk_after: RiskLevel
    events: list[RatchetEvent] = Field(default_factory=list)
    elapsed_ms: float = 0.0
    escalated: bool = False


class DeliveryGateResult(BaseModel):
    allowed: bool
    risk_effective_final: RiskLevel
    required_review_families: int
    delivered_review_families: int
    missing_requirements: list[str] = Field(default_factory=list)


def _next_risk(risk: RiskLevel, steps: int = 1, floor: RiskLevel | None = None) -> RiskLevel:
    index = min(_RISK_RANK[risk] + steps, len(_RISK_ORDER) - 1)
    if floor is not None:
        index = max(index, _RISK_RANK[floor])
    return _RISK_ORDER[index]


def _raise_to(
    current: RiskLevel,
    trigger_id: str,
    events: list[RatchetEvent],
    *,
    floor: RiskLevel,
    detail: str = "",
) -> RiskLevel:
    if _RISK_RANK[floor] <= _RISK_RANK[current]:
        return current
    events.append(RatchetEvent(
        trigger_id=trigger_id, old_risk=current.value, new_risk=floor.value, detail=detail,
    ))
    return floor


def _escalate(
    current: RiskLevel,
    trigger_id: str,
    events: list[RatchetEvent],
    *,
    steps: int = 1,
    floor: RiskLevel | None = None,
    detail: str = "",
) -> RiskLevel:
    candidate = _next_risk(current, steps, floor)
    if _RISK_RANK[candidate] <= _RISK_RANK[current]:
        return current
    events.append(RatchetEvent(
        trigger_id=trigger_id, old_risk=current.value, new_risk=candidate.value, detail=detail,
    ))
    return candidate


def evaluate_runtime_ratchet(
    *,
    current_risk: RiskLevel,
    observed: ObservedReport,
    brief: TaskBrief,
    inner_heal_rounds: int = 0,
    same_cause_triggered: bool = False,
) -> RatchetOutcome:
    started = perf_counter()
    risk = RiskLevel(current_risk)
    events: list[RatchetEvent] = []

    if observed.scope_violations or observed.reverted_violations:
        risk = _escalate(risk, "T1", events, detail="scope/revert violation observed")
    touched = set(observed.diff_files) | set(observed.untracked_files)
    if (brief.max_changed_files is not None and len(touched) > brief.max_changed_files) or len(touched) >= 8:
        risk = _escalate(risk, "T2", events, detail=f"{len(touched)} changed files")
    if observed.added_lines + observed.removed_lines > brief.max_changed_lines:
        risk = _escalate(
            risk, "T3", events,
            detail=f"{observed.added_lines + observed.removed_lines} changed lines > {brief.max_changed_lines}",
        )
    if inner_heal_rounds >= 2 or same_cause_triggered:
        risk = _escalate(risk, "T4", events, detail="repeated inner-heal cause")
    if observed.newly_failed_cases:
        risk = _escalate(risk, "T5", events, detail="newly failing cases")
    if observed.reparse_violations or observed.head_moved:
        risk = _escalate(risk, "T6", events, floor=RiskLevel.HIGH, detail="workspace HEAD moved / reparse failed")
    if observed.test_tampering_detected:
        risk = _escalate(risk, "T7", events, steps=len(_RISK_ORDER), detail="test tampering detected")

    return RatchetOutcome(
        risk_before=RiskLevel(current_risk),
        risk_after=risk,
        events=events,
        elapsed_ms=(perf_counter() - started) * 1000.0,
        escalated=_RISK_RANK[risk] > _RISK_RANK[RiskLevel(current_risk)],
    )


def _parse_diff(diff_text: str) -> tuple[list[str], list[tuple[str, str]], list[tuple[str, str]]]:
    files: list[str] = []
    added: list[tuple[str, str]] = []
    removed: list[tuple[str, str]] = []
    current = ""
    for raw in diff_text.splitlines():
        if raw.startswith("diff --git "):
            parts = raw.split()
            current = parts[3][2:] if len(parts) >= 4 and parts[3].startswith("b/") else ""
            if current and current not in files:
                files.append(current)
            continue
        if raw.startswith(("+++ ", "--- ", "@@")):
            continue
        if raw.startswith("+"):
            added.append((current, raw[1:]))
        elif raw.startswith("-"):
            removed.append((current, raw[1:]))
    return files, added, removed


def _is_test_file(path: str) -> bool:
    normalized = path.replace("\\", "/").lower()
    basename = normalized.rsplit("/", 1)[-1]
    return (
        normalized.startswith("tests/")
        or "/tests/" in normalized
        or bool(re.fullmatch(r"test.*\.py", basename))
        or bool(re.fullmatch(r".*_test\.py", basename))
        or bool(re.fullmatch(r".*test.*\.py", basename))
    )


def _is_code_line(text: str) -> bool:
    stripped = text.strip()
    return bool(stripped) and not stripped.startswith("#")


def _reverse_import_fan_in(project_root: Path, changed_files: Sequence[str]) -> int:
    module_names: set[str] = set()
    changed_paths: set[str] = set()
    for raw in changed_files:
        normalized = raw.replace("\\", "/")
        if not normalized.endswith(".py"):
            continue
        changed_paths.add(normalized.lstrip("./").lower())
        stem = normalized[:-3]
        if stem.endswith("/__init__"):
            stem = stem[: -len("/__init__")]
        parts = [part for part in stem.split("/") if part]
        if parts:
            module_names.add(".".join(parts))
            module_names.add(parts[-1])
    if not module_names:
        return 0
    count = 0
    for path in project_root.rglob("*.py"):
        if any(part in _SKIP_DIRS for part in path.parts):
            continue
        relative = path.relative_to(project_root).as_posix().lower()
        if relative in changed_paths:
            continue
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        matched = False
        for line in text.splitlines():
            match = _IMPORT_RE.match(line)
            if not match:
                continue
            module = match.group(1) or match.group(2) or ""
            if any(
                module == name or module.startswith(f"{name}.")
                or (name == module.rsplit(".", 1)[-1] and "." in module)
                for name in module_names
            ):
                matched = True
                break
        if matched:
            count += 1
    return count


def evaluate_diff_ast_ratchet(
    *,
    current_risk: RiskLevel,
    diff_text: str,
    project_root: Path | None = None,
    changed_files: Sequence[str] | None = None,
) -> RatchetOutcome:
    started = perf_counter()
    risk = RiskLevel(current_risk)
    events: list[RatchetEvent] = []
    parsed_files, added, removed = _parse_diff(diff_text)
    files = list(dict.fromkeys(changed_files)) if changed_files is not None else parsed_files
    changed = [*added, *removed]
    test_files = {path for path, _ in changed if _is_test_file(path)} | {
        path for path in files if _is_test_file(path)
    }

    # A1: public API / signature / exports / route / CLI registration change.
    removed_defs: dict[str, str] = {}
    added_defs: dict[str, str] = {}
    added_public_def = False
    for _, text in removed:
        match = _DEF_RE.match(text)
        if match:
            removed_defs[match.group(2)] = text.strip()
    for _, text in added:
        match = _DEF_RE.match(text)
        if match:
            added_defs[match.group(2)] = text.strip()
            if not text[:1].isspace() and not match.group(2).startswith("_"):
                added_public_def = True
    a1 = added_public_def or any(
        removed_defs[name] != added_defs[name] for name in added_defs.keys() & removed_defs.keys()
    )
    if not a1:
        a1 = any("__all__" in text for _, text in changed) or any(
            _A1_MARKERS.search(text) for _, text in changed
        )
    if a1:
        risk = _raise_to(risk, "A1", events, floor=RiskLevel.HIGH, detail="public API surface changed")

    # A2: concurrency / transaction / SQL / regex change.
    if any(_A2_RE.search(text) for _, text in changed):
        risk = _raise_to(risk, "A2", events, floor=RiskLevel.HIGH, detail="concurrency transaction surface changed")

    # A3: security-execution surface change.
    if any(_A3_RE.search(text) for _, text in changed):
        risk = _raise_to(risk, "A3", events, floor=RiskLevel.HIGH, detail="security/execution surface changed")

    # A4: error-handling / assertion erosion outside test files.
    removed_non_test_assert = any(
        _ASSERT_RE.match(text) and not _is_test_file(path) for path, text in removed
    )
    removed_except = any(path and text.strip().startswith("except") for path, text in removed)
    added_bare_except = any(_A4_BARE_EXCEPT.match(text) for _, text in added)
    if removed_non_test_assert or removed_except or added_bare_except:
        risk = _raise_to(risk, "A4", events, floor=RiskLevel.MEDIUM, detail="error handling/assertion erosion")

    # A5: test weakening.
    a5 = False
    for test_file in test_files:
        test_added = [text for path, text in added if path == test_file]
        test_removed = [text for path, text in removed if path == test_file]
        removed_guards = sum(
            1 for text in test_removed if _ASSERT_RE.match(text) or _RAISES_RE.search(text)
        )
        added_guards = sum(
            1 for text in test_added if _ASSERT_RE.match(text) or _RAISES_RE.search(text)
        )
        if removed_guards > added_guards or any(_SKIP_RE.search(text) for text in test_added):
            a5 = True
            break
    if a5:
        risk = _raise_to(risk, "A5", events, floor=RiskLevel.HIGH, detail="test weakening detected")

    # A6: blast radius / reverse-import fan-in.
    file_count = len(files)
    packages = {path.replace("\\", "/").split("/", 1)[0] for path in files if "/" in path.replace("\\", "/")}
    code_lines = sum(1 for _, text in changed if _is_code_line(text))
    fan_in = _reverse_import_fan_in(project_root, files) if project_root is not None and files else 0
    a6_floor: RiskLevel | None = None
    a6_detail = ""
    if file_count >= 8 or len(packages) >= 3 or fan_in >= 10:
        a6_floor = RiskLevel.HIGH
        a6_detail = f"{file_count} files across {len(packages)} packages, fan-in {fan_in}"
    elif file_count >= 2 or code_lines > 30 or fan_in >= 5:
        a6_floor = RiskLevel.MEDIUM
        a6_detail = f"{file_count} files, {code_lines} changed code lines, fan-in {fan_in}"
    if a6_floor is not None:
        risk = _raise_to(risk, "A6", events, floor=a6_floor, detail=a6_detail)

    return RatchetOutcome(
        risk_before=RiskLevel(current_risk),
        risk_after=risk,
        events=events,
        elapsed_ms=(perf_counter() - started) * 1000.0,
        escalated=_RISK_RANK[risk] > _RISK_RANK[RiskLevel(current_risk)],
    )


def persist_ratchet_events(
    ledger: Ledger,
    *,
    run_id: str,
    task_id: str,
    outcome: RatchetOutcome,
) -> RiskLevel:
    for event in outcome.events:
        ledger.append_risk_ratchet(
            run_id, task_id, event.trigger_id, event.old_risk, event.new_risk, event.evidence_ref, event.detail,
        )
    return RiskLevel(ledger.get_effective_risk(task_id))


def check_delivery_gate(
    *,
    risk_effective_final: RiskLevel,
    delivered_review_families: Sequence[str],
    primary_author_families: Sequence[str],
    review_verdicts: Sequence[str],
    full_verify_passed: bool = True,
    safety_override_reason: str = "",
) -> DeliveryGateResult:
    risk = RiskLevel(risk_effective_final)
    families = [str(family).strip().lower() for family in delivered_review_families]
    authors = {str(family).strip().lower() for family in primary_author_families}
    verdicts = [str(verdict).strip().lower() for verdict in review_verdicts]
    independent = {
        family for family in families if family and family != "unknown" and family not in authors
    }
    required = 1 if risk in (RiskLevel.LOW, RiskLevel.MEDIUM) else 2
    missing: list[str] = []

    if not full_verify_passed:
        missing.append("full verification did not pass")
    if not verdicts:
        missing.append("no review verdicts delivered")
    elif len(verdicts) != len(families):
        missing.append("review verdict count does not match delivered review families")
    if any(verdict != "pass" for verdict in verdicts):
        missing.append("a delivered review verdict was not passing")
    if len(independent) < required:
        waived = risk == RiskLevel.HIGH and bool(safety_override_reason.strip()) and len(independent) >= 1
        if not waived:
            missing.append(f"requires {required} independent review families, delivered {len(independent)}")

    return DeliveryGateResult(
        allowed=not missing,
        risk_effective_final=risk,
        required_review_families=required,
        delivered_review_families=len(independent),
        missing_requirements=missing,
    )
