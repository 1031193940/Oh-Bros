"""Pre-write checks for host-adjudicated bros-bugfix evidence (S0–S4)."""

from __future__ import annotations

from typing import Any


def _present(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _has_fields(record: object, *keys: str) -> bool:
    return isinstance(record, dict) and all(_present(record.get(key)) for key in keys)


def evaluate_diagnosis(
    *,
    baseline: str,
    current_baseline: str,
    investigations: list[dict[str, str]],
    history: dict[str, Any],
    candidates: list[dict[str, str]],
    selected: str,
    challenge: str,
    repair_requested: bool = False,
) -> dict[str, Any]:
    """Return the next stage. Only the host supplies verdicts and explicit repair intent."""
    result: dict[str, Any] = {"cause": "", "kind": "", "constraints": []}

    def decision(action: str, reason: str = "") -> dict[str, Any]:
        return {**result, "action": action, "reasons": [reason] if reason else []}

    if not _present(baseline) or baseline != current_baseline:
        return decision("investigate", "Revalidate the affected evidence against the current baseline.")
    if challenge == "cause_refuted":
        return decision("investigate", "The counterexample invalidates the proposed cause.")

    # Duplicate reports cannot outvote a counterexample or a competing unrefuted hypothesis.
    investigators: set[str] = set()
    supported: set[str] = set()
    refuted: set[str] = set()
    if not isinstance(investigations, list):
        return decision("investigate", "Supply independent investigation reports.")
    for report in investigations:
        if not _has_fields(report, "agent", "hypothesis", "evidence", "falsifier"):
            return decision("investigate", "Supply evidence and a falsification condition for each hypothesis.")
        investigators.add(report["agent"].strip().casefold())
        hypothesis = report["hypothesis"].strip()
        if report.get("verdict") == "supported":
            supported.add(hypothesis)
        elif report.get("verdict") == "refuted":
            refuted.add(hypothesis)
        else:
            return decision("investigate", "Resolve undetermined explanations with a distinguishing check.")
    if len(investigators) < 2 or len(supported) != 1 or supported & refuted:
        return decision("investigate", "Require two independent investigations and one uncontradicted cause.")
    result["cause"] = next(iter(supported))

    if not isinstance(history, dict) or not (_present(history.get("record")) or _present(history.get("gap"))):
        return decision("history", "Cite the historical record or document the gap.")
    constraints = history.get("constraints", [])
    if not isinstance(constraints, list) or not all(map(_present, constraints)):
        return decision("history", "Provide neutral behavioral constraints.")
    result["constraints"] = constraints

    if challenge == "plan_refuted":
        return decision("arena", "Recompare solutions against the verified counterexample.")
    if not isinstance(candidates, list):
        return decision("arena", "Supply competing candidates.")
    choices: dict[str, str] = {}
    for candidate in candidates:
        if not _has_fields(candidate, "family", "tradeoff"):
            return decision("arena", "Document each candidate family and its tradeoff.")
        family = candidate["family"].strip().casefold()
        if family in choices or candidate.get("kind") not in ("root_fix", "mitigation", "workaround", "masking"):
            return decision("arena", "Classify independent candidates from distinct families.")
        choices[family] = candidate["kind"]
    kind = choices.get(selected.strip().casefold()) if _present(selected) else None
    if len(choices) < 2 or not kind or kind == "masking":
        return decision("arena", "Compare at least two families and select a plan that does not mask symptoms.")
    result["kind"] = kind
    if challenge != "pass":
        return decision("interrogate", "Verify counterexamples and minimize the plan before execution.")
    return decision("implement" if repair_requested is True else "report")
