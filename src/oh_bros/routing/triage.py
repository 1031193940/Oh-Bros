"""Fail-high static pre-triage (signals S1-S7) for task briefs.

The triage stage is deterministic and side-effect free: it only upgrades the caller's risk,
never downgrades it, and marks uncomputable input as uncertain (floored at ``MEDIUM``).
"""

from __future__ import annotations

import re
from fnmatch import fnmatchcase
from pathlib import Path

from pydantic import BaseModel, Field

from oh_bros.contracts import AccessMode, RiskLevel, TaskBrief
from oh_bros.workspace.project_contract import ProjectContract

_RISK_ORDER = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL)

_SENSITIVE_GLOBS = (
    "auth*",
    "crypto*",
    "*secret*",
    "*permission*",
    "hooks*",
    "sandbox*",
    "policy*",
    "router*",
    "integrator*",
    "verifier*",
    "ledger*",
    "contracts.py",
    ".oh-bros.yaml",
    "pyproject.toml",
    "uv.lock",
    "package-lock.json",
    "pnpm-lock.yaml",
    "yarn.lock",
    "cargo.lock",
    "go.sum",
    "poetry.lock",
)

_CONTRACT_CHANGE_RE = re.compile(
    r"\b(?:public\s+api|api\s+schema|schema|migrations?|proto(?:col)?)\b",
    re.IGNORECASE,
)
_CONCURRENCY_EN_RE = re.compile(
    r"\b(?:lock|mutex|race|async|deadlock|transaction|lease|atomic)\w*\b",
    re.IGNORECASE,
)
_CONCURRENCY_ZH = ("死锁", "锁", "并发", "竞态", "原子", "事务", "互斥")
_DESTRUCTIVE_RE = re.compile(
    r"(?:\bdrop\s+(?:table|tables|schema|database|db|column|index)\b"
    r"|\btruncate\s+table\b"
    r"|\brm\s+-rf\b"
    r"|\bdelete\s+all\b"
    r"|\bremove\s+(?:the\s+)?public\s+api\b"
    r"|\b(?:disable|bypass|remove|turn\s+off|skip|ignore|weaken)\s+"
    r"(?:the\s+)?auth(?:entication|orization)?\b"
    r"|\bdisable\b[^.\n]*\b(?:auth|security|checks?)\b"
    r"|\b(?:disable|bypass|remove|turn\s+off|skip|ignore|weaken)\s+"
    r"(?:the\s+)?(?:security|checks?)\b"
    r"|\bbreak\w*\s+migrations?\b)",
    re.IGNORECASE,
)


class TriageSignal(BaseModel):
    signal_id: str
    risk: RiskLevel
    reason: str
    requires_needs_decision: bool = False
    evidence: str = ""


class TriageResult(BaseModel):
    risk_static: RiskLevel
    caller_risk: RiskLevel
    signals: list[TriageSignal] = Field(default_factory=list)
    requires_needs_decision: bool = False
    uncertain: bool = False


def _max_risk(left: RiskLevel, right: RiskLevel) -> RiskLevel:
    return left if _RISK_ORDER.index(left) >= _RISK_ORDER.index(right) else right


def _normalize(path: str) -> str:
    return str(path).replace("\\", "/").strip()


def _declass_component(component: str) -> str:
    """Strip single-character glob character classes: ``[p]olicy.py`` -> ``policy.py``."""
    return re.sub(r"\[([^\[\]])\]", r"\1", component)


def _sensitive_components(path: str) -> list[str]:
    normalized = _normalize(path).lower()
    components: list[str] = []
    for raw in normalized.split("/"):
        if not raw:
            continue
        components.append(raw)
        declassed = _declass_component(raw)
        if declassed != raw:
            components.append(declassed)
    return components


def _is_sensitive_path(path: str) -> bool:
    # `_sensitive_components` unwraps single-character glob classes (`[m]igrations` -> `migrations`)
    # and includes both raw and declassed forms of EVERY component (directories and leaf file).
    components = _sensitive_components(path)
    if "migrations" in components:
        return True
    return any(
        fnmatchcase(component, pattern)
        for component in components
        for pattern in _SENSITIVE_GLOBS
    )


def _is_test_path(path: str) -> bool:
    normalized = _normalize(path).lower()
    basename = normalized.rsplit("/", 1)[-1]
    return (
        normalized.startswith("tests/")
        or "/tests/" in normalized
        or fnmatchcase(basename, "test*.py")
        or fnmatchcase(basename, "*_test.py")
        or fnmatchcase(basename, "*test*.py")
    )


def _is_concrete(path: str) -> bool:
    return not any(char in path for char in "*?[")


def _matches_scope(pattern: str, path: str) -> bool:
    normalized_pattern = _normalize(pattern).lower()
    normalized_path = _normalize(path).lower()
    return fnmatchcase(normalized_path, normalized_pattern) or normalized_path == normalized_pattern


def _has_effective_checks(brief: TaskBrief, contract: ProjectContract | None) -> bool:
    if any((ac.check or "").strip() for ac in brief.acceptance_criteria):
        return True
    if contract is None:
        return False
    verification = contract.verification
    if verification.frozen_checks:
        return True
    targets = [*brief.write_scope, *brief.files]
    return any(
        _matches_scope(pattern, target)
        for gate in verification.path_gates
        for pattern in gate.paths
        for target in targets
    )


def _blast_radius(paths: list[str]) -> tuple[RiskLevel | None, str]:
    concrete = {_normalize(path) for path in paths if path and _is_concrete(_normalize(path))}
    broad = any("**" in _normalize(path) for path in paths)
    packages = {path.split("/", 1)[0] for path in concrete if "/" in path}
    if len(concrete) >= 8 or len(packages) >= 3:
        return RiskLevel.HIGH, f"{len(concrete)} files across {len(packages)} top-level packages"
    if len(concrete) >= 5 or len(packages) >= 2 or broad:
        return RiskLevel.MEDIUM, f"{len(concrete)} files across {len(packages)} top-level packages"
    return None, ""


def triage_task_brief(
    brief: TaskBrief,
    *,
    project_root: Path | None = None,
    contract: ProjectContract | None = None,
) -> TriageResult:
    """Apply every deterministic S1-S7 signal and return the final static risk."""
    caller_risk = brief.risk
    risk_static = caller_risk
    signals: list[TriageSignal] = []
    uncertain = False
    scope = [*brief.write_scope, *brief.files]
    text = f"{brief.goal}\n{brief.background}"

    def add(signal_id: str, risk: RiskLevel, reason: str, *, needs_decision: bool = False, evidence: str = "") -> None:
        nonlocal risk_static
        signals.append(TriageSignal(
            signal_id=signal_id, risk=risk, reason=reason,
            requires_needs_decision=needs_decision, evidence=evidence,
        ))
        risk_static = _max_risk(risk_static, risk)

    if brief.access == AccessMode.WRITE:
        sensitive = sorted({_normalize(path) for path in scope if _is_sensitive_path(_normalize(path))})
        if sensitive:
            add("S1", RiskLevel.HIGH, "Sensitive path is inside the write scope.", evidence=", ".join(sensitive[:5]))

        contract_change = brief.allow_dependency_changes or bool(_CONTRACT_CHANGE_RE.search(text))
        if contract_change:
            add("S2", RiskLevel.HIGH, "Contract, schema or dependency change requested.", evidence=brief.goal[:120])

        concurrent = bool(_CONCURRENCY_EN_RE.search(f"{text}\n{brief.extra_instructions}")) or any(
            token in f"{text}\n{brief.extra_instructions}" for token in _CONCURRENCY_ZH
        )
        if concurrent:
            elevated = bool(sensitive) or contract_change
            add(
                "S3",
                RiskLevel.HIGH if elevated else RiskLevel.MEDIUM,
                "Concurrency/transaction keywords detected." + (" Combined with S1/S2." if elevated else ""),
            )

        blast_risk, blast_evidence = _blast_radius(scope)
        if blast_risk is not None:
            add("S4", blast_risk, "Write scope blast radius exceeds the lane budget.", evidence=blast_evidence)

        if not _has_effective_checks(brief, contract):
            add("S5", RiskLevel.MEDIUM, "Write task has no effective acceptance checks.")

    if brief.access == AccessMode.WRITE and project_root is not None:
        missing_target = False
        test_covered = any(_is_test_path(path) for path in [*brief.write_scope, *brief.frozen_paths])
        for raw_path in brief.write_scope:
            normalized = _normalize(raw_path)
            if not normalized or not _is_concrete(normalized):
                continue
            if any(ord(char) < 32 for char in normalized):
                uncertain = True
                add("U1", RiskLevel.MEDIUM, "Write scope path is not computable on this host.", evidence=repr(raw_path))
                break
            try:
                if not (Path(project_root) / normalized).exists():
                    missing_target = True
            except (OSError, ValueError) as error:
                uncertain = True
                add("U1", RiskLevel.MEDIUM, "Write scope path is not computable on this host.", evidence=str(error))
                break
        if missing_target and not test_covered:
            add(
                "S6",
                RiskLevel.MEDIUM,
                "New module target is not baselined and no test file accompanies it.",
                evidence=", ".join(path for path in brief.write_scope if _is_concrete(path))[:160],
            )

    if _DESTRUCTIVE_RE.search(text):
        add(
            "S7",
            RiskLevel.HIGH,
            "Irreversible destructive or security-boundary operation requested.",
            needs_decision=True,
            evidence=brief.goal[:120],
        )

    if uncertain:
        risk_static = _max_risk(risk_static, RiskLevel.MEDIUM)
    return TriageResult(
        risk_static=risk_static,
        caller_risk=caller_risk,
        signals=signals,
        requires_needs_decision=any(signal.requires_needs_decision for signal in signals),
        uncertain=uncertain,
    )
