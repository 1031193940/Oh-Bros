"""Project contract (`.oh-bros.yaml`) loader with zero-config lockfile auto-detection."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from oh_bros.contracts import (
    CheckKind as CheckKind,
    CheckMode as CheckMode,
    DEFAULT_PROTECTED_PATHS as DEFAULT_PROTECTED_PATHS,
    FrozenCheckSpec as FrozenCheckSpec,
    HydrationConfig as HydrationConfig,
    NodeHydrationConfig as NodeHydrationConfig,
    PathGateSpec as PathGateSpec,
    ProjectContract as ProjectContract,
    PythonHydrationConfig as PythonHydrationConfig,
    ReviewContractConfig as ReviewContractConfig,
    RustHydrationConfig as RustHydrationConfig,
    ThreatModel as ThreatModel,
    ToolBudgetConfig as ToolBudgetConfig,
    VerificationConfig as VerificationConfig,
)
from oh_bros.paths import load_yaml_file

def compute_review_policy_digest(
    contract: ProjectContract,
    adjudications: Sequence[Mapping[str, Any]] = (),
) -> str:
    """Return a stable digest binding the review threat model and adjudications.

    An untouched local-trust contract intentionally hashes to the empty string so
    existing projects keep their legacy ``spec_digest`` values byte-for-byte.
    """
    out_of_scope = sorted(
        {
            str(assumption).strip()
            for assumption in contract.review.out_of_scope_assumptions
            if str(assumption).strip()
        }
    )
    adj_items = sorted(
        (
            str(adjudication.get("finding_key") or "").strip(),
            str(adjudication.get("disposition") or "").strip().casefold(),
            str(adjudication.get("rationale") or "").strip(),
        )
        for adjudication in adjudications
        if isinstance(adjudication, Mapping)
        and str(adjudication.get("finding_key") or "").strip()
    )
    if contract.review.threat_model == "local_trusted_host" and not out_of_scope and not adj_items:
        return ""
    payload = {
        "threat_model": contract.review.threat_model,
        "out_of_scope_assumptions": out_of_scope,
        "adjudications": adj_items,
    }
    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:12]


def load_project_contract(project_root: Path) -> ProjectContract:
    """Load `<project_root>/.oh-bros.yaml` if present, else return sensible auto-detected defaults."""
    for fname in (".oh-bros.yaml", ".oh-bros.yml"):
        p = project_root / fname
        if p.exists() and p.is_file():
            raw = load_yaml_file(p)
            # verification.shareable_pytest_subsets comes from the YAML pinned by compute_contract_sha256.
            contract = ProjectContract.model_validate(raw)
            contract.source_path = str(p)
            return contract
    return ProjectContract()
