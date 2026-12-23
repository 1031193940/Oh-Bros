"""M3 Wave 1A foundation spec: review policy contract and finding adjudications.

Covers the interfaces consumed by the parallel Wave 2 review slices:

* ``ReviewContractConfig`` defaults and ``.oh-bros.yaml`` loading/validation;
* ``compute_review_policy_digest`` normalization and legacy-empty compatibility;
* the ``finding_adjudications`` SQLite table plus Ledger create/upsert/list/delete and cascade.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from oh_bros.storage import sqlite_ledger
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import (
    ProjectContract,
    ReviewContractConfig,
    compute_review_policy_digest,
    load_project_contract,
)

RUN = "r-m3-wave1a"


def _sql_columns(db: Path, table: str) -> set[str]:
    conn = sqlite3.connect(str(db))
    try:
        return {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    finally:
        conn.close()


def _sql_rows(db: Path, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(query, params).fetchall()]
    finally:
        conn.close()


def _sql_exec(db: Path, query: str, params: tuple[Any, ...] = ()) -> None:
    conn = sqlite3.connect(str(db))
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(query, params)
        conn.commit()
    finally:
        conn.close()


def _ledger_with_run(tmp_path: Path) -> tuple[Ledger, Path]:
    db = tmp_path / "m3-ledger.db"
    ledger = Ledger(db)
    repo = tmp_path / "repo"
    repo.mkdir()
    ledger.ensure_run(RUN, str(repo))
    return ledger, db


def _adjudication(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "finding_key": "review.finding.alpha",
        "disposition": "accepted_risk",
        "rationale": "documented local-only deployment",
        "severity": "high",
        "decided_by": "reviewer",
    }
    payload.update(overrides)
    return payload


# ── Review contract ─────────────────────────────────────────────────────────


def test_review_contract_defaults_preserve_local_trusted_host() -> None:
    review = ReviewContractConfig()
    assert review.threat_model == "local_trusted_host"
    assert review.out_of_scope_assumptions == []

    contract = ProjectContract()
    assert contract.review.threat_model == "local_trusted_host"
    assert contract.review.out_of_scope_assumptions == []


def test_load_project_contract_reads_review_section(tmp_path: Path) -> None:
    (tmp_path / ".oh-bros.yaml").write_text(
        "\n".join(
            [
                "review:",
                "  threat_model: shared_host",
                "  out_of_scope_assumptions:",
                "    - Generated fixtures are disposable",
                "    - Third-party CLI is not covered",
            ]
        ),
        encoding="utf-8",
    )

    contract = load_project_contract(tmp_path)

    assert contract.review.threat_model == "shared_host"
    assert contract.review.out_of_scope_assumptions == [
        "Generated fixtures are disposable",
        "Third-party CLI is not covered",
    ]


def test_project_contract_rejects_unknown_threat_model() -> None:
    with pytest.raises(ValidationError):
        ReviewContractConfig.model_validate({"threat_model": "trusted_but_online"})


# ── Review policy digest ────────────────────────────────────────────────────


def test_review_policy_digest_is_empty_for_untouched_local_trust() -> None:
    contract = ProjectContract()
    assert compute_review_policy_digest(contract) == ""
    assert compute_review_policy_digest(contract, []) == ""
    assert compute_review_policy_digest(contract, [{"rationale": "no finding key"}]) == ""

    whitespace_only = ProjectContract(
        review=ReviewContractConfig(out_of_scope_assumptions=[" ", "\t", ""])
    )
    assert compute_review_policy_digest(whitespace_only) == ""


def test_review_policy_digest_is_deterministic_and_order_independent() -> None:
    first = ProjectContract(
        review=ReviewContractConfig(
            threat_model="shared_host",
            out_of_scope_assumptions=["beta", " alpha ", "alpha", ""],
        )
    )
    second = ProjectContract(
        review=ReviewContractConfig(
            threat_model="shared_host",
            out_of_scope_assumptions=["alpha", "beta"],
        )
    )
    adjudications = [
        {
            "finding_key": " review.finding.b ",
            "disposition": " DEFERRED ",
            "rationale": " next milestone ",
        },
        {
            "finding_key": "review.finding.a",
            "disposition": "Accepted_Risk",
            "rationale": "known local-only risk",
        },
    ]
    reversed_adjudications = list(reversed(adjudications))

    digest = compute_review_policy_digest(first, adjudications)
    assert digest == compute_review_policy_digest(second, adjudications)
    assert digest == compute_review_policy_digest(first, reversed_adjudications)
    assert len(digest) == 12
    assert all(char in "0123456789abcdef" for char in digest)


def test_review_policy_digest_changes_for_each_policy_input() -> None:
    baseline = ProjectContract()
    shared = ProjectContract(review=ReviewContractConfig(threat_model="shared_host"))
    scoped = ProjectContract(
        review=ReviewContractConfig(threat_model="shared_host", out_of_scope_assumptions=["local fixtures"])
    )
    adjudicated = compute_review_policy_digest(
        shared,
        [{"finding_key": "finding.a", "disposition": "deferred", "rationale": "later"}],
    )

    digests = {
        compute_review_policy_digest(dict_contract)
        for dict_contract in (baseline, shared, scoped)
    }
    assert len(digests) == 3
    assert compute_review_policy_digest(shared) != adjudicated
    assert adjudicated != compute_review_policy_digest(
        shared,
        [{"finding_key": "finding.a", "disposition": "deferred", "rationale": "different"}],
    )
    assert adjudicated == compute_review_policy_digest(
        shared,
        [{"finding_key": " finding.a ", "disposition": " Deferred ", "rationale": " later "}],
    )


# ── Finding adjudications ───────────────────────────────────────────────────


def test_finding_adjudications_schema_uses_schema_version_seven(tmp_path: Path) -> None:
    assert sqlite_ledger.SCHEMA_VERSION == 7
    db = tmp_path / "schema.db"
    Ledger(db)

    assert _sql_columns(db, "finding_adjudications") == {
        "id",
        "run_id",
        "finding_key",
        "severity",
        "disposition",
        "rationale",
        "decided_by",
        "created_at",
    }
    assert _sql_rows(
        db,
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'finding_adjudications'",
    ) == [{"name": "finding_adjudications"}]


def test_record_finding_adjudication_upserts_and_lists_sorted(tmp_path: Path) -> None:
    ledger, db = _ledger_with_run(tmp_path)
    _sql_exec(db, "UPDATE runs SET updated_at = ? WHERE run_id = ?", ("2000-01-01T00:00:00+00:00", RUN))

    created = ledger.record_finding_adjudication(RUN, **_adjudication())
    assert created["run_id"] == RUN
    assert created["finding_key"] == "review.finding.alpha"
    assert created["severity"] == "high"
    assert created["disposition"] == "accepted_risk"
    assert created["rationale"] == "documented local-only deployment"
    assert created["decided_by"] == "reviewer"
    assert created["created_at"]
    assert ledger.get_run(RUN)["updated_at"] != "2000-01-01T00:00:00+00:00"  # type: ignore[index]

    ledger.record_finding_adjudication(
        RUN,
        **_adjudication(
            finding_key=" review.finding.alpha ",
            disposition=" Deferred ",
            rationale=" moved to M4 ",
            severity=" LOW ",
            decided_by="maintainer",
        ),
    )
    ledger.record_finding_adjudication(RUN, **_adjudication(finding_key="review.finding.zeta"))

    rows = ledger.list_finding_adjudications(RUN)
    assert [row["finding_key"] for row in rows] == ["review.finding.alpha", "review.finding.zeta"]
    assert len(rows) == 2
    updated = rows[0]
    assert updated["id"] == created["id"]
    assert updated["severity"] == "low"
    assert updated["disposition"] == "deferred"
    assert updated["rationale"] == "moved to M4"
    assert updated["decided_by"] == "maintainer"


def test_record_finding_adjudication_validates_all_inputs(tmp_path: Path) -> None:
    ledger, _ = _ledger_with_run(tmp_path)

    with pytest.raises(ValueError, match="finding_key"):
        ledger.record_finding_adjudication(RUN, **_adjudication(finding_key="   "))
    with pytest.raises(ValueError, match="rationale"):
        ledger.record_finding_adjudication(RUN, **_adjudication(rationale=" \t "))
    with pytest.raises(ValueError, match="disposition"):
        ledger.record_finding_adjudication(RUN, **_adjudication(disposition="ignored"))
    with pytest.raises(ValueError, match="severity"):
        ledger.record_finding_adjudication(RUN, **_adjudication(severity="critical"))

    assert ledger.list_finding_adjudications(RUN) == []


def test_record_finding_adjudication_requires_existing_run(tmp_path: Path) -> None:
    ledger, _ = _ledger_with_run(tmp_path)

    with pytest.raises(KeyError, match="missing-run"):
        ledger.record_finding_adjudication("missing-run", **_adjudication())

    assert ledger.list_finding_adjudications("missing-run") == []


def test_delete_finding_adjudication_strips_key_and_reports_result(tmp_path: Path) -> None:
    ledger, _ = _ledger_with_run(tmp_path)
    for key in ("review.finding.alpha", "review.finding.beta"):
        ledger.record_finding_adjudication(RUN, **_adjudication(finding_key=key))

    assert ledger.delete_finding_adjudication(RUN, " review.finding.alpha ") is True
    assert [row["finding_key"] for row in ledger.list_finding_adjudications(RUN)] == [
        "review.finding.beta"
    ]
    assert ledger.delete_finding_adjudication(RUN, "review.finding.alpha") is False
    assert ledger.delete_finding_adjudication(RUN, "   ") is False


def test_delete_run_cascades_finding_adjudications(tmp_path: Path) -> None:
    ledger, db = _ledger_with_run(tmp_path)
    ledger.record_finding_adjudication(RUN, **_adjudication())

    _sql_exec(db, "DELETE FROM runs WHERE run_id = ?", (RUN,))

    assert ledger.list_finding_adjudications(RUN) == []
    assert _sql_rows(db, "SELECT * FROM finding_adjudications WHERE run_id = ?", (RUN,)) == []
