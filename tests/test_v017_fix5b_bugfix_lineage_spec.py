"""Bugfix review history, snapshot isolation and delivery fencing with real SQLite and Git."""

import hashlib
import os
from pathlib import Path

import pytest
from test_bugfix_workflow_spec import _diagnosis, _finish

from oh_bros.contracts import DecisionKind, ObservedReport, TaskBrief, VerificationCheckResult
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import handoff
from oh_bros.quality.blind_review import build_blind_review_pack
from oh_bros.quality.bugfix import evaluate_request
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.isolation import compute_workspace_diff_sha256
from oh_bros.workspace.snapshot_evidence import _git, _git_revision, export_task_patch_git


@pytest.fixture
def candidate(tmp_path):
    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-b", "main")
    _git(root, "config", "core.autocrlf", "false")
    _git(root, "config", "core.hooksPath", os.devnull)
    source = root / "logic.py"
    original = b"def valid(value): return value > 0\n"
    source.write_bytes(original)
    _git(root, "add", "logic.py")
    tree = _git(root, "write-tree").strip().decode()
    base = _git(root, "-c", "user.name=Test", "-c", "user.email=test@example.com",
                "commit-tree", tree, "-m", "base").strip().decode()
    _git(root, "update-ref", "HEAD", base)
    common = dict(run_id="r-fix", project_root=str(root), base_commit=base, model=None, effort="high", tier="flagship")
    row, _ = ledger.prepare_task(
        **common, request_id="fix", agent_id="codex", family="openai",
        brief=TaskBrief(goal="allow zero", role="implement", access="write", task_profile="bugfix",
                        write_scope=["logic.py"]),
    )
    tid = row["task_id"]
    patch = paths.runs_dir / "r-fix" / "tasks" / tid / "a1" / "diff.patch"
    source.write_bytes(b"def valid(value): return value >= 0\n")
    assert export_task_patch_git(root, base, patch)
    _finish(ledger, row, ObservedReport(
        agent_id="codex", family="openai", cwd=str(root), exit_code=0, duration_s=1,
        diff_artifact_ref=str(patch), diff_files=["logic.py"], diff_sha256=compute_workspace_diff_sha256(root, ["logic.py"]),
        checks=[VerificationCheckResult(id="spec-zero", cmd="python probe.py", passed=True, exit_code=0, kind="behavioral")],
    ))
    source.write_bytes(original)
    pack = build_blind_review_pack("r-fix", target=tid, ledger=ledger, paths=paths)

    def review(target, name, digest=pack.diff_sha256, family="anthropic", verdict="pass"):
        reader, _ = ledger.prepare_task(
            **common, request_id=name, agent_id="claude-code", family=family,
            brief=TaskBrief(role="verify_review", goal="check zero", review_target=target),
        )
        _finish(ledger, reader, ObservedReport(
            agent_id="claude-code", family=family, cwd=str(root), exit_code=0, duration_s=1,
            review_target=target, review_verdict=verdict, review_coverage_ok=True, diff_sha256=digest,
            spec_digest=pack.spec_digest, contract_sha256=pack.contract_sha256, review_policy_digest=pack.review_policy_digest,
        ))

    review(tid, "current")
    digest = hashlib.sha256(patch.read_bytes()).hexdigest()
    request = dict(
        diagnosis=dict(_diagnosis(), baseline=base, current_baseline=base, repair_requested=True),
        reproduction=dict(expected="zero rejected", output="AssertionError: zero rejected", exit_code=1),
        task_id=tid, attempt=1, patch_sha256=digest, changes={"logic.py": ["allow zero"]},
        verification={"candidate_id": digest, "passed": ["probe"]},
        delivery={"branch": "bugfix/zero", "destination": str(tmp_path / "delivery")},
    )
    return ledger, request, root, patch, review


def _snapshot(ledger, request):
    return ledger.bugfix_evaluation_snapshot(request["task_id"], regression_test_paths=(), expected_check_ids=())


@pytest.mark.parametrize("mutation", ["superseded_by='other'", "integrated=1", "supersedes_task_id=task_id",
                                      "supersedes_task_id='missing'"])
def test_ineligible_or_broken_lineage_fails_closed(candidate, mutation):
    ledger, request, *_ = candidate
    with ledger._tx(immediate=True) as conn:
        conn.execute(f"UPDATE tasks SET {mutation} WHERE task_id=?", (request["task_id"],))
    with pytest.raises(ConflictError):
        _snapshot(ledger, request)


def test_unreadable_contract_cannot_match_recorded_review(candidate, monkeypatch):
    ledger, request, *_ = candidate
    with ledger._tx() as conn:
        updated = conn.execute(
            """UPDATE tasks SET result_json=json_set(result_json, '$.observed.contract_sha256', 'unreadable')
               WHERE role='verify_review'"""
        )
        assert updated.rowcount == 1
    monkeypatch.setattr("oh_bros.quality.blind_review.compute_contract_sha256", lambda root: "unreadable")
    result = evaluate_request(request, deliver=False)
    assert result["action"] == "stop"
    assert result["resolved"] is False
    assert "unreadable_project_contract" in result["reasons"]


def test_evidence_and_risk_share_one_read_transaction(candidate, monkeypatch):
    ledger, request, *_ = candidate
    other = Ledger(ledger.db_path)
    original = ledger._assert_accept_evidence
    seq = ledger.latest_context_change_seq("r-fix")

    def during_gate(conn, row, **kwargs):
        assert conn.in_transaction
        other.append_risk_ratchet("r-fix", row["task_id"], "test", "medium", "high")
        other.record_decision(run_id="r-fix", task_id=row["task_id"], expected_revision=row["revision"],
                              decision=DecisionKind.CANCEL)
        original(conn, row, **kwargs)

    monkeypatch.setattr(ledger, "_assert_accept_evidence", during_gate)
    snapshot = _snapshot(ledger, request)
    assert snapshot["effective_risk"] == "medium" and snapshot["context_seq"] == seq
    assert other.get_task(request["task_id"])["state"] == "cancelled"
    assert other.get_effective_risk(request["task_id"]) == "high"


@pytest.mark.parametrize("limit", [5, 8])
def test_superseded_reviews_count_once_but_cannot_supply_current_verdict(candidate, limit):
    ledger, request, root, _, review = candidate
    tid = request["task_id"]
    old, _ = ledger.prepare_task(
        run_id="r-fix", project_root=str(root), request_id="earlier", agent_id="codex", family="openai",
        model=None, effort="high", brief=TaskBrief(goal="first", access="write", task_profile="bugfix", write_scope=["old.py"]),
    )
    prior = old["task_id"]
    review(prior, "same-digest", verdict="fail")
    review(prior, "duplicate")
    review(prior, "second-family", family="google")
    for i in range(limit - 3):
        review(prior, f"earlier-{i}", digest=f"{i:064x}")
    ledger.record_decision(run_id="r-fix", task_id=prior, expected_revision=old["revision"],
                           decision=DecisionKind.SUPERSEDE, superseded_by=tid)
    if limit == 8:
        ledger.append_risk_ratchet("r-fix", tid, "test", "medium", "high")
    result = evaluate_request(request | {"changes": {}})
    assert result["rounds"] == limit and result["review"] == "Pass"
    assert result["action"] == "stop" and f"({limit}/{limit})" in result["reasons"][-1]


@pytest.mark.parametrize("mutation", ["superseded_by='replacement'", "state='cancelled'", "revision=revision+1",
                                      "integrated=1", "intent_revision=intent_revision+1"])
def test_staged_git_delivery_is_removed_on_cas_loss(candidate, mutation, monkeypatch):
    ledger, request, root, *_ = candidate
    destination = Path(request["delivery"]["destination"])
    commit = Ledger.commit_bugfix_delivery_cas

    def race(self, **kwargs):
        assert (destination / "logic.py").is_file()
        with ledger._tx(immediate=True) as conn:
            if mutation.startswith("intent_revision"):
                conn.execute(f"UPDATE runs SET {mutation}")
            else:
                conn.execute(f"UPDATE tasks SET {mutation} WHERE task_id=?", (request["task_id"],))
        return commit(self, **kwargs)

    monkeypatch.setattr(Ledger, "commit_bugfix_delivery_cas", race)
    result = evaluate_request(request, deliver=True)
    assert result["action"] == "stop" and not result["resolved"]
    assert "changed during bugfix delivery" in result["reasons"][0]
    assert not destination.exists() and not _git(root, "branch", "--list", "bugfix/zero")
    assert _git(root, "worktree", "list", "--porcelain").count(b"worktree ") == 1
    assert not any(r["entity_kind"] == "bugfix_delivery" for r in ledger.list_context_changes("r-fix"))


def test_single_nofollow_read_pins_delivery_and_audits_success(candidate, monkeypatch):
    ledger, request, root, patch, _ = candidate
    read = handoff._read_patch_bytes_nofollow
    calls = []

    def replace_after_read(path, **kwargs):
        calls.append(path)
        data = read(path, **kwargs)
        patch.write_bytes(b"changed after read")
        return data

    monkeypatch.setattr(handoff, "_read_patch_bytes_nofollow", replace_after_read)
    result = evaluate_request(request, deliver=True)
    assert result["resolved"] and calls == [patch]
    directory = Path(result["delivery"]["directory"])
    assert _git_revision(root) == _git_revision(directory)
    assert b">= 0" in (directory / "logic.py").read_bytes()
    audits = [r for r in ledger.list_context_changes("r-fix") if r["entity_kind"] == "bugfix_delivery"]
    assert len(audits) == 1 and audits[0]["change_kind"] == "bugfix_delivered"
    assert audits[0]["entity_id"] == request["task_id"]


def test_linked_patch_rejected_even_when_digest_matches(candidate, monkeypatch):
    _, request, _, patch, _ = candidate
    is_link = handoff._is_link
    monkeypatch.setattr(handoff, "_is_link", lambda path: path == patch or is_link(path))
    result = evaluate_request(request, deliver=True)
    assert result["action"] == "stop" and not result["resolved"] and "symlink" in result["reasons"][0]


def test_p4_lock_serializes_handoffs_and_rejects_stale_preflight(candidate):
    ledger, request, root, *_ = candidate
    tid = request["task_id"]
    fence = dict(run_id="r-fix", task_id=tid, expected_revision=ledger.get_task(tid)["revision"],
                 expected_intent_revision=ledger.get_run_intent_revision("r-fix"))
    with ledger._bugfix_p4_lock(root, **fence):
        with pytest.raises(ConflictError, match="busy"), ledger._bugfix_p4_lock(root, **fence):
            pytest.fail("second delivery entered the lock")
    ledger.record_decision(run_id="r-fix", task_id=tid, expected_revision=fence["expected_revision"],
                           decision=DecisionKind.CANCEL)
    with pytest.raises(ConflictError, match="changed"), ledger._bugfix_p4_lock(root, **fence):
        pytest.fail("stale delivery reached the client")
    assert ledger.get_apply_lock(root) is None
