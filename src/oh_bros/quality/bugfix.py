"""Local host checks for /bros-bugfix. No dispatch, writer acceptance or integration."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

from oh_bros.paths import resolve_paths
from oh_bros.quality.bugfix_diagnosis import evaluate_diagnosis
from oh_bros.quality.independence import collect_target_author_families, evaluate_reviewer_independence, normalize_family
from oh_bros.recursion_guard import check_recursion_guard

if TYPE_CHECKING:
    from oh_bros.contracts import TaskExecutionResult


def _confirmed_failure(proof: dict[str, Any]) -> bool:
    """Do not reinterpret an unsuccessful test setup as non-executable evidence."""
    expected = proof.get("expected", "").strip()
    if "exit_code" in proof or "output" in proof:
        from oh_bros.check_rules import _excerpt_is_zero_test_only
        from oh_bros.quality.verifier import is_clean_red_exit

        output, code = proof.get("output", ""), proof.get("exit_code")
        return bool(
            expected and isinstance(output, str) and expected in output and type(code) is int
            and not _excerpt_is_zero_test_only(output) and is_clean_red_exit(code, output)
        )
    return (
        proof.get("kind") in {"capture", "device", "asset", "trace", "code", "performance"}
        and proof.get("confirmed") is True
        and all(isinstance(proof.get(field), str) and proof[field].strip()
                for field in ("source", "limits", "expected", "observed"))
        and expected != proof["observed"].strip()
    )


def _reviews(
    tasks: list[dict[str, Any]], writer: TaskExecutionResult, *, run_row: dict[str, Any], digest: str, review_digest: str,
    spec_digest: str, contract_digest: str, policy_digest: str, decisions: dict[str, Any], lineage_ids: set[str],
) -> tuple[list[dict[str, Any]], int]:
    """Use the engine's observed verdicts. Only attribution and proof come from the host."""
    from oh_bros.contracts import TaskBrief, TaskExecutionResult
    from oh_bros.quality.review_orchestrator import review_evidence_trusted

    authors = collect_target_author_families(tasks, target=writer.task_id)
    reviews = []
    rounds: set[tuple[str, str, str]] = set()
    for task in tasks:
        if task["role"] != "verify_review":
            continue
        brief = TaskBrief.model_validate_json(task["brief_json"])
        target = brief.review_target
        if not target or target not in lineage_ids:
            continue
        if target == writer.task_id and task["state"] in {"prepared", "queued", "running", "interrupted", "needs_decision"}:
            raise ValueError("Candidate review still pending")
        if not task["result_json"]:
            continue
        result = TaskExecutionResult.model_validate_json(task["result_json"])
        observed = result.observed
        rounds.add((target, observed.diff_sha256, normalize_family(observed.family)))
        if target != writer.task_id or observed.diff_sha256 != review_digest:
            continue
        # A replacement may supply missing coverage. Never drop unresolved evidence.
        if (task["state"] in {"superseded", "cancelled"} and not result.claimed.findings
                and observed.review_verdict != "fail"):
            continue
        if observed.review_target != writer.task_id:
            raise ValueError("Candidate review target mismatch")
        qualified = (
            task["state"] in {"succeeded", "findings_logged", "accepted"}
            and result.attempt == task["attempt"] and result.task_id == task["task_id"]
            and result.run_id == writer.run_id
            and evaluate_reviewer_independence(
                task_family=task["family"], observed_family=observed.family, author_families=authors,
                observed_independence=observed.review_independence, require_non_empty_authors=True,
                reviewer_families=observed.author_families,
            ).independent
            and review_evidence_trusted(
                brief=brief, task_row=task, observed=observed.model_dump(), run_row=run_row,
            )[0] and not brief.review_paths
            and observed.spec_digest == spec_digest and observed.contract_sha256 == contract_digest
            and observed.review_policy_digest == policy_digest
        )
        annotations = decisions.get(result.task_id, [])
        findings = []
        for position, finding in enumerate(result.claimed.findings):
            annotation = annotations[position] if position < len(annotations) else {}
            findings.append(dict(finding.model_dump(), origin=annotation.get("origin"), evidence=annotation.get("evidence")))
        reviews.append(dict(
            candidate_id=digest, family=observed.family, tier=task["tier"], effort=task["effort"],
            task_family=task["family"], review_independence=observed.review_independence,
            reviewer_families=observed.author_families,
            verdict=observed.review_verdict, coverage_ok=qualified, findings=findings,
        ))
    return reviews, len(rounds)


def _discard_git_delivery(root: Path, directory: Path, branch: str, base: str, raw: bytes) -> None:
    """Only remove the staged worktree if it still contains exactly our changes."""
    from oh_bros.workspace.bugfix_git import _NO_HOOKS
    from oh_bros.workspace.snapshot_evidence import _DIFF_OPTIONS, _checked_worktree, _git, _git_revision

    _checked_worktree(directory, root)
    ref = f"refs/heads/{branch}"
    if (_git_revision(directory) != base or _git(directory, "symbolic-ref", "HEAD").rstrip() != os.fsencode(ref)
            or _git(directory, "ls-files", "--others", "--modified", "-z")
            or _git(directory, "diff", *_DIFF_OPTIONS, "--cached", base, "--") != raw):
        raise ValueError(f"Stale delivery changed during cleanup. Preserved for inspection: {directory}")
    _git(root, *_NO_HOOKS, "worktree", "remove", "--force", "--", str(directory))
    _git(root, *_NO_HOOKS, "update-ref", "-d", ref, base)


def _candidate(request: dict[str, Any], deliver: bool) -> dict[str, Any]:
    from oh_bros.check_rules import compute_spec_digest
    from oh_bros.contracts import normalize_task_profile
    from oh_bros.quality.blind_review import compute_contract_sha256, compute_patch_diff_sha256
    from oh_bros.quality.bugfix_review import evaluate_bugfix_review
    from oh_bros.quality.handoff import _read_patch_bytes_nofollow
    from oh_bros.quality.verifier import merge_effective_checks
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.workspace.isolation import compute_workspace_diff_sha256
    from oh_bros.workspace.project_contract import compute_review_policy_digest, load_project_contract
    from oh_bros.workspace.scope_lock import path_matches_any
    from oh_bros.workspace.snapshot_evidence import _is_safe_repo_rel, _sha256, _snapshot_diff

    paths = resolve_paths()
    if not paths.db_path.is_file():
        raise ValueError("Missing Oh-Bros ledger")
    ledger = Ledger(paths.db_path)
    evidence = ledger.bugfix_evaluation_snapshot(
        request["task_id"], regression_test_paths=(), expected_check_ids=(),
        load_contract=load_project_contract,
        resolve_checks=lambda brief, contract: merge_effective_checks(
            brief.acceptance_criteria, contract, scope_paths=brief.write_scope,
            allow_frozen_path_updates=brief.allow_frozen_path_updates,
        )[0],
    )
    row, run = evidence["writer_row"], evidence["run_row"]
    if row["attempt"] != request["attempt"]:
        raise ValueError("Expected the latest successful unintegrated writer attempt")
    brief, writer = evidence["brief"], evidence["writer"]
    if brief.role != "implement" or brief.access != "write" or normalize_task_profile(brief.task_profile) != "bugfix":
        raise ValueError("A scoped bugfix writer is required")
    observed = writer.observed
    if writer.task_id != row["task_id"] or writer.run_id != run["run_id"]:
        raise ValueError("Candidate does not belong to this run")
    root = Path(run["project_root"])
    base = run.get("base_commit")
    if base and (request["diagnosis"]["baseline"] != base or row.get("base_commit_used") not in (None, "", base)):
        raise ValueError("Revalidate the diagnosis on the candidate base commit")
    files = sorted(set(observed.diff_files + observed.untracked_files))
    if (not files or not observed.diff_sha256 or observed.scope_violations or observed.newly_failed_cases
            or any(not _is_safe_repo_rel(name) or not path_matches_any(name, brief.write_scope) for name in files)):
        raise ValueError("Missing, out-of-scope or regressing changes")
    run_dir = paths.runs_dir / writer.run_id
    patch = run_dir / "tasks" / writer.task_id / f"a{writer.attempt}" / "diff.patch"
    if patch != Path(str(observed.diff_artifact_ref)):
        raise ValueError("Unexpected candidate artifact")
    raw = _read_patch_bytes_nofollow(patch, boundary=paths.runs_dir)
    digest = hashlib.sha256(raw).hexdigest()
    if not raw or request["patch_sha256"] != digest:
        raise ValueError("Changed candidate patch. Recheck minimality, tests and review.")
    # Blind review uses normalized text chunks. Delivery also pins the original bytes.
    text = raw.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
    contract_digest = compute_contract_sha256(root) or "none"
    if contract_digest == "unreadable":
        raise ValueError("unreadable_project_contract")
    reviews, rounds = _reviews(
        evidence["all_run_tasks"], writer, run_row=run, digest=digest, review_digest=compute_patch_diff_sha256(text, files),
        lineage_ids=set(evidence["lineage_ids"]),
        spec_digest=compute_spec_digest([brief]),
        contract_digest=contract_digest,
        policy_digest=compute_review_policy_digest(evidence["contract"], evidence["adjudications"]),
        decisions=request.get("decisions", {}),
    )
    result = evaluate_bugfix_review(
        candidate_id=digest, risk=evidence["effective_risk"],
        authors=sorted(collect_target_author_families([row], target=writer.task_id)),
        reviews=reviews, changes=request.get("changes", {}),
        changed_files=files, checks_passed=bool(observed.checks) and all(check.passed for check in observed.checks),
        verification=request.get("verification", {}), round_count=rounds,
        scope_growth=request.get("scope_growth", False), stop_reason=request.get("stop_reason", ""),
    )
    result.update(rounds=rounds, patch_sha256=digest, resolved=False)
    if not deliver or result["action"] != "deliver":
        return result
    delivery = request["delivery"]
    fence = dict(run_id=writer.run_id, task_id=writer.task_id, expected_revision=row["revision"],
                 expected_intent_revision=run["intent_revision"])
    stale = "Writer or run intent changed during bugfix delivery"
    if base:
        from oh_bros.workspace.bugfix_git import deliver_git_fix

        destination = Path(delivery["destination"])
        if not destination.is_absolute():
            raise ValueError("Git destination must be an absolute path")
        # The Git helper accepts a path. Never reopen the worker-controlled artifact.
        with TemporaryDirectory() as scratch:
            frozen = Path(scratch) / "reviewed.patch"
            frozen.write_bytes(raw)
            directory = deliver_git_fix(root, base_commit=base, reviewed_patch=frozen, reviewed_sha256=digest,
                                        branch=delivery["branch"], destination=destination,
                                        expected_files=files, expected_content_sha256=observed.diff_sha256)
            committed = False
            try:
                committed = ledger.commit_bugfix_delivery_cas(**fence)
                if not committed:
                    raise ValueError(stale)
            finally:
                if not committed:
                    _discard_git_delivery(root, directory, delivery["branch"], base, raw)
        result["delivery"] = {"directory": str(directory), "branch": delivery["branch"], "committed": False}
    else:
        from oh_bros.workspace.bugfix_perforce import deliver_p4_bugfix

        if delivery.get("client_authorized") is not True:
            raise ValueError("P4 client write permission required")
        baseline, snapshot = run_dir / "baseline_snapshot", Path(observed.cwd)
        if (not baseline.is_dir() or compute_workspace_diff_sha256(snapshot, files) != observed.diff_sha256
                or _snapshot_diff(baseline, snapshot, files) != raw):
            raise ValueError("Candidate snapshot changed after verification")
        manifest = {}
        for name in files:
            before, after = _sha256(baseline / name), _sha256(snapshot / name)
            manifest[name] = {"baseline_sha256": before, "new_sha256": after,
                              "op": "add" if before is None else "delete" if after is None else "modify"}
        # Validate content after pinning the manifest that P4 will enforce on each file.
        if compute_workspace_diff_sha256(snapshot, files) != observed.diff_sha256:
            raise ValueError("Candidate snapshot changed after verification")
        with ledger._bugfix_p4_lock(root, **fence):
            receipt = deliver_p4_bugfix(root, snapshot, manifest, client_name=delivery["client"], moves=delivery.get("moves"))
            result["delivery"] = receipt
            if not receipt["ok"]:
                result.update(action="stop", reasons=[receipt["error"]])
            elif not ledger.commit_bugfix_delivery_cas(**fence):
                result.update(action="stop", reasons=[stale])
    return result


def evaluate_request(request: dict[str, Any], *, deliver: bool = False) -> dict[str, Any]:
    """Host-owned judgments enter here. A preview never creates a worktree or CL."""
    try:
        if reason := check_recursion_guard():
            raise ValueError(reason)
        decision = evaluate_diagnosis(**request["diagnosis"])
        if decision["action"] != "implement":
            return decision
        if not _confirmed_failure(request.get("reproduction", {})):
            return {"action": "investigate", "reasons": ["Missing confirmed pre-fix failure evidence"]}
        if "task_id" not in request:
            return decision
        result = _candidate(request, deliver)
        result["resolved"] = bool(
            deliver and result["action"] == "deliver" and decision["kind"] == "root_fix"
            and result["verification"] == "Verified" and result.get("delivery")
        )
        return {**decision, **result}
    except (ValueError, TypeError, KeyError, AttributeError, OSError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        return {"action": "stop", "resolved": False, "reasons": [str(exc)]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deliver", action="store_true", help="hand off a qualifying reviewed candidate locally")
    parser.add_argument("--example", action="store_true", help="print a host evidence template without side effects")
    args = parser.parse_args()
    if args.example:
        print(json.dumps({
            "diagnosis": {
                "baseline": "Git SHA or P4 baseline", "current_baseline": "Git SHA or P4 baseline", "repair_requested": False,
                "investigations": [
                    {"agent": "A", "hypothesis": "input", "evidence": "trace", "falsifier": "valid input", "verdict": "refuted"},
                    {"agent": "B", "hypothesis": "bound", "evidence": "trace", "falsifier": "zero allowed", "verdict": "supported"},
                ],
                "history": {"record": "commit or CL", "constraints": ["negative values stay invalid"]},
                "candidates": [{"family": "A", "kind": "root_fix", "tradeoff": "correct bound"},
                               {"family": "B", "kind": "workaround", "tradeoff": "extra branch"}],
                "selected": "A", "challenge": "pass",
            },
            "reproduction": {"expected": "zero rejected", "exit_code": 1, "output": "AssertionError: zero rejected"},
            "task_id": "writer task ID after S6", "attempt": 1, "patch_sha256": "SHA256 of raw diff.patch",
            "changes": {"logic.py": ["include zero"]}, "scope_growth": False,
            "decisions": {"review task ID": [{"origin": "introduced", "evidence": "counterexample"}]},
            "verification": {"candidate_id": "same raw patch SHA256", "passed": [], "failed": [], "blocked": [], "missing": []},
            "delivery": {"branch": "bugfix/zero", "destination": "absolute new path", "client": "P4 only",
                         "client_authorized": False, "moves": {}},
        }, indent=2))
        return
    try:
        result = evaluate_request(json.load(sys.stdin.buffer), deliver=args.deliver)
    except (ValueError, AttributeError, TypeError) as exc:
        parser.error(str(exc))
    print(json.dumps(result))
    if result["action"] == "stop" or (args.deliver and not result.get("delivery")):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
