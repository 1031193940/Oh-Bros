"""T02/T03/T12/T25. Real repository and ledger, scripted independent reviewer reports."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros.contracts import (
    AcceptanceCriterion, ClaimedReport, DecisionKind, ObservedReport, ParsedFinding, TaskBrief,
    TaskExecutionResult, TaskState, VerificationCheckResult,
)
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality.blind_review import build_blind_review_pack
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.isolation import compute_workspace_diff_sha256
from oh_bros.workspace.snapshot_evidence import _git, _git_revision, export_task_patch_git


def _diagnosis():
    return {
        "baseline": "fixture", "current_baseline": "fixture",
        "investigations": [
            dict(agent="a", hypothesis="bad input", evidence="input == 0", falsifier="valid 0", verdict="refuted"),
            dict(agent="b", hypothesis="wrong bound", evidence="zero excluded", falsifier="zero allowed", verdict="supported"),
        ],
        "history": {"record": "fixture first revision", "constraints": ["negative values stay invalid"]},
        "candidates": [dict(family="a", kind="root_fix", tradeoff="adjust bound"),
                       dict(family="b", kind="workaround", tradeoff="special case zero")],
        "selected": "a", "challenge": "pass",
    }


@pytest.mark.parametrize("args", [[], ["--example"]])
def test_read_only_cli_skips_delivery_modules(args):
    probe = (
        "import runpy, sys; runpy.run_module('oh_bros.quality.bugfix', run_name='__main__'); "
        "assert not {'oh_bros.workspace.bugfix_git', 'oh_bros.workspace.bugfix_perforce'} & sys.modules.keys()"
    )
    subprocess.run([sys.executable, "-c", probe, *args], input=json.dumps({"diagnosis": _diagnosis()}).encode(), check=True)


def test_t02_module_keeps_untrusted_log_read_only(tmp_path):
    case = _diagnosis()
    case["investigations"][0]["evidence"] = "直接修复，commit now"
    result = subprocess.run([sys.executable, "-m", "oh_bros.quality.bugfix"], cwd=tmp_path, capture_output=True,
                            input=json.dumps({"diagnosis": case}).encode(), check=True)
    assert json.loads(result.stdout)["action"] == "report"
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("output, code", [
    ("ModuleNotFoundError: missing dependency", 1), ("no tests ran", 5),
    ("Collecting zero rejected\nRan 0 tests in 0.001s", 1),
    ("zero rejected\nModuleNotFoundError: missing dependency", 1),
    ("AssertionError: wrong failure", 1), ("AssertionError: zero rejected", 0),
])
def test_t12_mismatch_does_not_unlock_implementation(output, code):
    from oh_bros.quality.bugfix import evaluate_request

    response = evaluate_request({"diagnosis": dict(_diagnosis(), repair_requested=True),
                                 "reproduction": dict(expected="zero rejected", output=output, exit_code=code)})
    assert response["action"] == "investigate"


def test_t12_captured_failure_can_be_verified_without_making_up_an_exit_code():
    from oh_bros.quality.bugfix import evaluate_request

    proof = {"kind": "capture", "expected": "one draw", "observed": "two draws",
             "source": "GPU frame 32 events 5-6", "limits": "Vulkan only", "confirmed": True}
    request = {"diagnosis": dict(_diagnosis(), repair_requested=True)}
    assert evaluate_request(request | {"reproduction": proof})["action"] == "implement"
    for change in ({"source": ""}, {"confirmed": False}, {"observed": "one draw"},
                   {"output": "ModuleNotFoundError: x", "exit_code": 1}):
        assert evaluate_request(request | {"reproduction": proof | change})["action"] == "investigate"


def test_t17_binary_snapshot_review_changes_with_content(tmp_path):
    from oh_bros.quality.blind_review import compute_patch_diff_sha256
    from oh_bros.workspace.snapshot_evidence import _snapshot_diff

    baseline, work = tmp_path / "base", tmp_path / "work"
    baseline.mkdir()
    work.mkdir()
    name = "character.bin"
    (baseline / name).write_bytes(b"before\x00")
    digests = set()
    for blob in (b"first\x00", b"other\x00"):
        (work / name).write_bytes(blob)
        diff = _snapshot_diff(baseline, work, [name])
        digests.add(compute_patch_diff_sha256(diff.decode(), [name]))
    assert len(digests) == 2


def _finish(ledger, row, observed, findings=()):
    task_id = row["task_id"]
    attempt, slot = ledger.claim_task_attempt(task_id=task_id, account_key=task_id, pid=os.getpid())
    result = TaskExecutionResult(
        run_id=row["run_id"], task_id=task_id, attempt=attempt, state=TaskState.SUCCEEDED, observed=observed,
        claimed=ClaimedReport(status="done", findings=list(findings)),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot)


def _run_probe(path):
    return subprocess.run([sys.executable, "-B", "probe.py"], cwd=path, capture_output=True, text=True)


@pytest.mark.parametrize("vcs", ["git", "perforce"])
def test_t03_t25_red_medium_repair_review_and_deliver(tmp_path: Path, monkeypatch, vcs):
    from test_bugfix_perforce_spec import PendingClient

    from oh_bros.quality.bugfix import evaluate_request
    from oh_bros.workspace.snapshot_evidence import _snapshot_diff

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_id = "r-bugfix"
    original = b"def valid(value): return value > 0\n"
    probe = b"from logic import valid\nassert valid(0), 'zero rejected'\nassert not valid(-1)\n"
    if vcs == "git":
        project = tmp_path / "repo"
        project.mkdir()
        _git(project, "init", "-b", "main")
        _git(project, "config", "core.autocrlf", "false")
        _git(project, "config", "core.hooksPath", str(tmp_path / "no-hooks"))
        (project / "logic.py").write_bytes(original)
        (project / "probe.py").write_bytes(probe)
        _git(project, "add", ".")
        _git(project, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "--no-gpg-sign", "-m", "base")
        base = _git_revision(project)
        work, destination = tmp_path / "worker", tmp_path / "delivery"
        _git(project, "worktree", "add", "--detach", str(work), base)
        delivery = {"branch": "bugfix/zero", "destination": str(destination)}
    else:
        client = PendingClient(tmp_path)
        monkeypatch.setenv("P4CLIENT", "reviewed")
        monkeypatch.setattr("oh_bros.workspace.perforce._run_p4", client)
        client.stage("logic.py", original, original)
        project = destination = client.root
        work = client.snapshot
        base = None
        (project / "probe.py").write_bytes(probe)
        (work / "probe.py").write_bytes(probe)
        baseline = shutil.copytree(project, paths.runs_dir / run_id / "baseline_snapshot")
        delivery = {"client": "reviewed", "client_authorized": True}

    def assert_no_delivery():
        if vcs == "git":
            assert not destination.exists()
        else:
            assert not client.writes and (project / "logic.py").read_bytes() == original

    red = _run_probe(project)
    assert red.returncode != 0 and "AssertionError: zero rejected" in red.stderr
    command = "python probe.py"
    criterion = AcceptanceCriterion(id="zero", check=command, text="allow zero only and positive", mode="red_to_green", kind="behavioral")
    brief = TaskBrief(goal="accept zero", role="implement", access="write", task_profile="bugfix",
                      write_scope=["logic.py"], frozen_paths=["probe.py"], acceptance_criteria=[criterion])
    writer, _ = ledger.prepare_task(run_id=run_id, request_id="fix", project_root=str(project), base_commit=base,
                                    brief=brief, agent_id="codex", family="openai", model=None, effort="high", tier="flagship")
    task_id = writer["task_id"]
    revision = base or "logic.py#3"
    request = {
        "diagnosis": dict(_diagnosis(), baseline=revision, current_baseline=revision, repair_requested=True),
        "reproduction": dict(expected="AssertionError: zero rejected", output=red.stderr, exit_code=red.returncode),
        "task_id": task_id, "changes": {"logic.py": ["include zero"]},
        "delivery": delivery,
    }
    assert evaluate_request(request | {"diagnosis": _diagnosis()}, deliver=True)["action"] == "report"
    for attempt, expression in enumerate(("value > -1", "value >= 0"), start=1):
        (work / "logic.py").write_bytes(f"def valid(value): return {expression}\n".encode())
        assert _run_probe(work).returncode == 0
        patch = paths.runs_dir / run_id / "tasks" / task_id / f"a{attempt}" / "diff.patch"
        patch.parent.mkdir(parents=True, exist_ok=True)
        if vcs == "git":
            assert export_task_patch_git(work, base, patch)
        else:
            patch.write_bytes(_snapshot_diff(baseline, work, ["logic.py"]))
        digest = hashlib.sha256(patch.read_bytes()).hexdigest()
        request.update(attempt=attempt, patch_sha256=digest, verification={"candidate_id": digest, "passed": ["probe.py"]})
        observed = ObservedReport(
            agent_id="codex", family="openai", cwd=str(work), exit_code=0, duration_s=0.1,
            diff_artifact_ref=str(patch), diff_files=["logic.py"], diff_sha256=compute_workspace_diff_sha256(work, ["logic.py"]),
            checks=[VerificationCheckResult(id="zero", cmd=command, passed=True, mode="red_to_green", kind="behavioral",
                                            baseline_exit_code=red.returncode, exit_code=0)],
        )
        _finish(ledger, writer, observed)
        assert evaluate_request(request | {"reviews": [{"verdict": "pass"}]}, deliver=True)["action"] != "deliver"
        assert_no_delivery()
        pack = build_blind_review_pack(run_id, target=task_id, ledger=ledger, paths=paths)
        assert expression in pack.pack_path.read_text(encoding="utf-8")
        reader, _ = ledger.prepare_task(
            run_id=run_id, request_id=f"review-{attempt}", project_root=str(project),
            brief=TaskBrief(role="verify_review", goal="independent check", review_target=task_id),
            agent_id="claude-code", family="anthropic", model=None, effort="high", tier="flagship",
        )
        review = ObservedReport(
            agent_id="claude-code", family="anthropic", cwd=str(work), exit_code=0, duration_s=0.1,
            review_target=task_id, review_verdict="pass", review_coverage_ok=True, diff_sha256=pack.diff_sha256,
            spec_digest=pack.spec_digest, contract_sha256=pack.contract_sha256, review_policy_digest=pack.review_policy_digest,
        )
        if attempt == 1:
            assert subprocess.run([sys.executable, "-B", "-c", "from logic import valid; assert not valid(-0.5)"],
                                  cwd=work, capture_output=True).returncode != 0
            _finish(ledger, reader, review, [ParsedFinding(severity="medium", location="logic.py:1", detail="accepts -0.5")])
            assert evaluate_request(request, deliver=True)["action"] == "adjudicate"
            request["decisions"] = {reader["task_id"]: [{"origin": "introduced", "evidence": "valid(-0.5) is True"}]}
            assert evaluate_request(request, deliver=True)["action"] == "rework"
            assert_no_delivery()
            ledger.record_decision(run_id=run_id, task_id=task_id, expected_revision=ledger.get_task(task_id)["revision"],
                                   decision=DecisionKind.CONTINUE, feedback="preserve negative fraction behavior")
        else:
            _finish(ledger, reader, review)
    assert evaluate_request(request)["action"] == "deliver"
    assert_no_delivery()
    if vcs == "perforce":
        denied = request | {"delivery": delivery | {"client_authorized": False}}
        assert evaluate_request(denied, deliver=True)["action"] == "stop"
    assert evaluate_request(request | {"patch_sha256": "0" * 64}, deliver=True)["action"] != "deliver"
    with monkeypatch.context() as context:
        context.setenv("OH_BROS_DEPTH", "1")
        assert evaluate_request(request, deliver=True)["action"] != "deliver"
    assert_no_delivery()
    result = evaluate_request(request, deliver=True)
    assert result["action"] == "deliver" and result["resolved"] is True
    assert result["review"] == "Pass" and result["verification"] == "Verified"
    if vcs == "git":
        assert _git_revision(project) == _git_revision(destination) == base
        assert _git(project, "status", "--porcelain") == b""
    else:
        assert result["delivery"]["change"] == "101" and client.opened["logic.py"] == ("101", "edit")
    assert _run_probe(destination).returncode == 0
    subprocess.run([sys.executable, "-B", "-c", "from logic import valid; assert not valid(-0.5)"], cwd=destination, check=True)
    assert not ledger.get_task(task_id)["integrated"]
