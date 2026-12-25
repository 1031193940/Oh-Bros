"""Capsule entry points must work independently of imports in the pytest process."""

import json
import subprocess
import sys

import pytest

from oh_bros.workspace import integrator
from test_m4_apply_mark_applied_spec import RUN, _init_env, _make_integration
from test_v08_f03_f04_f13_release_and_review_spec import _verify_and_review


def _python(script, *args, stdin=None):
    return subprocess.run(
        [sys.executable, "-c", script, *args], input=stdin, stdout=subprocess.PIPE,
        encoding="utf-8", check=True, timeout=60,
    ).stdout


def _emit_and_verify():
    raw = _python("""
import sys
from oh_bros import cli, ports
assert "oh_bros.workspace.integrator" not in sys.modules
rc = cli.main()
assert ports.collect_release_gate_evidence_port is sys.modules["oh_bros.workspace.integrator"].collect_release_gate_evidence
raise SystemExit(rc)
""", "status", "--run-id", RUN, "--emit-capsule")
    _python("""
import json, sys
from oh_bros.workspace import integrator
from oh_bros.storage.host_context import verify_host_capsule
assert verify_host_capsule(json.load(sys.stdin)) is True
""", stdin=raw)
    return json.loads(raw)


def test_cli_unverified_worktree_without_merge_log(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    capsule = _emit_and_verify()
    assert capsule["state_id"] == f"git:{tip}"
    assert capsule["proof_ref"] is None
    assert "proof_sha256" not in capsule


@pytest.fixture
def verified(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    _verify_and_review(env, RUN, tip)
    writer = next(t for t in env.ledger.list_tasks(RUN) if t["access"] == "write")
    env.ledger.mark_task_integrated(run_id=RUN, task_id=writer["task_id"], status="merged", commit_sha=tip)
    return env, tip


def test_cli_rechecks_verified_proof_after_deferral(verified):
    env, tip = verified
    capsule = _emit_and_verify()
    assert capsule["proof_ref"] == f"{RUN}/integration/proof.json"
    assert capsule["proof_sha256"]

    integrator._mark_verification_deferred(env.paths.runs_dir / RUN, RUN, f"git:{tip}")
    deferred = _emit_and_verify()
    assert deferred["proof_ref"] is None
    assert "proof_sha256" not in deferred


def test_standalone_reader_never_attests_stored_proof(verified):
    env, tip = verified
    raw = _python("""
import json, sys
from oh_bros import ports
from oh_bros.storage import host_context
assert host_context._capsule_ledger is host_context._CapsuleReader
capsule = host_context.build_host_capsule(sys.argv[1])
assert ports.collect_release_gate_evidence_port is None
assert "oh_bros.workspace.integrator" not in sys.modules
assert "oh_bros.storage.sqlite_ledger" not in sys.modules
print(json.dumps(capsule))
""", RUN)
    capsule = json.loads(raw)
    assert capsule["state_id"] == f"git:{tip}"
    assert capsule["spec_digest"] == env.ledger.list_integration_verifications(RUN)[0]["spec_digest"]
    assert capsule["proof_ref"] is None
    assert "proof_sha256" not in capsule
