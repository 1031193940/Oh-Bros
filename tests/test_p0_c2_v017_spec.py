"""Host-facing integration commands against the same isolated spawn failure as C1."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from oh_bros import cli, mcp_server
from oh_bros.contracts import AcceptanceCriterion, VerificationCheckResult
from oh_bros.paths import resolve_paths
from oh_bros.storage.host_context import verify_host_capsule
from oh_bros.storage.sqlite_ledger import ConflictError
from oh_bros.workspace import integrator as integration
from test_p0_c1_v017_spec import assert_no_enqueue, setup as setup, write_rollout


@pytest.fixture
def host(setup, monkeypatch):
    monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    db, tid, _, _ = setup
    return db, tid


def submit(tid, run="r"):
    return json.loads(mcp_server.oh_bros_decide(run, tid, 1, "accept", override_reason="fixture",
                                                integration_mode="async", idempotency_key="key"))


def test_mcp_async_requires_rollout_and_capability(host, monkeypatch):
    db, tid = host
    monkeypatch.setattr("oh_bros.execution.integration_jobs.spawn_integration_drain",
                        lambda *a, **kw: pytest.fail("unexpected drain"))
    write_rollout(False)
    assert submit(tid)["error"] == "async_integration_disabled"
    assert_no_enqueue(db, tid)
    write_rollout(True)
    with db._tx() as conn:
        conn.execute("DELETE FROM feature_capabilities")
    assert submit(tid)["error"] == "async_integration_capability_mismatch"
    assert_no_enqueue(db, tid)


def test_async_p99_takeover_without_marker(host, setup, tmp_path, capsys):
    db, tid = host
    samples = []
    for n in range(99):
        run = f"sample{n}"
        project = tmp_path / run
        project.mkdir()
        task, _ = db.prepare_task(run_id=run, request_id=run, **dict(setup[2], project_root=str(project)))
        with db._tx() as conn:
            conn.execute("UPDATE tasks SET state='succeeded' WHERE task_id=?", (task["task_id"],))
        start = time.monotonic()
        assert submit(task["task_id"], run)["verification_passed"] is None
        samples.append(time.monotonic() - start)
    start = time.monotonic()
    receipt = submit(tid)
    samples.append(time.monotonic() - start)
    assert samples[-1] < 2 and sorted(samples)[98] < 5
    assert receipt["verification_passed"] is None and db.get_integration_job(receipt["job_id"])["state"] == "queued"
    (resolve_paths().data_dir / "runtime/integration.wake").unlink()
    assert cli.main(["wait", "r", "--after-seq", str(receipt["after_seq"]), "--job-id", receipt["job_id"],
                     "--timeout", "5", "--json"]) == 0
    raw = capsys.readouterr().out
    page = json.loads(raw)
    assert len(raw.encode()) <= 2048 and page["verification_passed"] is True
    assert page["after_seq"] == page["events"][-1]["seq"]
    assert db.get_task(tid)["integrated"]


def test_two_waiters_one_claim(host, capsys):
    db, tid = host
    jid = submit(tid)["job_id"]
    barrier = Barrier(2)

    def wait(_):
        args = cli.build_parser().parse_args(["wait", "r", "--after-seq", "0", "--job-id", jid, "--timeout", "5"])
        barrier.wait()
        return cli._wait_for_integration(args, db, resolve_paths())

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(wait, range(2))) == [0, 0]
    assert db.get_integration_job(jid)["fence"] == 1 and len(db.list_integrations("r")) == 1


@pytest.mark.parametrize("code,expected", [(124, [4, 1]), (1, [4]), (0, [4])])
def test_reverify_cas_and_retry(host, monkeypatch, code, expected):
    db, tid = host
    submit(tid)
    assert cli.main(["integrate", "r", "--drain"]) == 0
    row, = db.list_integration_verifications("r")
    state, spec = row["integration_state_id"], row["spec_digest"]
    for args in ((state, spec, 0), ("wrong", spec, 1), (state, "wrong", 1)):
        with pytest.raises(ConflictError):
            integration.reverify_integration("r", *args, "verify", ledger=db)
    attempts = []
    check = AcceptanceCriterion(id="a", text="check", check="python probe.py")
    (resolve_paths().config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  async_integration: true\n  exact_check_sharing: false\n  resource_scheduler: false\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(integration, "_collect_integration_checks", lambda *a, **kw: ([check], []))

    def verify(**kw):
        attempts.append(kw["max_parallel_checks"])
        result = VerificationCheckResult(id="a", cmd=check.check, passed=not code, exit_code=code)
        cases = ["<timeout>"] if code == 124 else ["test_failure"] if code else []
        return integration.VerificationSummary(checks=[result], all_passed=not code, newly_failed_cases=cases)

    monkeypatch.setattr(integration, "verify_with_frozen_overlay", verify)
    args = ["integrate", "r", "--reverify", "--expected-state-id", state, "--expected-spec-digest", spec,
            "--expected-verify-gen", "1", "--idempotency-key", "verify"]
    assert cli.main(args) == cli.main(args) == int(bool(code))
    assert attempts == expected and len(db.list_integrations("r")) == 1
    assert db.get_integration_verify_gen("r") == 1 + len(expected)
    if not code:
        assert db.get_integration_verification("r", integration_state_id=state, spec_digest=spec)["passed"]


def test_timeout_pages_only_advance_delivered_events(host, capsys):
    db, _ = host
    cursor = db.latest_context_change_seq("r")
    with db._tx() as conn:
        for n in range(40):
            db._record_context_change(conn, run_id="r", entity_kind="run", entity_id=str(n), change_kind="event")
    received = []
    while cursor < db.latest_context_change_seq("r"):
        assert cli.main(["wait", "r", "--after-seq", str(cursor), "--until", "completed", "--timeout", "0", "--json"]) == 1
        raw = capsys.readouterr().out
        page = json.loads(raw)
        assert len(raw.encode()) <= 2048 and page["reason"] == "timeout" and page["after_seq"] > cursor
        received.extend(int(event["entity_id"]) for event in page["events"])
        cursor = page["after_seq"]
    assert received == list(range(40))


def test_capsule_roundtrip(host, capsys):
    db, tid = host
    db.ensure_run("r", db.get_run("r")["project_root"], objective="目标" * 4000)
    assert cli.main(["status", "--run-id", "r", "--emit-capsule"]) == 0
    raw = capsys.readouterr().out
    capsule = json.loads(raw)
    assert len(raw.encode()) <= 6144 and verify_host_capsule(capsule, ledger=db)
    assert capsule["write_scope"] == ["src/**"] and capsule["open_items"][0]["task_id"] == tid
    assert not verify_host_capsule(dict(capsule, after_seq=0), ledger=db)
    submit(tid)
    assert not verify_host_capsule(capsule, ledger=db)
