import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace

import pytest
from pydantic import ValidationError

from oh_bros.contracts import AcceptanceCriterion, IntegrationObservationRecord
from oh_bros.quality import baseline
from oh_bros.quality.check_plan import (
    ExecutionInputs, ResourceScheduler, build_logical_checks, fan_out_physical_result, plan_physical_executions,
)
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger

CMD = "uv run --frozen --extra dev python -m pytest -q"
LAUNCH = ExecutionInputs(tuple(CMD.split()), "uv.exe", "cmd.exe", True, True, False)


def ac(mode="must_pass", cmd=CMD):
    return AcceptanceCriterion(id="same", text="", check=cmd, mode=mode)


def plan(checks, enabled=True, **overrides):
    inputs = {c.logical_id: replace(LAUNCH, argv=tuple(c.cmd.split())) for c in checks}
    return plan_physical_executions(checks, binding_sha256="b"*64, cwd="root", env_digest="e"*64,
                                    overlay_phase="full", sharing_enabled=enabled, inputs=inputs | overrides)


def test_before_name_dedup():
    items = [("a", ac())]*6 + [("b", ac(cmd=f"{CMD} test_{i}.py")) for i in range(8)]
    checks = build_logical_checks(items)
    assert checks == build_logical_checks(items)
    assert len({c.logical_id for c in checks}) == len(plan(checks, False)) == 14
    grouped = plan(checks)
    assert len(grouped) == 9 and len(grouped[0].aliases) == 6
    with pytest.raises(ValidationError):
        checks[0].ordinal = 1
    results = [r for p in grouped for r in fan_out_physical_result(p, {"exit_code": 0}, restore_ok=True)]
    assert [r.id for r in results] == [c.logical_id for c in checks]
    assert all(r.passed for r in results)
    for field in (dict(side_effects=True), dict(executable=""), dict(shareable=False), dict(independent=True),
                  dict(deterministic=False), dict(argv=("pytest",)), dict(shell="bash")):
        assert len(plan(checks, **{checks[0].logical_id: replace(LAUNCH, **field)})) == 10


def test_no_regression_without_baseline():
    physical, = plan(build_logical_checks([("task", ac("no_regression"))]))
    for rc, failed, expected in [(0, [], True), (0, ["case"], False), (1, ["case"], False)]:
        result, = fan_out_physical_result(
            physical, dict(exit_code=rc, failed_cases=failed), baseline={}, restore_ok=True,
        )
        assert result.passed is expected and result.baseline_exit_code is None


def test_witnesses():
    modes = ["must_pass", "red_to_green", "red_to_green", "no_regression", "no_regression", "expect_red"]
    items = [(str(i), ac(mode)) for i, mode in enumerate(modes)]
    refs = {(author, 0): "base" for author, _ in items}
    checks = build_logical_checks(items, baseline_refs=refs, required_case_ids={("1", 0): ["a"], ("2", 0): ["b"]})
    assert checks[1].resolved_mode == "must_pass" and checks[1].original_mode == "red_to_green"
    _, red_a, red_b, diff = plan(checks)
    raw = dict(exit_code=0, passed_cases=["a"])
    assert fan_out_physical_result(red_a, raw, restore_ok=True)[0].passed
    assert not fan_out_physical_result(red_b, raw, restore_ok=True)[0].passed
    assert not fan_out_physical_result(red_a, dict(exit_code=0, passed_cases="abc"), restore_ok=True)[0].passed
    missing, = plan(build_logical_checks([items[1]]))
    assert not fan_out_physical_result(missing, raw, restore_ok=True)[0].passed
    assert not fan_out_physical_result(red_a, raw, restore_ok=False)[0].passed
    left, right = [c.logical_id for c in diff.aliases]
    joint, = plan(checks[-2:], **{left: replace(LAUNCH, require_cases=True)})
    assert joint.require_cases and joint.pytest_differential
    bases = {left: dict(exit_code=1, failed_cases=["old"]), right: dict(exit_code=1, failed_cases=["other"])}
    result = fan_out_physical_result(joint, dict(exit_code=1, failed_cases=["old"]), baseline=bases, restore_ok=True)
    assert [r.passed for r in result] == [True, False]
    result = fan_out_physical_result(joint, raw, baseline=bases, required_passed_cases={left: ["a"], right: ["b"]}, restore_ok=True)
    assert [r.passed for r in result] == [True, False] and result[0].execution_id == result[1].execution_id
    assert len(plan([checks[-1].model_copy(update={"baseline_ref": "other"}), checks[-2]])) == 2


@pytest.mark.parametrize("bucket,n", [("fixed_port", 1), ("exclusive_db", 1), ("heavy_pytest", 2), ("static", 4)])
def test_limits(tmp_path, bucket, n):
    scheduler = ResourceScheduler(tmp_path, max_parallel=8, resource_scheduler=True)
    other = ResourceScheduler(tmp_path, max_parallel=3, resource_scheduler=True)
    assert other.limit(bucket) == min(n, 3)
    with ExitStack() as stack:
        for _ in range(n):
            stack.enter_context(scheduler.acquire(bucket, timeout_s=0))
        with pytest.raises(TimeoutError):
            stack.enter_context(other.acquire(bucket, timeout_s=0))
    with other.acquire(bucket, timeout_s=0):
        assert scheduler.limit(bucket) == n


def test_cross_process(tmp_path):
    probe = """
from pathlib import Path
from oh_bros.quality.check_plan import ResourceScheduler
with ResourceScheduler(Path.cwd(), max_parallel=4, resource_scheduler=True).acquire('fixed_port', timeout_s=0):
    pass
"""
    with ResourceScheduler(tmp_path, max_parallel=4, resource_scheduler=True).acquire("fixed_port"):
        child = subprocess.run([sys.executable, "-c", probe], cwd=tmp_path, capture_output=True, timeout=15)
        assert child.returncode and b"TimeoutError: Waiting for fixed_port" in child.stderr


def test_slots(tmp_path, monkeypatch):
    base = {"PYTEST_ADDOPTS": "-x"}
    slot = r"C:\work dir\slot-1"
    env, ok = baseline.build_pytest_slot_env(CMD, slot, base)
    assert ok and env == {"PYTEST_ADDOPTS": '-x -o "cache_dir=C:/work dir/slot-1"'}
    assert baseline.build_pytest_slot_env("pytest -p no:cacheprovider", slot, base) == (base, True)
    for opts in ("-o cache_dir=old", "--cache-clear", "--", "--last-failed"):
        unsafe = {"PYTEST_ADDOPTS": opts}
        assert baseline.build_pytest_slot_env(CMD, slot, unsafe) == (unsafe, False)
    for cmd in ("cmd /c pytest", "pytest && pytest", "pytest -o cache_dir=x", "pytest --lf", "pytest -p custom"):
        assert baseline.build_pytest_slot_env(cmd, slot, base) == (base, False)
    seen = []
    def capture(cmd, **kw):
        seen.append((cmd, kw["env"]["PYTEST_ADDOPTS"]))
        return 0, "", False
    monkeypatch.setattr(baseline, "_run_shell_with_tree_timeout", capture)
    for opts in ("-x", "--ff"):
        baseline.run_trusted_check_command(CMD, cwd=tmp_path, project_root=tmp_path, env_allowlist=[],
                                           extra_env={"PYTEST_ADDOPTS": opts}, slot_cache_dir=slot)
    assert seen == [(CMD, env["PYTEST_ADDOPTS"]), (CMD, "--ff")]
    (tmp_path / "pytest.ini").write_text("[pytest]\naddopts=--lf")
    assert baseline.build_pytest_slot_env(CMD, slot, base) == (base, False)


def test_live_cache_paths(tmp_path):
    (tmp_path / "test_demo.py").write_text("def test_it(): pass")
    def run(index):
        slot = tmp_path / f"work dir {index}"
        base = {k: v for k, v in os.environ.items() if k.upper() != "PYTEST_PLUGINS"}
        env, ok = baseline.build_pytest_slot_env("python -m pytest", slot, dict(base, PYTEST_ADDOPTS="-q"))
        assert ok
        subprocess.run([sys.executable, "-m", "pytest"], cwd=tmp_path, env=env, check=True)
        assert (slot / "v/cache/nodeids").is_file()
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(run, range(2)))
    assert not (tmp_path / ".pytest_cache").exists()


def test_atomic(tmp_path):
    ledger = Ledger(tmp_path / "ledger.db")
    ledger.ensure_run("run", str(tmp_path))
    gen = ledger.bump_integration_verify_gen("run")
    key = dict(run_id="run", state_id="s", spec_digest="d", verify_gen=gen)
    proof = dict(run_id="run", integration_state_id="s", spec_digest="d")
    row = dict(logical_id="c", execution_id="e", binding_json="{}", result_json="{}", evidence_digest="d"*64)
    write = ledger.record_integration_verification
    assert write(**proof, expected_gen=gen, passed=True, checks=[], observations=[row])
    with pytest.raises(sqlite3.IntegrityError):
        write(**proof, expected_gen=gen, passed=False, checks=[], observations=[dict(row, logical_id="new"), row])
    with pytest.raises(ConflictError):
        write(**proof, expected_gen=gen, passed=False, checks=[], observations=[dict(row, verify_gen=gen+1)])
    ledger.bump_integration_verify_gen("run")
    assert not write(**proof, expected_gen=gen, passed=False, checks=[], observations=[row])
    assert ledger.get_integration_verification(**proof)["passed"]
    stored = ledger.get_integration_observation(**key, logical_id="c")
    assert ledger.list_integration_observations(**key) == [stored] == [IntegrationObservationRecord(**key, **row).model_dump()]
