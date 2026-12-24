"""End-to-end attempt fencing and snapshot reuse, with deterministic check subprocesses."""
import json
import os
from pathlib import Path

import pytest
import test_m2_salvage_timeout_spec as salvage
from test_m2_salvage_timeout_spec import _isolated as _isolated, lab as lab, stub_worker as stub_worker

from oh_bros import runner
from oh_bros.contracts import TaskBrief, TaskState
from oh_bros.quality import verifier
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.quality.selfcheck_portal import ReceiptSession


def test_prompt_and_contract(lab):
    before = compute_contract_sha256(lab.repo)
    assert before and not runner.load_perf_rollout_config(lab.paths).selfcheck_receipts
    salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: true\n")
    assert runner.load_perf_rollout_config(lab.paths).selfcheck_receipts and compute_contract_sha256(lab.repo) == before
    args = dict(task_id="work", attempt=2, workspace_dir="candidate", attempt_dir=Path("work/a2"))
    assert "SELFCHECK_REQUEST" not in runner.render_worker_prompt(TaskBrief(goal="read"), **args, selfcheck_receipts_enabled=True)
    assert "SELFCHECK_REQUEST" not in runner.render_worker_prompt(TaskBrief(goal="write", access="write"), **args)


@pytest.mark.parametrize("case", [
    "pure", "aba", "scope", "forged", "hidden", "replay", "red", "env", "restore", "late",
    "bugfix", "allowed", "differential", "lock",
])
def test_step8_then_step9(lab, stub_worker, monkeypatch, case):
    salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: true\n")
    mode = "red_to_green" if case in ("red", "replay") else "must_pass"
    if case == "differential":
        mode = "no_regression"
    added = case in ("hidden", "replay")
    tid = salvage._salvage_write_task(
        lab, case, write_scope=["core.py", "tests/**"], frozen_paths=["tests/**"],
        task_profile="bugfix" if case == "bugfix" else None,
        allow_frozen_path_updates=["tests/check.py"] if case == "allowed" else [],
        acceptance_criteria=[salvage._criterion(cmd="python -m pytest -q tests", mode=mode)],
    )
    attempt = salvage._attempt_dir(lab, tid)
    node = "tests/test_new.py::test_answer"
    baseline = {"unit": {"exit_code": 1, "excerpt": f"FAILED {node}", "failed_cases": [node]}} if case == "red" else {}
    monkeypatch.setattr(runner, "ensure_baseline", lambda **kw: baseline)
    stub_worker.scripts[case] = (
        "Path('core.py').write_text('answer = 42')\n"
        "(attempt / 'cwd').write_text(str(Path.cwd()))\n"
        + ("Path('tests/test_new.py').write_text('def test_answer(): pass')\n" if added else "")
        + "(attempt / 'SELFCHECK_REQUEST').touch()\n"
        "out = attempt / 'selfcheck_result.json'\n"
        "while not out.exists(): time.sleep(.03)\n"
        + ("Path('outside.txt').touch()\n" if case == "scope" else "")
        + ("out.write_text(json.dumps(dict(seq=1, all_passed=True)))\n" if case == "forged" else "")
    )
    events, replays = [], []
    enforce = runner.enforce_and_revert_out_of_scope

    def step8(*args, **kwargs):
        events.append("scope")
        if case == "env":
            monkeypatch.setenv("P1D_ENV", "changed")
        return enforce(*args, **kwargs)

    def check(cmd, *, cwd, pytest_passed_cases, **kwargs):
        live = Path((attempt / "cwd").read_text())
        events.append("live" if cwd == live else "copy")
        if case == "aba" and cwd != live:
            old = (live / "core.py").stat()
            (live / "core.py").write_text("answer = 0")
            assert (cwd / "core.py").read_text() == "answer = 42"
            (live / "core.py").write_text("answer = 42")
            os.utime(live / "core.py", ns=(old.st_atime_ns, old.st_mtime_ns))
        if case == "restore" and cwd != live:
            (cwd / "empty").mkdir()
        if pytest_passed_cases is not None:
            pytest_passed_cases.add(node)
        return (1, f"FAILED {node}", [node]) if case == "forged" else (0, "1 passed", [])

    def replay(**kwargs):
        replays.append(kwargs["changed_files"])
        kwargs["failed_case_ids"].append(node)
        return True, 1, f"FAILED {node}"

    monkeypatch.setattr(runner, "enforce_and_revert_out_of_scope", step8)
    monkeypatch.setattr(verifier, "run_trusted_check_command", check)
    monkeypatch.setattr(verifier, "replay_test_patch_on_base", replay)
    if case in ("late", "lock"):
        reuse = ReceiptSession.reusable

        def mutate(self, inputs):
            result = reuse(self, inputs)
            if case == "late":
                (inputs.work_dir / "core.py").write_text("answer = 0")
            else:
                monkeypatch.setattr(runner, "_acquire_runner_selfcheck_guard", lambda *a, **kw: None)
            return result

        monkeypatch.setattr(ReceiptSession, "reusable", mutate)
        with pytest.raises(runner.ConflictError, match="changed before commit|Lost candidate ownership"):
            runner.execute_task(tid, paths=lab.paths)
        return
    result = runner.execute_task(tid, paths=lab.paths)
    assert str(attempt / "SELFCHECK_REQUEST") in stub_worker.turns[0][1]
    receipt = lab.db.get_latest_selfcheck_receipt(tid, 1)
    published = json.loads((attempt / "selfcheck_result.json").read_text())
    assert bool(receipt) == (case not in ("aba", "restore")), published
    copies = 2 if added else 1
    assert events == ["copy"] * copies + ["scope"] + (["live"] * copies if case != "pure" else [])
    if case == "scope":
        assert "outside.txt" in result.observed.reverted_violations
    if added:
        assert receipt.hidden_added_files == ["tests/test_new.py"]
    if case == "replay":
        assert receipt.base_patch_replayed and receipt.red_case_ids == [node]
        assert replays == [["core.py", "tests/test_new.py"]] * 2
    if case == "forged":
        assert published["all_passed"] and result.state == TaskState.FAILED
    if case == "pure":
        assert result.state == TaskState.SUCCEEDED and result.observed.checks[0].passed
