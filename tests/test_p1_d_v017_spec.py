"""End-to-end attempt fencing and snapshot reuse, with deterministic check subprocesses."""
import json
import os
import shutil
from pathlib import Path

import pytest
import test_m2_salvage_timeout_spec as salvage
from test_m2_salvage_timeout_spec import _isolated as _isolated, lab as lab, stub_worker as stub_worker

from oh_bros import runner
from oh_bros.contracts import TaskBrief, TaskState
from oh_bros.quality import verifier
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.quality.selfcheck_portal import ReceiptSession, SelfCheckPortal, _manifest, _mounted_node_modules
from oh_bros.workspace.hydrate import (
    _capture_reparse_target_identity,
    _collect_env_reparse_info,
    _create_readonly_link,
    worktree_venv_bin,
)
from oh_bros.workspace.project_contract import ProjectContract


def test_prompt_and_contract(lab):
    before = compute_contract_sha256(lab.repo)
    assert before and runner.load_perf_rollout_config(lab.paths).selfcheck_receipts is True
    salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: false\n")
    assert (
        not runner.load_perf_rollout_config(lab.paths).selfcheck_receipts
        and compute_contract_sha256(lab.repo) == before
    )
    salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: true\n")
    assert runner.load_perf_rollout_config(lab.paths).selfcheck_receipts and compute_contract_sha256(lab.repo) == before
    args = dict(task_id="work", attempt=2, workspace_dir="candidate", attempt_dir=Path("work/a2"))
    assert "SELFCHECK_REQUEST" not in runner.render_worker_prompt(TaskBrief(goal="read"), **args, selfcheck_receipts_enabled=True)
    assert "SELFCHECK_REQUEST" not in runner.render_worker_prompt(TaskBrief(goal="write", access="write"), **args)


@pytest.mark.parametrize("case", [
    "pure", "aba", "scope", "forged", "hidden", "replay", "red", "env", "restore", "late",
    "bugfix", "allowed", "differential", "lock", "hydrated", "venv_changed", "diagnostic",
])
def test_step8_then_step9(lab, stub_worker, monkeypatch, case):
    if case == "diagnostic":
        monkeypatch.setattr(type(runner.get_adapter("codex", paths=lab.paths)), "agent_id", "claude-code")
        monkeypatch.setattr(runner, "resolve_sandbox_mode", lambda **kw: (runner.SANDBOX_WORKTREE_UNCONFINED, "test"))
    else:
        salvage._put(lab.paths.config_dir, "preferences.yaml", "perf_rollout:\n  selfcheck_receipts: true\n")
    if case in ("hydrated", "venv_changed"):
        def hydrate(*, work_dir, **kwargs):
            worktree_venv_bin(work_dir).mkdir(parents=True)
            (work_dir / ".venv" / ".gitignore").write_text("*\n")
            (work_dir / ".venv" / "pyvenv.cfg").write_text("version = 3.12\n")
            return runner.HydrationResult(ok=True)

        monkeypatch.setattr(runner, "hydrate_workspace", hydrate)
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
        if case == "venv_changed":
            (Path((attempt / "cwd").read_text()) / ".venv" / "pyvenv.cfg").write_text("version = 3.13\n")
        return enforce(*args, **kwargs)

    def check(cmd, *, cwd, pytest_passed_cases, **kwargs):
        live = Path((attempt / "cwd").read_text())
        events.append("live" if cwd == live else "copy")
        if case in ("hydrated", "venv_changed") and cwd != live:
            env = kwargs["extra_env"]
            assert not (cwd / ".venv").exists()
            assert env["UV_NO_SYNC"] == "1"
            assert env["VIRTUAL_ENV"] == env["UV_PROJECT_ENVIRONMENT"] == str(live / ".venv")
            assert Path(env["PATH"].split(os.pathsep)[0]) == worktree_venv_bin(live)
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
    assert (".oh-bros-portal/SELFCHECK_REQUEST" in stub_worker.turns[0][1]) == (case != "diagnostic")
    receipt = lab.db.get_latest_selfcheck_receipt(tid, 1)
    published = json.loads((attempt / "selfcheck_result.json").read_text())
    assert bool(receipt) == (case not in ("aba", "restore", "diagnostic")), published
    if case in ("hydrated", "venv_changed", "diagnostic"):
        assert published["all_passed"], published
    copies = 2 if added else 1
    assert events == ["copy"] * copies + ["scope"] + (["live"] * copies if case not in ("pure", "hydrated") else [])
    if case == "scope":
        assert "outside.txt" in result.observed.reverted_violations
    if added:
        assert receipt.hidden_added_files == ["tests/test_new.py"]
    if case == "replay":
        assert receipt.base_patch_replayed and receipt.red_case_ids == [node]
        assert replays == [["core.py", "tests/test_new.py"]] * 2
    if case == "forged":
        assert published["all_passed"] and result.state == TaskState.FAILED
    if case in ("pure", "hydrated", "diagnostic", "venv_changed"):
        assert result.state == TaskState.SUCCEEDED and result.observed.checks[0].passed


def test_node_runtime_is_bound_only_to_source(tmp_path):
    source, copy = tmp_path / "source", tmp_path / "copy"
    lock = source / "node_modules" / ".package-lock.json"
    lock.parent.mkdir(parents=True)
    lock.write_text('{"version":1}')
    copy.mkdir()
    content, witness = _manifest(source, copy)
    assert not (copy / "node_modules").exists() and _manifest(copy)[0] == content
    old = lock.stat()
    lock.write_text('{"version":2}')
    os.utime(lock, ns=(old.st_atime_ns, old.st_mtime_ns))
    assert _manifest(source)[1] != witness


@pytest.mark.parametrize("rel", [
    ".venv", "node_modules", "src/node_modules", "src/link", ".git", ".venv/bin/nested",
    "node_modules/@scope/pkg", ".venv/.git", "node_modules/pkg/.git",
])
def test_hydration_link_scope(tmp_path, monkeypatch, rel):
    tree, attempt, target = (tmp_path / name for name in ("tree", "attempt", "runtime"))
    attempt.mkdir()
    target.mkdir()
    link = tree / rel
    link.parent.mkdir(parents=True)
    assert _create_readonly_link(link, target)
    portal = SelfCheckPortal(attempt)
    calls = []

    def verify(**kwargs):
        calls.append(kwargs["work_dir"])
        replica = kwargs["work_dir"] / rel
        if rel.startswith("node_modules"):
            assert replica.samefile(target)
        else:
            assert not replica.exists()
        return verifier.VerificationSummary(all_passed=True)

    monkeypatch.setattr("oh_bros.quality.selfcheck_portal.verify_with_frozen_overlay", verify)
    for approval in ("none", "wrong", "matching"):
        if approval == "wrong":
            portal.hydration_links = {rel: _capture_reparse_target_identity(attempt)}
        elif approval == "matching":
            if "/" in rel and rel.startswith((".venv/", "node_modules/")):
                _, portal.hydration_links = _collect_env_reparse_info(tree)
                assert rel in portal.hydration_links
            else:
                portal.hydration_links = {rel: _capture_reparse_target_identity(target)}
        (attempt / "SELFCHECK_REQUEST").touch()
        result = portal.poll_and_run(work_dir=tree, project_root=tree, checks=[], contract=ProjectContract(),
                                     freeze_dir=None, baseline_map={}, extra_env={})
        expected = approval == "matching" and rel in (".venv", "node_modules", ".venv/bin/nested", "node_modules/@scope/pkg")
        assert result["all_passed"] == expected and bool(calls) == expected


def test_node_mount_detaches_on_exception(tmp_path):
    tree, copy = tmp_path / "tree", tmp_path / "copy"
    modules = tree / "node_modules"
    modules.mkdir(parents=True)
    (modules / "keep").write_text("intact")
    copy.mkdir()
    with pytest.raises(RuntimeError, match="aborted"):
        with _mounted_node_modules(tree, copy):
            assert (copy / "node_modules").samefile(modules)
            raise RuntimeError("aborted")
    assert not os.path.lexists(copy / "node_modules")
    assert (modules / "keep").read_text() == "intact"


@pytest.mark.parametrize("receipts", [False, True])
@pytest.mark.parametrize("layout", ["directory", "link", "denied"])
def test_isolated_node_runtime(lab, tmp_path, monkeypatch, receipts, layout):
    tree, attempt = tmp_path / "tree", tmp_path / "attempt"
    (tree / "tests").mkdir(parents=True)
    attempt.mkdir()
    portal = SelfCheckPortal(attempt)
    modules = tree / "node_modules"
    target = tmp_path / "runtime" if layout == "link" else modules
    (target / ".bin").mkdir(parents=True)
    (target / "probe").mkdir()
    (target / "probe/index.js").write_text("module.exports = 42;")
    (target / ".bin/tool").write_text("intact")
    if layout == "link":
        assert _create_readonly_link(modules, target)
        portal.hydration_links = {"node_modules": _capture_reparse_target_identity(target)}
    if layout == "denied":
        monkeypatch.setattr("oh_bros.quality.selfcheck_portal._create_readonly_link", lambda *args: False)
    if receipts:
        task = salvage._salvage_write_task(lab, "node")
        number, fence = lab.db.try_claim_attempt_fence(task_id=task, pid=os.getpid())
        portal.session = ReceiptSession(lab.db, salvage.RUN_ID, task, number, fence, "node",
                                        hydration_links=portal.hydration_links)

    (tree / "tests/check.py").write_text("""
import os
from pathlib import Path
runtime = Path(os.environ["RUNTIME"])
assert Path.cwd().name.startswith(".selfcheck-")
assert os.environ["NODE_PATH"].split(os.pathsep) == [str(runtime), "previous"]
assert Path(os.environ["PATH"].split(os.pathsep)[0]) == runtime / ".bin"
assert (runtime / ".bin/tool").read_text() == "intact"
modules = Path("node_modules")
if os.environ["LAYOUT"] == "denied":
    assert not modules.exists()
else:
    assert modules.is_dir() and modules.samefile(runtime)
    assert (modules / "probe/index.js").read_text() == "module.exports = 42;"
""")
    checks = [salvage._criterion()]
    if shutil.which("node") and layout != "denied":
        (tree / "tests/check.mjs").write_text("""
import {createRequire} from 'node:module';
import value from 'probe/index.js';
if (value !== 42 || createRequire(import.meta.url)('probe') !== 42) process.exit(1);
""")
        checks.append(salvage._criterion("imports", "node tests/check.mjs"))

    before = _manifest(target, worktree=False)
    source = _manifest(tree, hydration_links=portal.hydration_links)
    (attempt / "SELFCHECK_REQUEST").touch()
    result = portal.poll_and_run(work_dir=tree, project_root=lab.repo, checks=checks, contract=ProjectContract(),
                                 freeze_dir=None, baseline_map={},
                                 extra_env=dict(NODE_PATH="previous", RUNTIME=str(target.resolve()), LAYOUT=layout))
    assert result["all_passed"], result
    log = json.loads((attempt / result["log_ref"]).read_text())
    assert [(c["id"], c["exit_code"]) for c in log["checks"]] == [(c.id, 0) for c in checks]
    assert modules.samefile(target) and _manifest(target, worktree=False) == before
    assert _manifest(tree, hydration_links=portal.hydration_links) == source
    assert not list(tmp_path.glob(".selfcheck-*"))
    if receipts:
        assert portal.session.issued is not None
        assert lab.db.get_latest_selfcheck_receipt(task, number) == portal.session.issued
