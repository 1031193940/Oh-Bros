"""Exercise the M2 integration boundaries with real git worktrees and the SQLite ledger."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from textwrap import dedent
from threading import Barrier

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ClaimedReport,
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.baseline import ensure_baseline
from oh_bros.runner import execute_task
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from oh_bros.workspace.project_contract import load_project_contract
from test_m2_pipeline import _init_git_repo, _setup_mock_env


def git(worktree: Path, *args: str) -> bytes:
    return subprocess.run(["git", *args], cwd=worktree, check=True, capture_output=True).stdout


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    for key, directory in (("DATA_DIR", "data"), ("CONFIG_DIR", "config"), ("CACHE_DIR", "cache"),
                           ("WORKTREE_ROOT", "worktrees")):
        monkeypatch.setenv(f"OH_BROS_{key}", str(tmp_path / directory))
    return tmp_path / "repo", Ledger(resolve_paths().db_path)


_DISPATCH_GRANTS = {}


def ready_task(repo, ledger, worktree, name, scope, *, deps=(), run="r-integration", base=None):
    """Provide completed worker output independently of the runner's dispatch-time dependency gate."""
    row, _ = ledger.prepare_task(
        run_id=run, request_id=name, project_root=str(repo), agent_id="native:worker", family="native",
        model=None, effort=None, base_commit=base,
        brief=TaskBrief(goal=name, risk=RiskLevel.LOW, access=AccessMode.WRITE, write_scope=scope, depends_on=list(deps)),
    )
    if base:
        git(repo, "worktree", "add", "--detach", str(worktree), base)
    else:
        baseline = resolve_paths().runs_dir / run / "baseline_snapshot"
        if not baseline.exists():
            shutil.copytree(repo, baseline)
        shutil.copytree(baseline, worktree)
    ledger.set_task_paths(row["task_id"], worktree_path=str(worktree))
    _DISPATCH_GRANTS[row["task_id"]] = row["lease_token"]
    return row["task_id"]


def accept(ledger, task_id, lease_token=None):
    if lease_token is None:
        lease_token = _DISPATCH_GRANTS.get(task_id)
    row = ledger.get_task(task_id)
    if row["state"] == "prepared":
        if ledger.get_unmet_dependencies(task_id):
            # Seed succeeded output directly when testing integrator pending_deps behavior
            # independently of `oh_bros_report_submit`'s dispatch-time dependency gate.
            res = TaskExecutionResult(
                task_id=task_id,
                run_id=row["run_id"],
                attempt=int(row["attempt"]) + 1,
                state=TaskState.SUCCEEDED,
                claimed=ClaimedReport(status="done"),
                observed=ObservedReport(
                    agent_id=row["agent_id"],
                    family=row["family"],
                    cwd=row["worktree_path"] or ".",
                    exit_code=0,
                    duration_s=0.01,
                ),
            )
            with ledger._tx(immediate=True) as conn:
                conn.execute(
                    "UPDATE tasks SET state = ?, attempt = ?, revision = revision + 1, result_json = ? WHERE task_id = ?",
                    (TaskState.SUCCEEDED.value, res.attempt, res.model_dump_json(), task_id),
                )
        else:
            report = json.loads(mcp_server.oh_bros_report_submit(row["run_id"], task_id, "## Status\ndone", lease_token=lease_token))
            assert report["ok"], report
        row = ledger.get_task(task_id)
    decision = json.loads(mcp_server.oh_bros_decide(row["run_id"], task_id, row["revision"], "accept"))
    assert decision["ok"], decision
    return decision["integration"]


def _pass_review(ledger, repo, run="r-integration"):
    run_row = ledger.get_run(run)
    run_dir = resolve_paths().runs_dir / run
    gate = integrator.collect_release_gate_evidence(run_row, run_dir, ledger)
    assert gate["proof_ok"], gate
    brief = TaskBrief(
        goal="review integration",
        role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY,
        review_target="integration",
        upstream_refs=["blind-integration-full.md"],
    )
    row, _ = ledger.prepare_task(
        run_id=run,
        request_id="review",
        project_root=str(repo),
        brief=brief,
        agent_id="reviewer",
        family="reviewer",
        model=None,
        effort=None,
    )
    observed = {
        "family": "reviewer",
        "review_target": "integration",
        "integration_state_id": gate["state_id"],
        "spec_digest": gate["spec_digest"],
        "review_policy_digest": gate["review_policy_digest"],
        "contract_sha256": gate["contract_sha256"],
        "review_verdict": "pass",
        "review_coverage_ok": True,
    }
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state = 'succeeded', result_json = ? WHERE task_id = ?",
            (json.dumps({"observed": observed}), row["task_id"]),
        )


def test_git_conflict_restores_index_and_worktree_and_returns_brief(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    first, second = tmp_path / "first", tmp_path / "second"
    scope = ["src/other.py", "part.bin"]
    upstream = ready_task(repo, ledger, first, "first change", scope, base=base)
    downstream = ready_task(repo, ledger, second, "conflicting change", scope, deps=[upstream], base=base)
    (first / "src/other.py").write_bytes(b"VAL = 2\n")
    (second / "src/other.py").write_bytes(b"VAL = 3\n")
    (second / "part.bin").write_bytes(b"\x00\xff")
    assert accept(ledger, upstream)["merged"] == [upstream]
    integration = Path(ledger.get_run("r-integration")["integration_worktree"])
    first_head = git(integration, "rev-parse", "HEAD")

    result = accept(ledger, downstream)
    assert result["merged"] == []
    [conflict] = result["conflicts"]
    pack = Path(conflict["conflict_pack_ref"])
    assert pack == resolve_paths().runs_dir / "r-integration/integration/conflicts" / f"{downstream}.md"
    diagnostic = pack.read_text(encoding="utf-8")
    assert "git apply --3way" in diagnostic
    assert "src/other.py" in diagnostic and "VAL = 2" in diagnostic and "VAL = 3" in diagnostic
    assert conflict["suggested_conflict_brief"]["write_scope"] == scope
    assert conflict["suggested_conflict_brief"]["upstream_refs"] == [str(pack)]
    assert git(integration, "status", "--porcelain=v1", "-uall") == b""
    assert git(integration, "ls-files", "--unmerged") == b""
    assert git(integration, "rev-parse", "HEAD") == first_head
    assert not (integration / "part.bin").exists()
    assert ledger.get_task(downstream)["integrated"] == 0
    assert git(repo, "rev-parse", "HEAD").decode().strip() == base
    assert accept(ledger, downstream)["conflicts"] == [conflict]
    assert [entry["status"] for entry in ledger.list_integrations("r-integration")] == ["merged", "conflict"]


def test_topological_merge_drains_pending_downstream_in_one_accept(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    first, second = tmp_path / "first", tmp_path / "second"
    upstream = ready_task(repo, ledger, first, "upstream", ["src/other.py"], base=base)
    downstream = ready_task(repo, ledger, second, "downstream", ["src/math_mod.py"], deps=[upstream], base=base)
    (first / "src/other.py").unlink()
    (second / "src/math_mod.py").write_bytes(b"def add(a, b):\n    return a + b\n")
    pending = accept(ledger, downstream)
    assert pending["pending_deps"] == [downstream] and pending["merged"] == []
    assert ledger.list_integrations("r-integration") == []

    result = accept(ledger, upstream)
    assert result["merged"] == [upstream, downstream]
    assert result["pending_deps"] == result["conflicts"] == []
    assert accept(ledger, downstream)["merged"] == []
    log = ledger.list_integrations("r-integration")
    assert [(entry["task_id"], entry["status"]) for entry in log] == [(upstream, "merged"), (downstream, "merged")]
    integration = Path(ledger.get_run("r-integration")["integration_worktree"])
    assert git(integration, "rev-parse", "HEAD^").decode().strip() == log[0]["commit_sha"]
    assert not (integration / "src/other.py").exists()
    assert b"return a + b" in git(integration, "show", "HEAD:src/math_mod.py")


def test_git_three_way_combines_distinct_edits_when_direct_apply_fails(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    first, second = tmp_path / "first", tmp_path / "second"
    name = "tests/test_math.py"
    upstream = ready_task(repo, ledger, first, "edit import", [name], base=base)
    downstream = ready_task(repo, ledger, second, "edit assertion", [name], deps=[upstream], base=base)
    (first / name).write_bytes((first / name).read_bytes().replace(b"import add", b"import add as add"))
    (second / name).write_bytes((second / name).read_bytes().replace(b"== 5", b"in [5]"))
    assert accept(ledger, upstream)["merged"] == [upstream]
    integration = Path(ledger.get_run("r-integration")["integration_worktree"])
    patch = tmp_path / "downstream.patch"
    integrator.export_task_patch_git(second, base, patch)
    direct = subprocess.run(["git", "apply", "--check", str(patch)], cwd=integration, capture_output=True)
    assert direct.returncode != 0
    assert accept(ledger, downstream)["merged"] == [downstream]
    combined = git(integration, "show", f"HEAD:{name}")
    assert b"import add as add" in combined and b"in [5]" in combined


def test_git_reroute_carry_diff_reaches_fresh_worker(workspace, tmp_path, monkeypatch):
    repo, ledger = workspace
    _init_git_repo(repo)
    first, second = tmp_path / "interrupted.py", tmp_path / "finish.py"
    first.write_text(
        "from pathlib import Path\nimport sys\n"
        "Path('src/other.py').write_bytes(b'VAL = 7\\n')\n"
        "Path('partial.bin').write_bytes(b'\\x00\\xff\\x07')\n"
        "sys.stderr.write('402 credit balance is too low\\n')\nsys.exit(1)\n", encoding="utf-8",
    )
    second.write_text(
        "from pathlib import Path\n"
        "assert Path('src/other.py').read_text() == 'VAL = 7\\n', 'tracked progress missing'\n"
        "assert Path('partial.bin').read_bytes() == b'\\x00\\xff\\x07', 'binary progress missing'\n"
        "Path('src/other.py').write_bytes(b'VAL = 8\\n')\n"
        "print('## Status\\ndone\\n## Summary\\nFinished carried changes')\n", encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, first, "mock-first", "first-family")
    _setup_mock_env(tmp_path, monkeypatch, second, "mock-next", "next-family")
    prepared = json.loads(mcp_server.oh_bros_prepare(
        run_id="r-carry", request_id="carry", project_root=str(repo), goal="Finish the partial edit",
        risk="low", access="write", agent="mock-first", write_scope=["src/other.py", "partial.bin"],
    ))
    assert prepared["ok"], prepared
    task_id = prepared["task_id"]
    assert execute_task(task_id).state.value == "interrupted"
    previous = ledger.get_task(task_id)
    rerouted = json.loads(mcp_server.oh_bros_decide(
        "r-carry", task_id, previous["revision"], "reroute", reroute_agent="mock-next", handoff_mode="carry_diff",
    ))
    assert rerouted["ok"], rerouted
    attempt = execute_task(task_id)
    following = ledger.get_task(task_id)
    assert following["worktree_path"] != previous["worktree_path"]
    assert attempt.state.value == "succeeded", attempt.observed.failure_detail
    assert (Path(previous["worktree_path"]) / "src/other.py").read_text() == "VAL = 7\n"
    assert (Path(following["worktree_path"]) / "src/other.py").read_text() == "VAL = 8\n"
    assert accept(ledger, task_id)["merged"] == [task_id]
    assert git(repo, "status", "--porcelain") == b""


def test_git_patch_bytes_paths_index_and_guarded_rollback(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    (repo / ".git/info/attributes").write_bytes(b"*.raw -text\n")
    worker = tmp_path / "worker"
    asset = "资源 空格/版本.raw"
    binary = "资源 空格/empty.bin"
    task = ready_task(repo, ledger, worker, "asset edit", [asset, binary, "src/other.py"], base=base)
    payload = b"\x81\r\nsecond line with no newline\xff"
    (worker / asset).parent.mkdir()
    (worker / asset).write_bytes(payload)
    (worker / binary).touch()
    (worker / "src/other.py").unlink()
    (worker / "outside.txt").write_bytes(b"not in write scope")
    git(worker, "add", "-u")
    index_before = git(worker, "ls-files", "--stage", "-z")
    assert accept(ledger, task)["merged"] == [task]
    assert git(worker, "ls-files", "--stage", "-z") == index_before
    integration = Path(ledger.get_run("r-integration")["integration_worktree"])
    assert git(integration, "show", f"HEAD:{asset}") == payload
    assert git(integration, "show", f"HEAD:{binary}") == b""
    assert not (integration / "outside.txt").exists()
    assert git(repo, "config", "user.name").strip() == b"Test User"
    _pass_review(ledger, repo)

    def deliver(mode):
        return integrator.apply_run_to_main("r-integration", mode=mode, ledger=ledger)

    preview = deliver("patch")
    assert preview["ok"] and git(repo, "apply", "--check", "--index", preview["patch"]) == b""
    (repo / asset).parent.mkdir()
    (repo / asset).write_bytes(b"local untracked")
    blocked = deliver("apply")
    assert not blocked["ok"] and asset in blocked["conflicts"]
    assert (repo / asset).read_bytes() == b"local untracked"
    (repo / asset).unlink()
    (repo / "src/math_mod.py").write_bytes(b"staged edit\n")
    git(repo, "add", "src/math_mod.py")
    (repo / "src/math_mod.py").write_bytes(b"unstaged edit\n")
    local_index = git(repo, "show", ":src/math_mod.py")
    original_branch = git(repo, "symbolic-ref", "--short", "HEAD").decode().strip()
    assert deliver("apply")["ok"]
    assert deliver("apply")["already_applied"]
    assert deliver("branch")["ok"] and deliver("patch")["ok"]
    assert not (repo / "src/other.py").exists() and (repo / asset).read_bytes() == payload

    def undo():
        return integrator.rollback_run("r-integration", ledger=ledger)

    git(repo, "checkout", "-b", "another-branch-at-the-same-commit")
    assert not undo()["ok"]
    git(repo, "checkout", original_branch)
    (repo / asset).write_bytes(b"post-apply edit")
    assert not undo()["ok"] and (repo / asset).read_bytes() == b"post-apply edit"
    (repo / asset).write_bytes(payload)
    assert undo()["ok"] and not undo()["ok"]
    assert git(repo, "rev-parse", "HEAD").decode().strip() == base
    assert (repo / "src/math_mod.py").read_bytes() == b"unstaged edit\n"
    assert git(repo, "show", ":src/math_mod.py") == local_index
    assert not (repo / asset).exists() and not (repo / binary).exists()
    assert (repo / "src/other.py").read_text() == "VAL = 1\n"


@pytest.mark.parametrize("use_git", [False, True], ids=["snapshot", "git"])
def test_concurrent_drains_publish_each_task_once(workspace, tmp_path, use_git):
    repo, ledger = workspace
    repo.mkdir()
    base = _init_git_repo(repo) if use_git else None
    tasks = []
    for name in ("a.txt", "b.txt"):
        worker = tmp_path / f"worker-{name}"
        task = ready_task(repo, ledger, worker, name, [name], base=base)
        (worker / name).write_bytes(name.encode())
        ledger.record_decision(run_id="r-integration", task_id=task,
                               expected_revision=ledger.get_task(task)["revision"], decision=DecisionKind.ACCEPT)
        tasks.append(task)
    start = Barrier(2)

    def drain():
        start.wait(timeout=10)
        script = dedent("""
            import json
            from oh_bros.paths import resolve_paths
            from oh_bros.storage.sqlite_ledger import Ledger
            from oh_bros.workspace.integrator import integrate_accepted_tasks
            outcome = integrate_accepted_tasks('r-integration', ledger=Ledger(resolve_paths().db_path))
            print(json.dumps([outcome.merged_tasks, outcome.conflicts]))
        """)
        child = subprocess.run([sys.executable, "-B", "-c", script], capture_output=True, check=True, timeout=60)
        return json.loads(child.stdout)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(drain) for _ in range(2)]
        outcomes = [result.result(timeout=60) for result in results]
    assert all(not conflicts for _, conflicts in outcomes)
    assert sorted(task for merged, _ in outcomes for task in merged) == sorted(tasks)
    log = ledger.list_integrations("r-integration")
    assert sorted(entry["task_id"] for entry in log) == sorted(tasks)
    snapshot = Path(ledger.get_run("r-integration")["integration_worktree"])
    assert [(snapshot / name).read_bytes() for name in ("a.txt", "b.txt")] == [b"a.txt", b"b.txt"]


def test_non_git_conflict_coalesces_identical_deletes_and_preserves_snapshot(workspace, tmp_path):
    repo, ledger = workspace
    repo.mkdir()
    (repo / "scene.bin").write_bytes(b"\x00\x01")
    (repo / "obsolete").write_bytes(b"old")
    first, second, third = (tmp_path / name for name in ("first", "second", "third"))
    scope = ["scene.bin", "obsolete", "unrelated"]
    upstream = ready_task(repo, ledger, first, "first asset", scope)
    (first / "scene.bin").write_bytes(b"\x00\x02")
    (first / "obsolete").unlink()
    assert accept(ledger, upstream)["merged"] == [upstream]
    downstream = ready_task(repo, ledger, second, "same delete", ["obsolete"])
    (second / "obsolete").unlink()
    same = accept(ledger, downstream)
    assert same["merged"] == [downstream] and same["conflicts"] == []
    conflicting = ready_task(repo, ledger, third, "different asset", scope)
    (third / "scene.bin").write_bytes(b"\x00\x03")
    (third / "unrelated").touch()
    snapshot = Path(ledger.get_run("r-integration")["integration_worktree"])
    manifest_path = snapshot.parent / "manifest.json"
    before = manifest_path.read_bytes()
    result = accept(ledger, conflicting)
    [conflict] = result["conflicts"]
    assert result["merged"] == [] and "scene.bin" in Path(conflict["conflict_pack_ref"]).read_text("utf-8")
    assert conflict["suggested_conflict_brief"]["write_scope"] == scope
    assert manifest_path.read_bytes() == before and not (snapshot / "unrelated").exists()
    assert (snapshot / "scene.bin").read_bytes() == b"\x00\x02" and not (snapshot / "obsolete").exists()


def test_non_git_preflight_compensation_and_rollback_protect_live_bytes(workspace, tmp_path, monkeypatch):
    repo, ledger = workspace
    repo.mkdir()
    (repo / "a.bin").write_bytes(b"\x00\x01")
    (repo / "b.bin").write_bytes(b"\x00\x02")
    worker = tmp_path / "worker"
    task = ready_task(repo, ledger, worker, "write three files", ["*"])
    (worker / "a.bin").unlink()
    (worker / "b.bin").write_bytes(b"\x00\x03")
    (worker / "nested").mkdir()
    (worker / "nested/new.bin").write_bytes(b"\xff")
    (worker / "node_modules").mkdir()
    (worker / "node_modules/hydrated").touch()
    assert accept(ledger, task)["merged"] == [task]
    _pass_review(ledger, repo)

    def apply(mode="apply"):
        return integrator.apply_run_to_main("r-integration", mode=mode, ledger=ledger)

    assert not apply("branch")["ok"] and not apply("typo")["ok"] and apply("patch")["ok"]
    assert (repo / "a.bin").read_bytes() == b"\x00\x01"
    snapshot = Path(ledger.get_run("r-integration")["integration_worktree"])
    (snapshot / "nested/new.bin").write_bytes(b"corrupt output")
    assert not apply()["ok"]
    assert (repo / "a.bin").exists() and (repo / "b.bin").read_bytes() == b"\x00\x02"
    (snapshot / "nested/new.bin").write_bytes(b"\xff")

    install = integrator._install_file
    with monkeypatch.context() as fault:
        def deny_last_write(source, target, digest, **kwargs):
            if target == repo / "nested/new.bin":
                raise PermissionError("simulated sharing violation on final replacement")
            install(source, target, digest, **kwargs)

        fault.setattr(integrator, "_install_file", deny_last_write)
        failed = apply()
    assert not failed["ok"] and "sharing violation" in failed["error"]
    assert (repo / "a.bin").read_bytes() == b"\x00\x01" and (repo / "b.bin").read_bytes() == b"\x00\x02"
    assert not (repo / "nested").exists()
    assert ledger.get_run("r-integration")["applied_state"] == "unapplied"

    (repo / "b.bin.ohbros.tmp").write_bytes(b"user-owned sibling")
    assert apply()["ok"] and apply()["already_applied"]
    assert not (repo / "node_modules").exists()
    (repo / "a.bin").write_bytes(b"user recreated deleted file")
    undo = integrator.rollback_run("r-integration", ledger=ledger)
    assert not undo["ok"] and (repo / "b.bin").read_bytes() == b"\x00\x03"
    assert (repo / "nested/new.bin").read_bytes() == b"\xff"
    (repo / "a.bin").unlink()
    backup = resolve_paths().runs_dir / "r-integration/rollback_backup/b.bin"
    backup.write_bytes(b"bad backup")
    assert not integrator.rollback_run("r-integration", ledger=ledger)["ok"] and not (repo / "a.bin").exists()
    backup.write_bytes(b"\x00\x02")
    assert integrator.rollback_run("r-integration", ledger=ledger)["ok"]
    assert (repo / "a.bin").read_bytes() == b"\x00\x01" and (repo / "b.bin").read_bytes() == b"\x00\x02"
    assert (repo / "b.bin.ohbros.tmp").read_bytes() == b"user-owned sibling" and not (repo / "nested").exists()


def test_git_empty_diff_missing_worktree_and_unknown_dependency(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    empty = ready_task(repo, ledger, tmp_path / "empty", "no changes", ["empty"], base=base)
    assert accept(ledger, empty)["merged"] == [empty]
    assert ledger.get_task(empty)["integration_commit"] == base
    missing = ready_task(repo, ledger, tmp_path / "worker", "missing workspace", ["missing"], base=base)
    ledger.set_task_paths(missing, worktree_path=str(tmp_path / "absent"))
    blocked = ready_task(repo, ledger, tmp_path / "blocked", "blocked by absent ID", ["blocked"],
                         base=base, deps=["unregistered-task"])
    assert accept(ledger, blocked)["pending_deps"] == [blocked]
    result = accept(ledger, missing)
    assert result["merged"] == [] and result["pending_deps"] == [blocked]
    assert [conflict["task_id"] for conflict in result["conflicts"]] == [missing]
    assert ledger.get_task(missing)["integrated"] == 0


def test_export_replays_staged_modes_ignored_assets_and_partial_work_in_a_fresh_worktree(workspace, tmp_path):
    repo, _ = workspace
    base = _init_git_repo(repo)
    first, fresh = tmp_path / "first", tmp_path / "fresh"
    git(repo, "worktree", "add", "--detach", str(first), base)
    git(repo, "worktree", "add", "--detach", str(fresh), base)
    (repo / ".git/info/exclude").write_bytes(b"*.asset\n")
    git(first, "config", "core.filemode", "false")
    (first / "partial.asset").write_bytes(b"\x00\xffpartial")
    (first / "outside").write_bytes(b"staged elsewhere")
    (first / "src/other.py").write_bytes(b"VAL = 8\n")
    git(first, "add", "-f", "partial.asset", "outside")
    git(first, "update-index", "--chmod=+x", "src/math_mod.py")
    git(first, "update-index", "--split-index")
    index_before = git(first, "ls-files", "--stage", "-z")
    patch = tmp_path / "carry.patch"
    assert integrator.export_task_patch_git(first, base, patch, write_scope=["partial.asset", "src"])
    git(fresh, "apply", "--3way", "--index", str(patch))
    assert git(first, "ls-files", "--stage", "-z") == index_before
    assert (fresh / "partial.asset").read_bytes() == b"\x00\xffpartial"
    assert (fresh / "src/other.py").read_text() == "VAL = 8\n"
    assert git(fresh, "ls-files", "--stage", "src/math_mod.py").startswith(b"100755 ")
    assert not (fresh / "outside").exists()


def test_non_git_detects_a_live_edit_during_copy(workspace, tmp_path, monkeypatch):
    repo, ledger = workspace
    repo.mkdir()
    (repo / "a").write_bytes(b"original")
    (repo / "b").write_bytes(b"original")
    worker = tmp_path / "worker"
    task = ready_task(repo, ledger, worker, "two edits", ["a", "b"])
    (worker / "a").write_bytes(b"new a")
    (worker / "b").write_bytes(b"new b")
    assert accept(ledger, task)["merged"] == [task]
    _pass_review(ledger, repo)
    snapshot = Path(ledger.get_run("r-integration")["integration_worktree"])
    original_copy = shutil.copy2

    def copy_during_edit(source, target, **kwargs):
        result = original_copy(source, target, **kwargs)
        if source == snapshot / "b" and Path(target).parent == repo:
            (repo / "b").write_bytes(b"live edit")
        return result

    monkeypatch.setattr(shutil, "copy2", copy_during_edit)
    result = integrator.apply_run_to_main("r-integration", mode="apply", ledger=ledger)
    assert not result["ok"] and "changed during copy" in result["error"]
    assert (repo / "a").read_bytes() == b"original"
    assert (repo / "b").read_bytes() == b"live edit"


def test_non_git_retry_after_process_dies_between_replacements(workspace, tmp_path):
    repo, ledger = workspace
    repo.mkdir()
    for name in ("a", "b"):
        (repo / name).write_bytes(b"baseline")
    worker = tmp_path / "worker"
    task = ready_task(repo, ledger, worker, "publish a and b", ["a", "b"])
    for name in ("a", "b"):
        (worker / name).write_bytes(b"published")
    assert accept(ledger, task)["merged"] == [task]
    _pass_review(ledger, repo)
    script = dedent("""
        import os
        import sys
        from pathlib import Path
        from oh_bros.paths import resolve_paths
        from oh_bros.storage.sqlite_ledger import Ledger
        from oh_bros.workspace import integrator
        ledger = Ledger(resolve_paths().db_path)
        destination = Path(ledger.get_run('r-integration')['project_root']) / 'a'
        install = integrator._install_file
        def stop_after_one(source, target, digest, **kwargs):
            install(source, target, digest, **kwargs)
            if target == destination:
                os._exit(86)
        integrator._install_file = stop_after_one
        if sys.argv[1] == 'apply':
            integrator.apply_run_to_main('r-integration', mode='apply', ledger=ledger)
        else:
            integrator.rollback_run('r-integration', ledger=ledger)
    """)
    for operation, expected_state in (("apply", "applying"), ("rollback", "rolling_back")):
        child = subprocess.run([sys.executable, "-B", "-c", script, operation], capture_output=True, timeout=60)
        assert child.returncode == 86, child.stderr
        assert ledger.get_run("r-integration")["applied_state"] == expected_state
        assert (repo / "a").read_bytes() != (repo / "b").read_bytes()
        if operation == "apply":
            assert integrator.apply_run_to_main("r-integration", mode="apply", ledger=ledger)["ok"]
            expected = b"published"
        else:
            assert integrator.rollback_run("r-integration", ledger=ledger)["ok"]
            expected = b"baseline"
        assert (repo / "a").read_bytes() == (repo / "b").read_bytes() == expected


def test_repeated_accept_preserves_differential_verification(workspace, tmp_path):
    repo, ledger = workspace
    repo.mkdir()
    (repo / "check.py").write_text(
        "from pathlib import Path\n"
        "print('FAILED tests/x::test_new' if Path('regression').exists() else 'FAILED tests/x::test_old')\n"
        "raise SystemExit(1)\n", encoding="utf-8",
    )
    (repo / ".oh-bros.yaml").write_text(json.dumps({
        "verification": {"frozen_checks": [{"id": "suite", "cmd": f'\"{sys.executable}\" check.py'}]},
    }), encoding="utf-8")
    first = ready_task(repo, ledger, tmp_path / "first", "existing failures only", ["file"])
    contract = load_project_contract(repo)
    check = contract.verification.frozen_checks[0]
    baseline = ensure_baseline(ledger=ledger, project_root=repo, base_commit=None, baseline_cwd=tmp_path / "first",
                               checks=[AcceptanceCriterion(id=check.id, text=check.id, check=check.cmd)], contract=contract)
    assert baseline["suite"]["failed_cases"] == ["tests/x::test_old"]
    assert accept(ledger, first)["verification_passed"]
    second = ready_task(repo, ledger, tmp_path / "second", "introduce regression", ["regression"])
    (tmp_path / "second/regression").touch()
    failed = accept(ledger, second)
    assert not failed["verification_passed"] and "tests/x::test_new" in failed["verification_detail"]
    repeated = accept(ledger, second)
    assert repeated["merged"] == [] and not repeated["verification_passed"]


def test_shared_run_prefix_does_not_reuse_another_integration_branch(workspace, tmp_path):
    repo, ledger = workspace
    base = _init_git_repo(repo)
    worktrees = []
    branches = []
    for name in ("one", "two"):
        run = f"same-prefix-{name}"
        worker = tmp_path / name
        task = ready_task(repo, ledger, worker, name, [name], base=base, run=run)
        (worker / name).touch()
        assert accept(ledger, task)["merged"] == [task]
        state = ledger.get_run(run)
        worktrees.append(Path(state["integration_worktree"]))
        branches.append(state["integration_branch"])
    assert branches[0] != branches[1] and worktrees[0] != worktrees[1]
    assert not (worktrees[1] / "one").exists() and not (worktrees[0] / "two").exists()
