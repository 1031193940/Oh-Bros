"""Hydrated-Git review observation reuse hits and fail-closed security invariants."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import Any, cast

import pytest

from oh_bros import bench
from oh_bros.contracts import AcceptanceCriterion, AccessMode, CheckMode, ParsedFinding, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review, review_replay as replay, verifier
from oh_bros.quality.baseline import baseline_cache_key, compute_frozen_dir_digest
from oh_bros.quality.report_parser import parse_claimed_report
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import hydrate, integrator as hub
from oh_bros.workspace.hydrate import HydrationResult, remove_entry, worktree_venv_bin
from oh_bros.workspace.isolation import _norm_link_target
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

DEFAULT_PYVENV_CFG = (
    "home = /usr/bin\nimplementation = CPython\nversion_info = 3.12.3\ninclude-system-site-packages = false\n"
)


class _DummyLock:
    def __init__(self) -> None:
        self.released = False

    def release(self) -> None:
        self.released = True

    def reacquire(self) -> None:
        self.released = False


def _create_fake_venv(work_dir: Path, pyvenv_cfg: str = DEFAULT_PYVENV_CFG) -> None:
    bindir = worktree_venv_bin(work_dir)
    bindir.mkdir(parents=True, exist_ok=True)
    (work_dir / ".venv" / "pyvenv.cfg").write_text(pyvenv_cfg, encoding="utf-8")
    py_exe = bindir / ("python.exe" if sys.platform == "win32" else "python")
    if not py_exe.exists():
        py_exe.write_bytes(b"")
    if sys.platform != "win32":
        os.chmod(py_exe, 0o755)


def _link_identity(target: Path) -> dict[str, Any]:
    st = os.lstat(target)
    return {
        "target_realpath": _norm_link_target(os.path.realpath(target)),
        "target_dev": int(st.st_dev),
        "target_ino": int(st.st_ino),
        "target_is_dir": True,
    }


def _install_fake_hydrate(
    monkeypatch: pytest.MonkeyPatch, *, int_wt: Path,
    pyvenv_cfg: str | Callable[[Path], str] = DEFAULT_PYVENV_CFG,
    shared_node_modules: Path | None = None,
) -> list[Path]:
    hydrated_dirs: list[Path] = []
    int_wt_resolved = int_wt.resolve()

    def fake_hydrate(
        *, project_root: Path, work_dir: Path, read_only: bool, attempt_dir: Path,
        contract: ProjectContract, **_kwargs: Any,
    ) -> HydrationResult:
        _ = (project_root, read_only, contract)
        hydrated_dirs.append(work_dir)
        cfg_text = pyvenv_cfg(work_dir) if callable(pyvenv_cfg) else pyvenv_cfg
        _create_fake_venv(work_dir, cfg_text)
        result = HydrationResult(ok=True, steps_run=["python:fake_venv"])
        if shared_node_modules is not None and work_dir.resolve() == int_wt_resolved:
            wt_nm = work_dir / "node_modules"
            if not os.path.lexists(wt_nm):
                assert hydrate._create_readonly_link(wt_nm, shared_node_modules)
            if os.path.lexists(wt_nm) and hub.is_reparse_or_symlink(wt_nm):
                norm_target = _norm_link_target(os.readlink(wt_nm))
                ident = _link_identity(shared_node_modules)
                result.allowed_reparse.add("node_modules")
                result.allowed_reparse_targets["node_modules"] = norm_target
                result.allowed_reparse_target_identities["node_modules"] = ident
                result.manifest_entries.append(
                    {"rel_path": "node_modules", "resolved_target": str(shared_node_modules.resolve()),
                     "normalized_target": norm_target, **ident}
                )
        manifest_path = attempt_dir / "hydration_manifest.json"
        write_text_atomic(manifest_path, json.dumps({
            "steps_run": result.steps_run, "allowed_reparse": result.manifest_entries,
            "allowed_reparse_targets": result.allowed_reparse_targets,
            "allowed_reparse_target_identities": result.allowed_reparse_target_identities,
            "copied_env_files": [], "extra_env_keys": [],
        }))
        result.manifest_path = manifest_path
        return result

    monkeypatch.setattr(hub, "hydrate_workspace", fake_hydrate)
    return hydrated_dirs


def _setup_hydrated_git_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, run_id: str = "hydrated-git",
    criterion_id: str = "unit", cmd: str = "python -m pytest -q tests/test_app.py",
    mode: CheckMode | None = None, baseline_required: bool = False,
    seed_baseline: dict[str, Any] | None = None, check_return: tuple[int, str, list[str]] = (0, "1 passed", []),
    red_case_ids: list[str] | None = None, shared_node_modules: Path | None = None,
    extra_files: dict[str, str] | None = None, isolate_verify_wt: bool = True,
    pyvenv_cfg: str | Callable[[Path], str] = DEFAULT_PYVENV_CFG,
) -> dict[str, Any]:
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    repo = tmp_path / f"repo-{run_id}"
    contract_doc: dict[str, Any] = {
        "hydration": {"mode": "auto", "python": {"strategy": "none"}, "node": {"strategy": "none"}},
        "verification": {"baseline_required": baseline_required},
    }
    files = {
        ".gitignore": ".venv/\nnode_modules/\n__pycache__/\n.pytest_cache/\n",
        "pyproject.toml": '[project]\nname = "demo"\nversion = "0.1.0"\n',
        "uv.lock": "version = 1\n",
        "src/app.py": "def value() -> int:\n    return 1\n",
        "tests/test_app.py": "def test_value() -> None:\n    assert True\n",
        ".oh-bros.yaml": json.dumps(contract_doc),
        **(extra_files or {}),
    }
    base = bench._init_git_repo(repo, files)
    db.ensure_run(run_id, str(repo), base_commit=base)
    branch, int_wt = hub._ensure_git_integration_env(db.get_run(run_id) or {}, ledger=db, paths=paths)

    ac = AcceptanceCriterion(id=criterion_id, text="check passes", check=cmd, mode=mode)
    brief = TaskBrief(goal="Update app value", access=AccessMode.WRITE, write_scope=["src/app.py"], acceptance_criteria=[ac])
    writer_row, _ = db.prepare_task(
        run_id=run_id, request_id=f"writer-{run_id}", project_root=str(repo), brief=brief,
        agent_id="claude-code", family="anthropic", model="claude-flagship", effort="high",
    )
    writer_id = str(writer_row["task_id"])
    if red_case_ids is not None:
        obs_payload = {"observed": {"checks": [{
            "id": criterion_id, "cmd": cmd, "mode": mode or "red_to_green",
            "passed": True, "exit_code": 0, "red_case_ids": list(red_case_ids),
        }]}}
        with closing(sqlite3.connect(db.db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET result_json = ? WHERE task_id = ?", (json.dumps(obs_payload), writer_id))

    (int_wt / "src" / "app.py").write_text("def value() -> int:\n    return 2\n", encoding="utf-8")
    bench._run_git(int_wt, "add", "src/app.py")
    bench._run_git(int_wt, "-c", "user.name=OhBrosTest", "-c", "user.email=test@example.invalid", "commit", "-m", "update")
    head = hub._git_revision(int_wt)
    db.mark_task_integrated(run_id=run_id, task_id=writer_id, status="merged", commit_sha=head)

    if seed_baseline is not None:
        contract = load_project_contract(repo)
        writers = hub._integrated_write_tasks(db.list_tasks(run_id), {writer_id})
        logical: list[Any] = []
        hub._collect_integration_checks(writers, contract, changed_files=["src/app.py"], logical_out=logical)
        logical_ac = ac.model_copy(update={"id": logical[0].logical_id})
        repo_hash = hashlib.sha256(str(repo.resolve()).encode("utf-8")).hexdigest()[:12]
        cache_key = baseline_cache_key(
            logical_ac, contract, project_root=repo, effective_env={}, frozen_digest=compute_frozen_dir_digest(None)
        )
        db.save_baseline(
            repo_hash=repo_hash, base_commit=base, check_id=cache_key, exit_code=int(seed_baseline["exit_code"]),
            failed_cases=list(seed_baseline.get("failed_cases", [])), excerpt=str(seed_baseline.get("excerpt", "")),
        )

    (paths.config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  exact_check_sharing: true\n  review_observation_reuse: true\n", encoding="utf-8"
    )
    hydrated_dirs = _install_fake_hydrate(
        monkeypatch, int_wt=int_wt, pyvenv_cfg=pyvenv_cfg, shared_node_modules=shared_node_modules
    )
    verify_cwds: list[Path] = []

    def fake_run_check(check_cmd: str, **kwargs: Any) -> tuple[int, str, list[str]]:
        _ = check_cmd
        verify_cwds.append(Path(kwargs["cwd"]))
        if (passed_cases := kwargs.get("pytest_passed_cases")) is not None and red_case_ids:
            passed_cases.update(red_case_ids)
        return check_return

    monkeypatch.setattr(verifier, "run_trusted_check_command", fake_run_check)
    run_dir = paths.runs_dir / run_id
    outcome = hub.IntegrationOutcome(integration_branch=branch, integration_worktree=str(int_wt))
    hub._verify_integration(
        db.get_run(run_id) or {}, db, outcome, run_dir, batch_mode=True, paths=paths,
        release_lock_during_verify=isolate_verify_wt,
        lock_handle=cast(Any, _DummyLock()) if isolate_verify_wt else None,
    )
    assert outcome.verification_passed, outcome.verification_detail
    if isolate_verify_wt:
        assert verify_cwds and verify_cwds[0].resolve() != int_wt.resolve()
        assert len(hydrated_dirs) >= 2 and any(d.resolve() != int_wt.resolve() for d in hydrated_dirs)

    pack = blind_review.build_blind_review_pack(run_id, target="integration", ledger=db, paths=paths, include_context_pack=False)
    return {
        "run_id": run_id, "paths": paths, "db": db, "repo": repo, "int_wt": int_wt, "run_dir": run_dir,
        "meta": replay.load_pack_replay_metadata(pack.pack_path), "state_id": f"git:{head}", "spec_digest": pack.spec_digest,
    }


def _run_review_replay(
    ctx: dict[str, Any], monkeypatch: pytest.MonkeyPatch, *, summary: str,
    finding_detail: str = "wrong return value", finding_kind: str = "bug",
    finding_location: str = "src/app.py:2", criterion_id: str = "AC-0001", as_json: bool = False,
) -> tuple[list[Any], list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(replay, "_run_replay_check", lambda **kw: (0, "1 passed", calls.append(kw) or []))
    if as_json:
        report = json.dumps({
            "status": "done", "verdict": "fail", "summary": summary,
            "findings": [{
                "severity": "high", "kind": finding_kind, "location": finding_location,
                "criterion_id": criterion_id, "detail": finding_detail,
            }],
        })
    else:
        report = (
            f"## Status\ndone\n## Summary\nVerdict: fail\n{summary}\n"
            f"## Findings\n- [high][{finding_kind}] {finding_location} — criterion_id={criterion_id} {finding_detail}\n"
        )
    claimed = parse_claimed_report(report)
    receipts = replay.replay_cited_frozen_checks(
        run_id=ctx["run_id"], review_target="integration", review_text=report, findings=claimed.findings,
        review_verdict="fail", review_meta=ctx["meta"], ledger=ctx["db"], paths=ctx["paths"],
        project_root=ctx["repo"], review_observation_reuse=True,
    )
    return receipts, calls


def _rewrite_observation_row(ctx: dict[str, Any], updates: dict[str, Any]) -> None:
    """Consistently rewrite stored observation, checks_json, and proof.json to isolate row-level guards."""
    db: Ledger = ctx["db"]
    run_id, state_id, spec_digest = ctx["run_id"], ctx["state_id"], ctx["spec_digest"]
    gen = db.get_integration_verify_gen(run_id)
    obs = db.list_integration_observations(run_id, state_id=state_id, spec_digest=spec_digest, verify_gen=gen)[0]
    row = {**json.loads(obs["result_json"]), **updates}
    new_json = json.dumps(row, sort_keys=True, separators=(",", ":"))
    new_digest = hashlib.sha256(new_json.encode("utf-8")).hexdigest()
    entry = dict(row, evidence_digest=new_digest, evidence_ref=[run_id, state_id, spec_digest, gen, obs["logical_id"]])
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE integration_observations SET result_json = ?, evidence_digest = ? "
            "WHERE run_id = ? AND state_id = ? AND spec_digest = ? AND verify_gen = ? AND logical_id = ?",
            (new_json, new_digest, run_id, state_id, spec_digest, gen, obs["logical_id"]),
        )
        conn.execute(
            "UPDATE integration_verifications SET checks_json = ? "
            "WHERE run_id = ? AND integration_state_id = ? AND spec_digest = ? AND verification_level = 'full'",
            (json.dumps([entry]), run_id, state_id, spec_digest),
        )
    proof_path = ctx["run_dir"] / "integration" / "proof.json"
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    proof["checks"] = [entry]
    os.chmod(proof_path, 0o644)
    proof_path.write_text(json.dumps(proof, indent=2, ensure_ascii=False), encoding="utf-8")


@pytest.mark.parametrize("as_json", [False, True])
@pytest.mark.parametrize("summary", [
    "本轮独立盲审仅做静态代码检查，本会话未重跑测试。criterion: AC-0001 inspected src/app.py:2",
    "独立跨家族全量盲审完成，未复跑且未独立复核单测。criterion: AC-0001 inspected src/app.py:2",
    "独立复核只读代码审查完成，未重跑验证命令。criterion: AC-0001 inspected src/app.py:2",
    "Independent blind review (read-only): did not re-run checks. criterion: AC-0001 inspected src/app.py:2",
    "Independent review complete; checks were not re-run locally. criterion: AC-0001 inspected src/app.py:2",
])
def test_hydrated_git_isolated_verify_no_regression_disclaimer_hit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, as_json: bool, summary: str
) -> None:
    ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="hit-run", mode=None)
    receipts, calls = _run_review_replay(ctx, monkeypatch, summary=summary, as_json=as_json)
    assert len(receipts) == 1
    receipt = receipts[0]
    assert (receipt.criterion_id, receipt.source, receipt.verdict) == ("unit", "integration_observation", "contradicted")
    assert receipt.passed is True and receipt.exit_code == 0 and receipt.binding_sha256 and calls == []


def test_hydrated_git_approved_node_modules_junction_hit_and_tamper_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shared_nm = tmp_path / "shared_node_modules"
    (shared_nm / "pkg").mkdir(parents=True)
    (shared_nm / "pkg" / "index.js").write_text("module.exports = 1;\n", encoding="utf-8")
    ctx = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="junction-run", shared_node_modules=shared_nm, isolate_verify_wt=True
    )
    wt_nm = ctx["int_wt"] / "node_modules"
    try:
        assert hub.is_reparse_or_symlink(wt_nm)
        receipts, calls = _run_review_replay(ctx, monkeypatch, summary="Independent blind review; did not re-run.")
        assert receipts[0].source == "integration_observation" and calls == []
        rogue_nm = tmp_path / "rogue_node_modules"
        rogue_nm.mkdir()
        remove_entry(wt_nm)
        assert hydrate._create_readonly_link(wt_nm, rogue_nm)
        receipts_bad, calls_bad = _run_review_replay(ctx, monkeypatch, summary="Independent blind review; did not re-run.")
        assert receipts_bad[0].source == "replay" and len(calls_bad) == 1
    finally:
        if os.path.lexists(wt_nm):
            remove_entry(wt_nm)


@pytest.mark.parametrize(("cid", "test_file", "expect_hit"), [
    ("timeout-unit", "tests/test_timeout_salvage.py", True),
    ("parallel-unit", "tests/test_parallel_writers.py", True),
    ("independent-unit", "tests/test_independent_review.py", True),
    ("race-unit", "tests/test_app.py", False),
    ("unit", "tests/test_flaky_net.py", False),
    ("unit", "tests/test_random_order.py", False),
])
def test_check_nondeterminism_filter_precision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cid: str, test_file: str, expect_hit: bool
) -> None:
    extra = {test_file: "def test_ok() -> None:\n    assert True\n"} if test_file != "tests/test_app.py" else None
    ctx = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="filter-run", criterion_id=cid, cmd=f"python -m pytest -q {test_file}", extra_files=extra
    )
    receipts, calls = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts[0].source == ("integration_observation" if expect_hit else "replay")
    assert len(calls) == (0 if expect_hit else 1)


def test_env_pyvenv_cfg_and_generation_drift_miss(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ctx_env = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="env-drift")
    monkeypatch.setenv("REPLAY_TEST_CHANGE", "1")
    receipts, calls = _run_review_replay(ctx_env, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts[0].source == "replay" and len(calls) == 1
    monkeypatch.delenv("REPLAY_TEST_CHANGE", raising=False)

    ctx_venv = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="venv-drift")
    (ctx_venv["int_wt"] / ".venv" / "pyvenv.cfg").write_text(DEFAULT_PYVENV_CFG + "prompt = changed\n", encoding="utf-8")
    receipts_v, calls_v = _run_review_replay(ctx_venv, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_v[0].source == "replay" and len(calls_v) == 1

    ctx_gen = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="gen-bump")
    ctx_gen["db"].bump_integration_verify_gen(ctx_gen["run_id"])
    receipts_g, calls_g = _run_review_replay(ctx_gen, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_g[0].source == "replay" and len(calls_g) == 1


@pytest.mark.parametrize(("rel_path", "new_text"), [
    ("uv.lock", "version = 2\n"),
    ("src/app.py", "def value() -> int:\n    return 999\n"),
])
def test_lockfile_and_tree_drift_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rel_path: str, new_text: str
) -> None:
    ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="drift-run")
    contract = load_project_contract(ctx["repo"])
    catalog = replay.parse_approved_check_specs(ctx["meta"]) or {}
    (ctx["int_wt"] / rel_path).write_text(new_text, encoding="utf-8")
    hits = hub.collect_integration_observations(
        ctx["db"], ctx["db"].get_run(ctx["run_id"]) or {}, ctx["run_dir"], ctx["int_wt"],
        None, ctx["state_id"], ctx["spec_digest"], contract, catalog, ["unit"],
    )
    assert hits == {}
    receipts, _ = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert all(r.source != "integration_observation" for r in receipts)


def test_pyvenv_cfg_worktree_prompt_and_command_hit_and_real_drift_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def pyvenv_for_dir(work_dir: Path) -> str:
        return (
            f"{DEFAULT_PYVENV_CFG}"
            f"command = /usr/bin/python3 -m venv {work_dir / '.venv'}\n"
            f"prompt = {work_dir.name}\n"
        )

    ctx = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="pyvenv-canon", pyvenv_cfg=pyvenv_for_dir, isolate_verify_wt=True
    )
    receipts, calls = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert len(receipts) == 1
    assert (receipts[0].criterion_id, receipts[0].source, receipts[0].verdict) == (
        "unit", "integration_observation", "contradicted"
    )
    assert calls == []

    int_wt: Path = ctx["int_wt"]
    cfg_path = int_wt / ".venv" / "pyvenv.cfg"
    base_cfg = pyvenv_for_dir(int_wt)
    for drifted in (
        base_cfg.replace("home = /usr/bin", "home = /opt/other-python/bin"),
        base_cfg.replace("version_info = 3.12.3", "version_info = 3.12.9"),
        base_cfg.replace("include-system-site-packages = false", "include-system-site-packages = true"),
        base_cfg.replace(f"prompt = {int_wt.name}", "prompt = oh-bros"),
    ):
        cfg_path.write_text(drifted, encoding="utf-8")
        receipts_d, calls_d = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
        assert receipts_d[0].source == "replay" and len(calls_d) == 1

    cfg_path.write_text(base_cfg, encoding="utf-8")
    receipts_ok, calls_ok = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_ok[0].source == "integration_observation" and calls_ok == []


def test_baseline_required_clean_hit_and_failing_baseline_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx_hit = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="baseline-clean-hit", baseline_required=True,
        seed_baseline={"exit_code": 0, "failed_cases": [], "excerpt": "1 passed"},
        check_return=(0, "1 passed", []),
    )
    gen_hit = ctx_hit["db"].get_integration_verify_gen(ctx_hit["run_id"])
    obs_hit = ctx_hit["db"].list_integration_observations(
        ctx_hit["run_id"], state_id=ctx_hit["state_id"], spec_digest=ctx_hit["spec_digest"], verify_gen=gen_hit
    )[0]
    assert json.loads(obs_hit["result_json"])["baseline_exit_code"] == 0
    receipts_h, calls_h = _run_review_replay(ctx_hit, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert len(receipts_h) == 1
    assert (receipts_h[0].criterion_id, receipts_h[0].source, receipts_h[0].verdict) == (
        "unit", "integration_observation", "contradicted"
    )
    assert receipts_h[0].passed is True and receipts_h[0].exit_code == 0 and calls_h == []

    ctx_miss = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="baseline-fail-miss", baseline_required=True,
        seed_baseline={"exit_code": 1, "failed_cases": ["tests/test_app.py::test_old"], "excerpt": "FAILED"},
        check_return=(0, "1 passed", []),
    )
    gen_miss = ctx_miss["db"].get_integration_verify_gen(ctx_miss["run_id"])
    obs_miss = ctx_miss["db"].list_integration_observations(
        ctx_miss["run_id"], state_id=ctx_miss["state_id"], spec_digest=ctx_miss["spec_digest"], verify_gen=gen_miss
    )[0]
    assert json.loads(obs_miss["result_json"])["baseline_exit_code"] == 1
    receipts_m, calls_m = _run_review_replay(ctx_miss, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_m[0].source == "replay" and len(calls_m) == 1


def test_baseline_masked_no_regression_dirty_rows_and_red_to_green_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx_masked = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="masked-no-reg", baseline_required=True,
        seed_baseline={"exit_code": 1, "failed_cases": ["tests/test_app.py::test_old"], "excerpt": "FAILED"},
        check_return=(1, "FAILED tests/test_app.py::test_old", ["tests/test_app.py::test_old"]),
    )
    receipts_m, calls_m = _run_review_replay(ctx_masked, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_m[0].source == "replay" and len(calls_m) == 1

    for idx, mutation in enumerate([
        {"baseline_exit_code": 1},
        {"baseline_exit_code": False},
        {"baseline_exit_code": True},
        {"preexisting_failures": ["tests/test_app.py::test_old"]},
        {"exit_code": 1},
        {"passed": False},
    ]):
        ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id=f"obs-guard-{idx}")
        _rewrite_observation_row(ctx, mutation)
        receipts, calls = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。")
        assert receipts[0].source == "replay" and len(calls) == 1

    ctx_r2g = _setup_hydrated_git_run(
        tmp_path, monkeypatch, run_id="red-to-green", criterion_id="fix",
        mode="red_to_green", red_case_ids=["tests/test_app.py::test_value"],
    )
    receipts_r, calls_r = _run_review_replay(ctx_r2g, monkeypatch, summary="独立盲审，本会话未重跑。")
    assert receipts_r[0].source == "replay" and len(calls_r) == 1


@pytest.mark.parametrize("prose", [
    "Note: subtle race condition in shared state.",
    "Note: behavior looks flaky across repeated executions.",
])
def test_non_list_findings_prose_nondeterminism_misses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, prose: str
) -> None:
    ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="findings-prose")
    report = (
        "## Status\ndone\n## Summary\nVerdict: fail\n独立盲审，本会话未重跑。\n"
        f"## Findings\n{prose}\n\n"
        "- [high][bug] src/app.py:2 — criterion_id=AC-0001 wrong return value\n"
    )
    claimed = parse_claimed_report(report)
    assert len(claimed.findings) == 1
    assert "race" not in claimed.findings[0].detail.lower()
    assert "flaky" not in claimed.findings[0].detail.lower()
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(replay, "_run_replay_check", lambda **kw: (0, "1 passed", calls.append(kw) or []))
    receipts = replay.replay_cited_frozen_checks(
        run_id=ctx["run_id"], review_target="integration", review_text=report, findings=claimed.findings,
        review_verdict="fail", review_meta=ctx["meta"], ledger=ctx["db"], paths=ctx["paths"],
        project_root=ctx["repo"], review_observation_reuse=True,
    )
    assert len(receipts) == 1
    assert receipts[0].source == "replay" and len(calls) == 1


@pytest.mark.parametrize("cue", ["race condition", "flaky assertion", "存在竞态风险", "偶发失败"])
def test_findings_with_nondeterminism_cues_miss(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cue: str
) -> None:
    ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="finding-cue")
    receipts, calls = _run_review_replay(ctx, monkeypatch, summary="独立盲审，本会话未重跑。", finding_detail=f"bug: {cue}")
    assert receipts[0].source == "replay" and len(calls) == 1


@pytest.mark.parametrize("demand", [
    "Independent blind review; did not re-run, but host must re-run unit check.",
    "Checks were not re-run; should re-run before merge.",
    "This change needs to re-run the test suite.",
    "本会话未重跑，但该改动需要重跑单测确认。",
    "独立盲审发现风险，需要复跑验证。",
    "必须独立复核测试结果。",
])
def test_affirmative_rerun_demand_in_summary_misses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, demand: str
) -> None:
    ctx = _setup_hydrated_git_run(tmp_path, monkeypatch, run_id="rerun-demand")
    receipts, calls = _run_review_replay(ctx, monkeypatch, summary=demand)
    assert receipts[0].source == "replay" and len(calls) == 1


def test_canonical_binding_env_and_requires_independent_replay_helpers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project, wt_a, wt_b = tmp_path / "proj", tmp_path / "wt-a", tmp_path / "wt-b"
    project.mkdir()
    _create_fake_venv(wt_a)
    _create_fake_venv(wt_b)
    contract = ProjectContract.model_validate({"verification": {"env_allowlist": ["ALLOW_FLAG"]}})
    (project / ".env").write_text("ALLOW_FLAG=v1\n", encoding="utf-8")

    env_a = hub._canonical_binding_env(
        wt_a, project, contract, extra_env={
            "POSIX_REF": f"{wt_a.resolve().as_posix()}/sub/file.txt",
            "SIBLING_REF": f"{wt_a.resolve()}2/evil",
            "EXT_REF": str(tmp_path / "external" / "dir"),
        },
    )
    env_b = hub._canonical_binding_env(
        wt_b, project, contract, extra_env={
            "POSIX_REF": f"{wt_b.resolve().as_posix()}/sub/file.txt",
            "SIBLING_REF": f"{wt_a.resolve()}2/evil",
            "EXT_REF": str(tmp_path / "external" / "dir"),
        },
    )
    assert env_a == env_b and env_a["VIRTUAL_ENV"].startswith("<WORKTREE>")
    assert env_a["POSIX_REF"] == "<WORKTREE>/sub/file.txt"
    assert "<WORKTREE>" not in env_a["SIBLING_REF"] and "<WORKTREE>" not in env_a["EXT_REF"]

    env_before = hub._canonical_binding_env(wt_a, project, contract)
    monkeypatch.setenv("REPLAY_TEST_CHANGE", "1")
    assert hub._canonical_binding_env(wt_b, project, contract) != env_before
    monkeypatch.delenv("REPLAY_TEST_CHANGE", raising=False)
    (project / ".env").write_text("ALLOW_FLAG=v2\n", encoding="utf-8")
    assert hub._canonical_binding_env(wt_b, project, contract) != env_before

    clean = [ParsedFinding(severity="high", kind="bug", location="src/app.py:2", detail="wrong output")]
    assert not replay._requires_independent_replay("## Summary\n独立跨家族全量盲审，未重跑、未复跑、未独立复核。\n## Findings\n- wrong", clean)
    assert not replay._requires_independent_replay("## Summary\nIndependent blind review; did not re-run (not re-run).\n## Findings\n- wrong", clean)
    assert replay._requires_independent_replay("## Summary\nClean\n## Findings\n- x", [ParsedFinding(severity="high", kind="race", location="a.py:1", detail="x")])
    assert replay._requires_independent_replay("## Summary\nClean\n## Findings\n- x", [ParsedFinding(severity="high", kind="bug", location="flaky.py:1", detail="x")])
    assert replay._requires_independent_replay("## Summary\n本会话未重跑，需要重跑。\n## Findings\n- wrong", clean)
    assert replay._requires_independent_replay("## Summary\nDid not re-run; must re-run.\n## Findings\n- wrong", clean)
    assert replay._requires_independent_replay(
        "## Summary\nIndependent blind review; did not re-run.\n## Findings\nNon-list prose about a race.\n\n- wrong",
        clean,
    )
    assert replay._requires_independent_replay(
        "## Summary\nIndependent blind review; did not re-run.\n## Findings\n- wrong\n\n## Findings\nFlaky check.",
        clean,
    )
    assert replay._requires_independent_replay(
        "## Summary\nClean.\n## Findings\nDid not re-run.\n\n- wrong",
        clean,
    )

    wt_p1, wt_p2, wt_empty = tmp_path / "wt", tmp_path / "abc-int", tmp_path / "no-venv"
    wt_empty.mkdir()
    _create_fake_venv(wt_p1, f"{DEFAULT_PYVENV_CFG}command = /usr/bin/python3 -m venv {wt_p1 / '.venv'}\nprompt = wt\n")
    _create_fake_venv(wt_p2, f"{DEFAULT_PYVENV_CFG}command = /usr/bin/python3 -m venv {wt_p2 / '.venv'}\nprompt = abc-int\n")
    assert hub._binding_lockfiles(wt_p1) == hub._binding_lockfiles(wt_p2)
    assert hub._binding_lockfiles(wt_empty)[".venv/pyvenv.cfg"] is None
    if os.name == "nt" or sys.platform == "win32":
        _create_fake_venv(wt_p1, f"{DEFAULT_PYVENV_CFG}command = /usr/bin/python3 -m venv {wt_p1 / '.venv'}\nprompt = WT\n")
        assert hub._binding_lockfiles(wt_p1) == hub._binding_lockfiles(wt_p2)
    _create_fake_venv(wt_p1, f"{DEFAULT_PYVENV_CFG}command = /usr/bin/python3 -m venv {wt_p1 / '.venv'}\nprompt = {wt_p1}\n")
    assert hub._binding_lockfiles(wt_p1) == hub._binding_lockfiles(wt_p2)
    _create_fake_venv(wt_p1, f"{DEFAULT_PYVENV_CFG}prompt = oh-bros\n")
    assert hub._binding_lockfiles(wt_p1) != hub._binding_lockfiles(wt_p2)
    (wt_p1 / ".venv" / "pyvenv.cfg").write_bytes(b"\xff\xfe\x00invalid")
    assert hub._binding_lockfiles(wt_p1)[".venv/pyvenv.cfg"] == hub._sha256(wt_p1 / ".venv" / "pyvenv.cfg")
    assert hub._binding_lockfiles(wt_p1)[".venv/pyvenv.cfg"] is not None
