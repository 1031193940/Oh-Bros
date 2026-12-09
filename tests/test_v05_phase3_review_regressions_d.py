"""Deterministic regressions for Codex Part B Round-1 blind review findings (Phase 3 Wave 2)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import bench, cli, mcp_server
from oh_bros.contracts import AcceptanceCriterion, AccessMode, DecisionKind, RiskLevel, TaskBrief
from oh_bros.paths import resolve_paths, resolve_worktree_root
from oh_bros.storage.artifacts import cap_mcp_json
from oh_bros.storage.sqlite_ledger import Ledger, ScopeConflictError, validate_run_id


@pytest.fixture(name="repo")
def _repo_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    return harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]

RUN = "r-p3-review-d"
CHECK = AcceptanceCriterion(**harness.CHECK)


def _slice(name: str, *, depends_on: tuple[str, ...] = (), path: str | None = None) -> dict[str, object]:
    return {
        "slice_id": name,
        "goal": name,
        "risk": "low",
        "write_scope": [path or f"{name}.txt"],
        "depends_on": list(depends_on),
        "acceptance_criteria": [harness.CHECK],
    }


def _prepare(ledger: Ledger, repo: Path, run_id: str, request_id: str, *, depends_on: list[str], path: str) -> str:
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(repo),
        brief=TaskBrief(
            goal=request_id,
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=[path],
            depends_on=depends_on,
            acceptance_criteria=[CHECK],
        ),
        agent_id="writer",
        family="openai",
        model="gpt",
        effort="high",
    )
    return str(row["task_id"])


def test_transitive_three_node_chain_is_serialized_not_conflicting(repo):
    specs = [
        _slice("one", path="one.txt"),
        _slice("two", depends_on=("one",), path="two.txt"),
        _slice("three", depends_on=("two",), path="one.txt"),
    ]
    result = json.loads(mcp_server.oh_bros_prepare_dag(RUN, str(repo), "transitive chain", specs))
    assert result["ok"], result
    assert set(result["slice_task_map"]) == {"one", "two", "three"}

    ledger = Ledger(resolve_paths().db_path)
    ledger_run = "r-p3-review-d-ledger"
    first = _prepare(ledger, repo, ledger_run, "one", depends_on=[], path="one.txt")
    second = _prepare(ledger, repo, ledger_run, "two", depends_on=[first], path="two.txt")
    third = _prepare(ledger, repo, ledger_run, "three", depends_on=[second], path="one.txt")
    assert third
    # A sibling that is NOT transitively ordered behind the writers is still rejected.
    with pytest.raises(ScopeConflictError):
        _prepare(ledger, repo, ledger_run, "sibling", depends_on=[], path="one.txt")


def test_prepare_dag_rolls_back_failed_and_prior_tasks(repo, monkeypatch):
    real_prepare = mcp_server.oh_bros_prepare
    calls = {"n": 0}

    def flaky_prepare(*args: object, **kwargs: object) -> str:
        raw = real_prepare(*args, **kwargs)
        calls["n"] += 1
        if calls["n"] == 2:
            receipt = json.loads(raw)
            receipt["ok"] = False
            receipt["error"] = "simulated second-task failure"
            return json.dumps(receipt)
        return raw

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", flaky_prepare)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            RUN,
            str(repo),
            "rollback both",
            [_slice("one"), _slice("two", depends_on=("one",))],
        )
    )
    assert result["ok"] is False
    assert "simulated second-task failure" in result["error"]
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.list_tasks(RUN) == []
    assert ledger.list_scope_leases(RUN) == []
    tasks_dir = resolve_paths().runs_dir / RUN / "tasks"
    assert not tasks_dir.exists() or not list(tasks_dir.iterdir())


def test_failed_native_prepare_leaves_no_row_lease_or_task_dir(repo, monkeypatch):
    def boom(*args: object, **kwargs: object) -> object:
        raise sqlite3.OperationalError("fixture native workspace failure")

    monkeypatch.setattr(mcp_server, "prepare_native_write_workspace", boom)
    reply = json.loads(
        mcp_server.oh_bros_prepare(
            "r-p3-review-d-native",
            "native-fail",
            str(repo),
            "native fail",
            role="implement",
            risk="low",
            access="write",
            agent="native:self",
            write_scope=["one.txt"],
            acceptance_criteria=[harness.CHECK],
        )
    )
    assert reply["ok"] is False
    assert "fixture native workspace failure" in reply["error"]
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.find_task_by_request("r-p3-review-d-native", "native-fail") is None
    assert ledger.list_scope_leases("r-p3-review-d-native") == []
    tasks_dir = resolve_paths().runs_dir / "r-p3-review-d-native" / "tasks"
    assert not tasks_dir.exists() or not list(tasks_dir.iterdir())


def test_prepare_dag_large_objective_preserves_slice_map_and_plan_ref(repo):
    objective = "X" * 5000
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-p3-review-d-big", str(repo), objective, [_slice("only")]
        )
    )
    assert result["ok"], result
    assert result["slice_task_map"] == {"only": result["slice_task_map"]["only"]}
    assert len(json.dumps(result, ensure_ascii=False).encode("utf-8")) <= 4096
    plan_ref = Path(result["plan_ref"])
    assert plan_ref.is_file()
    document = json.loads(plan_ref.read_text(encoding="utf-8"))
    assert document["plan"]["objective"] == objective
    assert document["slice_task_map"] == result["slice_task_map"]
    assert document["waves"] == result["waves"]
    assert document["waves"] == [["only"]]


def _plan_payload(run_id: str) -> dict[str, object]:
    return {
        "run_id": run_id,
        "project_root": str(Path.cwd()),
        "objective": "cli regression",
        "stage0_contract": None,
        "stage1_slices": [],
        "wave_count": 0,
        "max_parallelism": 1,
    }


def _write_json(path: Path, payload: object) -> Path:
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


@pytest.mark.parametrize("run_id", ["../evil", "/abs/path", "C:\\evil", ".hidden", "a/b"])
def test_cli_rejects_unsafe_run_id_before_runtime(tmp_path, monkeypatch, capsys, run_id):
    import oh_bros.runtime as runtime_mod

    runtime_cls = Mock()
    monkeypatch.setattr(runtime_mod, "AutonomousDagRuntime", runtime_cls)
    plan_file = _write_json(tmp_path / "plan.json", _plan_payload(run_id))
    rc = cli.main(["run", str(plan_file), "--json"])
    assert rc != 0
    assert runtime_cls.call_count == 0
    error = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert error["ok"] is False
    assert error["error"] == "invalid_plan"

    rc_resume = cli.main(["resume", run_id, "--json"])
    assert rc_resume != 0
    assert runtime_cls.call_count == 0
    error_resume = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert error_resume["error"] == "invalid_run_id"


def test_cli_run_json_handles_runtime_error_without_traceback(tmp_path, monkeypatch, capsys):
    import oh_bros.runtime as runtime_mod

    class FailingRuntime:
        def run_plan(self, *args: object, **kwargs: object) -> object:
            raise RuntimeError("write_scope overlap: one.txt")

    monkeypatch.setattr(runtime_mod, "AutonomousDagRuntime", FailingRuntime)
    plan_file = _write_json(tmp_path / "plan.json", _plan_payload("r-p3-review-d-cli"))
    rc = cli.main(["run", str(plan_file), "--wait", "--json"])
    captured = capsys.readouterr()
    assert rc == 1
    assert "Traceback" not in captured.err
    error = json.loads(captured.err.strip().splitlines()[-1])
    assert error["ok"] is False
    assert error["error"] == "runtime_error"
    assert "write_scope overlap" in error["message"]


def test_cli_run_accepts_plan_ref_receipt(tmp_path, monkeypatch, capsys):
    import oh_bros.runtime as runtime_mod
    from oh_bros.runtime import DagRunState

    plan_file = _write_json(tmp_path / "plan.json", _plan_payload("r-p3-review-d-ref"))
    receipt = _write_json(
        tmp_path / "receipt.json",
        {
            "ok": True,
            "run_id": "r-p3-review-d-ref",
            "plan_ref": str(plan_file),
            "slice_task_map": {"slice": "t-1"},
        },
    )
    seen: dict[str, str] = {}

    class CapturingRuntime:
        def run_plan(self, plan: object, **kwargs: object) -> DagRunState:
            seen["run_id"] = getattr(plan, "run_id")
            return DagRunState(run_id=seen["run_id"], status="completed_ready_for_apply")

    monkeypatch.setattr(runtime_mod, "AutonomousDagRuntime", CapturingRuntime)
    rc = cli.main(["run", str(receipt), "--wait", "--json"])
    assert rc == 0
    assert seen == {"run_id": "r-p3-review-d-ref"}
    output = json.loads(capsys.readouterr().out)
    assert output["run_id"] == "r-p3-review-d-ref"
    assert output["wait"] is True


def test_bench_git_env_is_sanitized(tmp_path, monkeypatch):
    external = tmp_path / "external"
    external_head = bench._init_git_repo(external, {"tracked.txt": "v1"})
    external_index = external / ".git" / "index"
    for key, value in (
        ("GIT_DIR", str(external / ".git")),
        ("GIT_WORK_TREE", str(external)),
        ("GIT_INDEX_FILE", str(external_index)),
        ("GIT_COMMON_DIR", str(external / ".git")),
    ):
        monkeypatch.setenv(key, value)

    bench_repo = tmp_path / "bench"
    bench._init_git_repo(bench_repo, {"bench.txt": "b"})
    assert bench._run_git(external, "rev-parse", "HEAD").stdout.strip() == external_head
    assert (external / "tracked.txt").read_text(encoding="utf-8") == "v1"
    assert bench._run_git(external, "status", "--porcelain").stdout.strip() == ""

    with bench._isolated_bench_env(tmp_path / "isolated"):
        for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
            assert key not in os.environ
    assert os.environ["GIT_DIR"] == str(external / ".git")


def test_bench_temp_base_respects_configured_data_dir(tmp_path, monkeypatch):
    data_dir = tmp_path / "custom-data"
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(data_dir))
    base = bench._bench_temp_base()
    assert base == (data_dir / "_bench_tmp").resolve()
    assert base.is_dir()


def test_bench_warm_replay_uses_observed_latency_delta(monkeypatch):
    monkeypatch.setattr(
        bench,
        "run_quality_suite",
        lambda: {"ok": True, "total_fixtures": 30, "caught": 30},
    )
    common: dict[str, object] = {
        "parallel_checks": {"parallel_speedup": 4.0},
        "batch_integration": {"verification_reduction_x": 4.0},
        "dag_runtime": {"dead_air_ratio": 0.0},
        "shadow_guard": {"unquarantined_misses": 0},
    }
    positive = bench._bench_paired_summary(  # type: ignore[arg-type]
        **common, warm_acp={"process_warm_hit": True, "cold_turn_ms": 1000.0, "warm_turn_ms": 200.0}
    )
    zero = bench._bench_paired_summary(  # type: ignore[arg-type]
        **common, warm_acp={"process_warm_hit": True, "cold_turn_ms": 100.0, "warm_turn_ms": 200.0}
    )
    no_hit = bench._bench_paired_summary(  # type: ignore[arg-type]
        **common, warm_acp={"process_warm_hit": False, "cold_turn_ms": 100.0, "warm_turn_ms": 200.0}
    )
    assert positive["observed_components"]["acp_measured_savings_per_turn_s"] == 0.8
    assert zero["observed_components"]["acp_measured_savings_per_turn_s"] == 0.0
    assert (
        positive["replay_estimates"]["small"]["v05_s"]
        < zero["replay_estimates"]["small"]["v05_s"]
    )
    assert zero["replay_estimates"] == no_hit["replay_estimates"]
    assert positive["ok"] and zero["ok"] and no_hit["ok"]


def test_decide_receipt_does_not_fake_verification_after_deferred_write(repo):
    probe = {"id": "probe", "text": "Run local probe", "check": f"{harness.PY} probe.py probe"}
    writer = harness.ok(
        harness.prepare(repo, "writer", agent="native:self", acceptance_criteria=[probe])
    )
    assert harness.submit(writer["task_id"])["state"] == "succeeded"
    first = json.loads(
        mcp_server.oh_bros_decide(
            harness.RUN,
            writer["task_id"],
            harness.db().get_task(writer["task_id"])["revision"],
            "accept",
            defer_integration_verify=True,
        )
    )
    assert first["ok"] and first["integration"]["verification_passed"] is False

    reader = harness.prepare(
        repo,
        "reader",
        role="explore",
        access="read_only",
        write_scope=[],
        agent="native:research",
        acceptance_criteria=[],
    )
    assert reader["ok"], reader
    assert harness.submit(reader["task_id"])["state"] == "succeeded"
    second = json.loads(
        mcp_server.oh_bros_decide(
            harness.RUN,
            reader["task_id"],
            harness.db().get_task(reader["task_id"])["revision"],
            "accept",
        )
    )
    assert second["ok"], second
    assert second["integration"]["verification_passed"] is False
    detail = second["integration"]["verification_detail"].lower()
    assert "pending" in detail or "deferred" in detail


def test_review_skill_mirror_and_riq_reject_model_downgrade():
    root = Path(__file__).resolve().parents[1]
    canonical = (root / "src/oh_bros/assets/plugin/skills/review/SKILL.md").read_bytes()
    mirror = (root / "plugins/oh-bros/skills/review/SKILL.md").read_bytes()
    assert canonical == mirror
    text = canonical.decode("utf-8")
    paragraphs = [" ".join(part.lower().split()) for part in text.split("\n\n")]
    riq = [part for part in paragraphs if "r-iq" in part]
    assert riq
    paragraph = riq[0]
    assert "never downgrade" in paragraph
    assert "degraded fallback" not in paragraph
    assert "review_independence: degraded" in paragraph
    assert re.search(r"cross[- ]family|independent|different famil", paragraph)
    assert re.search(r"\bstrong(?:er|est)?\b|\bflagship\b", paragraph)
    assert re.search(r"\b(?:fast|flash|weaker|lightweight)\b", paragraph)
    assert re.search(r"\b(?:prefer\w*|prioriti[sz]\w*|choose|use|avoid|only|sole\w*|alone|fallback)\b", paragraph)


# ── R2 Part B: canonical run_id validation ──────────────────────────────────


def test_run_id_validator_rejects_trailing_dot_reserved_and_accepts_underscore(repo):
    assert validate_run_id("_run") == "_run"
    assert validate_run_id("demo") == "demo"
    for bad in (
        "demo.",
        "demo ",
        "demo. ",
        ".hidden",
        "..",
        "x..y",
        "a/b",
        "a\\b",
        "a:b",
        "CON",
        "con.txt",
        "PRN.tar.gz",
        "AUX",
        "NUL",
        "COM1",
        "COM9.dev",
        "LPT1",
        "lpt9.x",
    ):
        with pytest.raises(ValueError):
            validate_run_id(bad)

    paths = resolve_paths()
    assert mcp_server._validated_run_id("_run", paths) == "_run"
    with pytest.raises(ValueError):
        mcp_server._validated_run_id("demo.", paths)
    assert cli._validate_cli_run_id("_run") == "_run"
    with pytest.raises(ValueError):
        cli._validate_cli_run_id("demo.")

    ledger = Ledger(paths.db_path)
    with pytest.raises(ValueError):
        ledger.prepare_task(
            run_id="demo.",
            request_id="rid",
            project_root=str(repo),
            brief=TaskBrief(goal="invalid"),
            agent_id="writer",
            family="openai",
            model=None,
            effort=None,
        )


def test_cli_run_rejects_intermediate_conflicting_plan_ref_run_id(tmp_path, monkeypatch, capsys):
    import oh_bros.runtime as runtime_mod

    runtime_cls = Mock()
    monkeypatch.setattr(runtime_mod, "AutonomousDagRuntime", runtime_cls)
    plan_file = _write_json(tmp_path / "plan.json", _plan_payload("r-final"))
    middle = _write_json(
        tmp_path / "middle.json",
        {"ok": True, "run_id": "r-intermediate", "plan_ref": str(plan_file)},
    )
    outer = _write_json(
        tmp_path / "outer.json",
        {"ok": True, "run_id": "r-final", "plan_ref": str(middle)},
    )
    rc = cli.main(["run", str(outer), "--json"])
    assert rc == 1
    assert runtime_cls.call_count == 0
    error = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert error["ok"] is False
    assert error["error"] == "invalid_plan"
    assert "conflicting_plan_ref_run_id" in error["message"]


# ── R2 Part B: prepare_dag rollback safety ───────────────────────────────────


def test_prepare_dag_idempotency_conflict_preserves_preexisting_task(repo):
    first = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-idem", str(repo), "first objective", [_slice("one")])
    )
    assert first["ok"], first
    task_id = first["slice_task_map"]["one"]

    conflicting = _slice("one")
    conflicting["goal"] = "a completely different goal"
    second = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-dag-idem", str(repo), "second objective", [conflicting]
        )
    )
    assert second["ok"] is False
    ledger = Ledger(resolve_paths().db_path)
    row = ledger.find_task_by_request("r-dag-idem", "one")
    assert row is not None and row["task_id"] == task_id


def test_prepare_dag_project_root_mismatch_touches_no_plan_or_task(repo):
    first = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-root", str(repo), "first", [_slice("one")])
    )
    assert first["ok"], first
    plan_ref = Path(first["plan_ref"])
    before = plan_ref.read_text(encoding="utf-8")
    other = repo.parent / "other-project"
    other.mkdir()
    second = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-root", str(other), "second", [_slice("two")])
    )
    assert second["ok"] is False
    assert str(second["error"]).startswith("project_root_mismatch")
    assert plan_ref.read_text(encoding="utf-8") == before
    ledger = Ledger(resolve_paths().db_path)
    assert [t["request_id"] for t in ledger.list_tasks("r-dag-root")] == ["one"]
    assert ledger.find_task_by_request("r-dag-root", "two") is None


def test_prepare_dag_preexisting_valid_scope_does_not_block_rollback(repo, monkeypatch):
    real_prepare = mcp_server.oh_bros_prepare
    calls = {"n": 0}

    def flaky_prepare(*args: object, **kwargs: object) -> str:
        raw = real_prepare(*args, **kwargs)
        calls["n"] += 1
        if calls["n"] == 2:
            receipt = json.loads(raw)
            receipt["ok"] = False
            receipt["error"] = "simulated second-task failure"
            return json.dumps(receipt)
        return raw

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", flaky_prepare)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-dag-flaky", str(repo), "flaky", [_slice("one"), _slice("two", depends_on=("one",))]
        )
    )
    assert result["ok"] is False
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.list_tasks("r-dag-flaky") == []


def test_prepare_dag_rollback_removes_created_native_worktree(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    worktree_root = resolve_worktree_root(repo, paths=paths)
    fake_worktree = worktree_root / f"native-{os.getpid()}-rollback"
    fake_worktree.mkdir(parents=True, exist_ok=True)

    def fake_prepare(run_id: str, request_id: str, project_root: str, **kwargs: object) -> str:
        if request_id == "two":
            return json.dumps({"ok": False, "error": "boom"})
        row, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=request_id,
            project_root=project_root,
            brief=TaskBrief(
                goal=request_id,
                risk=RiskLevel.LOW,
                access=AccessMode.WRITE,
                write_scope=["one.txt"],
                acceptance_criteria=[CHECK],
            ),
            agent_id="native:self",
            family="google",
            model="gpt",
            effort="high",
        )
        ledger.set_task_paths(str(row["task_id"]), worktree_path=str(fake_worktree))
        return json.dumps({"ok": True, "task_id": row["task_id"], "created": True})

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", fake_prepare)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-dag-native", str(repo), "native", [_slice("one"), _slice("two", depends_on=("one",))]
        )
    )
    assert result["ok"] is False
    assert not fake_worktree.exists()
    assert ledger.find_task_by_request("r-dag-native", "one") is None


def test_rollback_created_tasks_cancels_concurrently_claimed_and_removes_safe_worktree(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-rollback-claimed"
    worktree_root = resolve_worktree_root(repo, paths=paths)
    worktree = worktree_root / f"claimed-{os.getpid()}"
    worktree.mkdir(parents=True, exist_ok=True)
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="claimed",
        project_root=str(repo),
        brief=TaskBrief(goal="claimed", access=AccessMode.WRITE, write_scope=["a.txt"]),
        agent_id="native:self",
        family="google",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    ledger.set_task_paths(task_id, worktree_path=str(worktree))
    ledger.claim_task_attempt(task_id=task_id, account_key="openai:default", pid=os.getpid())

    problems = mcp_server._rollback_created_tasks(
        ledger, [task_id], run_id=run_id, project_root=repo, paths=paths
    )
    assert problems == []
    assert not worktree.exists()
    row_after = ledger.get_task(task_id)
    assert row_after is not None and row_after["state"] == "cancelled"


def test_remove_created_native_worktree_never_touches_project_or_outside_root(repo):
    paths = resolve_paths()
    inside_project = repo / "native-project-dir"
    inside_project.mkdir()
    outside_root = repo.parent / "outside-worktree-root"
    outside_root.mkdir()
    mcp_server._remove_created_native_worktree(str(inside_project), repo, paths)
    mcp_server._remove_created_native_worktree(str(outside_root), repo, paths)
    assert inside_project.is_dir()
    assert outside_root.is_dir()


# ── R2 Part B: artifact cleanup safety ──────────────────────────────────────


def test_cleanup_skips_disk_when_sqlite_transaction_fails(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-tx"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="tx",
        project_root=str(repo),
        brief=TaskBrief(goal="tx"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    task_dir = paths.runs_dir / run_id / "tasks" / task_id
    task_dir.mkdir(parents=True)
    sentinel = task_dir / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    def boom(*args: object, **kwargs: object) -> object:
        raise sqlite3.Error("simulated transaction failure")

    monkeypatch.setattr(ledger, "_tx", boom)
    assert mcp_server._cleanup_aborted_prepared_task(ledger, task_id, paths.runs_dir / run_id) is False
    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert ledger.get_task(task_id) is not None


def test_cleanup_does_not_remove_dir_when_row_not_deleted(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-skip"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="skip",
        project_root=str(repo),
        brief=TaskBrief(goal="skip"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    ledger.record_decision(
        run_id=run_id, task_id=task_id, expected_revision=1, decision=DecisionKind.CANCEL
    )
    task_dir = paths.runs_dir / run_id / "tasks" / task_id
    task_dir.mkdir(parents=True)
    sentinel = task_dir / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    assert mcp_server._cleanup_aborted_prepared_task(ledger, task_id, paths.runs_dir / run_id) is False
    assert sentinel.exists()
    row_after = ledger.get_task(task_id)
    assert row_after is not None and row_after["state"] == "cancelled"


def test_cleanup_never_deletes_symlinked_sibling_task_dir(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-link"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="link",
        project_root=str(repo),
        brief=TaskBrief(goal="link"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    tasks_root = paths.runs_dir / run_id / "tasks"
    tasks_root.mkdir(parents=True, exist_ok=True)
    sibling = tasks_root / "t-sibling-task"
    sibling.mkdir()
    sibling_sentinel = sibling / "keep.txt"
    sibling_sentinel.write_text("keep", encoding="utf-8")
    task_dir = tasks_root / task_id
    try:
        os.symlink(sibling, task_dir, target_is_directory=True)
    except (OSError, NotImplementedError):
        # Windows without Developer Mode: a junction is also a reparse point and must be skipped.
        try:
            created = subprocess.run(
                ["cmd", "/c", "mklink", "/J", str(task_dir), str(sibling)],
                capture_output=True,
                text=True,
            )
        except OSError:
            pytest.skip("directory symlinks/junctions are not supported on this platform")
        if created.returncode != 0:
            pytest.skip("directory symlinks/junctions are not supported on this platform")

    assert mcp_server._cleanup_aborted_prepared_task(ledger, task_id, paths.runs_dir / run_id) is True
    assert sibling_sentinel.read_text(encoding="utf-8") == "keep"
    assert ledger.get_task(task_id) is None


def test_cap_mcp_json_fallback_preserves_plan_ref():
    payload = {
        "ok": True,
        "plan_ref": "/runs/r-1/dag_plan.json",
        "objective": "large",
        "blob": "X" * 8000,
    }
    serialized = cap_mcp_json(payload)
    assert len(serialized.encode("utf-8")) <= 4096
    parsed = json.loads(serialized)
    assert parsed["plan_ref"] == "/runs/r-1/dag_plan.json"
    assert parsed["_truncated"] is True


def test_prepare_dag_120_slices_drops_maps_but_writes_full_plan(repo, monkeypatch):
    counter = {"n": 0}

    def fake_prepare(run_id: str, request_id: str, project_root: str, **kwargs: object) -> str:
        counter["n"] += 1
        return json.dumps(
            {"ok": True, "task_id": f"t-{counter['n']:010d}", "created": True, "request_id": request_id}
        )

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", fake_prepare)
    slices = [_slice(f"s{idx}", path=f"s{idx}.txt") for idx in range(120)]
    result = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-120", str(repo), "120 slices", slices)
    )
    assert result["ok"], result
    assert result["_truncated"] is True
    assert result["plan_ref"]
    assert "slice_task_map" not in result
    assert "waves" not in result
    assert len(json.dumps(result, ensure_ascii=False).encode("utf-8")) <= 4096

    document = json.loads(Path(result["plan_ref"]).read_text(encoding="utf-8"))
    assert len(document["slice_task_map"]) == 120
    assert len(document["plan"]["stage1_slices"]) == 120
    assert document["waves"] == [[f"s{idx}" for idx in range(120)]]


# ── R2 Part B: ledger transitive dependency correctness ─────────────────────


def _prep_task(
    ledger: Ledger,
    repo: Path,
    run_id: str,
    request_id: str,
    *,
    access: AccessMode = AccessMode.WRITE,
    depends_on: list[str] | None = None,
    path: str = "scope.txt",
) -> str:
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(repo),
        brief=TaskBrief(
            goal=request_id,
            risk=RiskLevel.LOW,
            access=access,
            write_scope=[path] if access == AccessMode.WRITE else [],
            depends_on=depends_on or [],
            acceptance_criteria=[CHECK],
        ),
        agent_id="writer",
        family="openai",
        model="gpt",
        effort="high",
    )
    tid = str(row["task_id"])
    ledger.set_task_paths(tid, worktree_path=f"/tmp/{tid}")
    return tid


def _accept(ledger: Ledger, run_id: str, task_id: str) -> None:
    ledger.record_decision(
        run_id=run_id,
        task_id=task_id,
        expected_revision=int(ledger.get_task(task_id)["revision"]),  # type: ignore[index]
        decision=DecisionKind.ACCEPT,
        override_reason="deterministic test evidence",
    )


def test_unmet_dependencies_block_transitive_descendant_after_ancestor_reopen(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-transitive-unmet"
    a = _prep_task(ledger, repo, run_id, "a", path="a.txt")
    b = _prep_task(ledger, repo, run_id, "b", access=AccessMode.READ_ONLY, depends_on=[a])
    c = _prep_task(ledger, repo, run_id, "c", access=AccessMode.READ_ONLY, depends_on=[b])
    for tid in (a, b, c):
        _accept(ledger, run_id, tid)
    assert ledger.get_unmet_dependencies(c) == []

    ledger.record_decision(
        run_id=run_id,
        task_id=a,
        expected_revision=int(ledger.get_task(a)["revision"]),  # type: ignore[index]
        decision=DecisionKind.CONTINUE,
        feedback="reopen ancestor",
    )
    assert ledger.get_unmet_dependencies(b) == [a]
    assert ledger.get_unmet_dependencies(c) == [a]

    _accept(ledger, run_id, a)
    assert ledger.get_unmet_dependencies(c) == []


def test_reverse_retry_a_to_b_to_c_is_not_blocked_by_transitive_descendant(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-reverse-retry"
    a = _prep_task(ledger, repo, run_id, "a", path="a.txt")
    b = _prep_task(ledger, repo, run_id, "b", depends_on=[a], path="a.txt")
    c = _prep_task(ledger, repo, run_id, "c", depends_on=[b], path="a.txt")

    with ledger._tx() as conn:
        assert c in ledger._transitive_dependency_descendants(conn, run_id, a)
        ledger._check_same_run_overlaps(
            conn, run_id=run_id, write_scope=["a.txt"], depends_on=[], self_task_id=a
        )
        with pytest.raises(ScopeConflictError):
            ledger._check_same_run_overlaps(
                conn, run_id=run_id, write_scope=["a.txt"], depends_on=[]
            )


# ── R2 Part B: deferred integration review preparation ──────────────────────


def test_prepare_allows_deferred_integration_only_with_marker_and_no_failures(repo, monkeypatch):
    probe = {"id": "probe", "text": "Run local probe", "check": f"{harness.PY} probe.py probe"}
    writer = harness.ok(
        harness.prepare(repo, "deferred-gate-writer", agent="native:self", acceptance_criteria=[probe])
    )
    assert harness.submit(writer["task_id"])["state"] == "succeeded"
    accepted = json.loads(
        mcp_server.oh_bros_decide(
            harness.RUN,
            writer["task_id"],
            harness.db().get_task(writer["task_id"])["revision"],
            "accept",
            defer_integration_verify=True,
        )
    )
    assert accepted["ok"] and accepted["integration"]["verification_passed"] is False

    paths = resolve_paths()
    ledger = harness.db()
    run_dir = paths.runs_dir / harness.RUN
    marker = run_dir / "integration" / ".oh-bros-verify-deferred.json"
    assert marker.is_file()
    gate = mcp_server._evaluate_release_gate(ledger.get_run(harness.RUN), run_dir, ledger)
    assert gate["active_failures"] == []
    assert gate["verification_deferred"] is True

    # Default (False) stays 100% fail-closed.
    assert mcp_server._check_review_target_verified(
        harness.RUN, "integration", repo, ledger, paths
    ) is not None
    # Explicit opt-in + real deferred marker + zero active failures allows preparation.
    assert mcp_server._check_review_target_verified(
        harness.RUN, "integration", repo, ledger, paths, allow_deferred_integration=True
    ) is None

    # Active failures always block, even with the opt-in and a marker.
    monkeypatch.setattr(
        mcp_server,
        "_evaluate_release_gate",
        lambda *args, **kwargs: {
            "active_failures": ["integration_verification_failed"],
            "effective_checks": [],
            "proof_ok": False,
            "verification_deferred": True,
        },
    )
    assert mcp_server._check_review_target_verified(
        harness.RUN, "integration", repo, ledger, paths, allow_deferred_integration=True
    ) is not None


def test_prepare_accepts_allow_deferred_integration_parameter(repo):
    probe = {"id": "probe", "text": "Run local probe", "check": f"{harness.PY} probe.py probe"}
    writer = harness.ok(
        harness.prepare(repo, "deferred-param-writer", agent="native:self", acceptance_criteria=[probe])
    )
    assert harness.submit(writer["task_id"])["state"] == "succeeded"
    accepted = json.loads(
        mcp_server.oh_bros_decide(
            harness.RUN,
            writer["task_id"],
            harness.db().get_task(writer["task_id"])["revision"],
            "accept",
            defer_integration_verify=True,
        )
    )
    assert accepted["ok"] and accepted["integration"]["verification_passed"] is False

    reply = json.loads(
        mcp_server.oh_bros_prepare(
            harness.RUN,
            "deferred-integration-review",
            str(repo),
            "review deferred integration",
            role="verify_review",
            risk="low",
            access="read_only",
            agent="reader",
            review_target="integration",
            allow_deferred_integration=True,
            acceptance_criteria=[],
        )
    )
    assert reply["ok"], reply
    assert reply["created"] is True
    assert reply["task_id"]


# ── R2 Part B: bench temp cleanup and unrounded thresholds ──────────────────


def test_bench_temp_dir_uses_configured_base_and_removes_tree(tmp_path, monkeypatch):
    base = tmp_path / "bench-base"
    base.mkdir()
    monkeypatch.setattr(bench, "_bench_temp_base", lambda: base)
    errors: list[str] = []
    with bench._bench_temp_dir("z-", errors) as root:
        assert root.parent == base
        (root / "file.txt").write_text("x", encoding="utf-8")
    assert errors == []
    assert not root.exists()


def test_quality_suite_cleanup_errors_fail_closed(monkeypatch):
    monkeypatch.setattr(
        bench,
        "_build_quality_fixtures",
        lambda: [(f"f{idx}", "category", lambda root: True) for idx in range(30)],
    )

    def failing_remove(path: Path, errors: list[str]) -> None:
        errors.append(f"cannot remove {path}")

    monkeypatch.setattr(bench, "_remove_bench_temp", failing_remove)
    report = bench.run_quality_suite()
    assert report["temp_cleanup_errors"]
    assert report["ok"] is False


def test_bench_parallel_speedup_threshold_uses_unrounded_value(monkeypatch, tmp_path):
    serial = SimpleNamespace(wall_clock_s=1.9996, all_passed=True, parallel_workers=1, sum_check_s=4.0)
    parallel = SimpleNamespace(wall_clock_s=1.0, all_passed=True, parallel_workers=4, sum_check_s=5.0)

    def fake_verify(**kwargs: object) -> object:
        return serial if kwargs.get("max_parallel_checks") == 1 else parallel

    monkeypatch.setattr(bench.verifier_mod, "verify_with_frozen_overlay", fake_verify)
    result = bench._bench_parallel_checks(tmp_path)
    # Rounded for display = 2.0, but the raw 1.9996 speedup is below the 2.0 threshold.
    assert result["parallel_speedup"] == 2.0
    assert result["ok"] is False


def _paired_common(parallel_speedup: float, batch_reduction: float) -> dict[str, object]:
    return {
        "parallel_checks": {"parallel_speedup": parallel_speedup},
        "batch_integration": {"verification_reduction_x": batch_reduction},
        "dag_runtime": {"dead_air_ratio": 0.0},
        "shadow_guard": {"unquarantined_misses": 0},
    }


def test_bench_paired_summary_small_threshold_uses_unrounded_value(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        **_paired_common(2.784, 3.0),
        warm_acp={"process_warm_hit": False, "cold_turn_ms": 0.0, "warm_turn_ms": 0.0},
    )
    assert report["small_speedup"] == 10.0  # rounded display
    assert report["medium_speedup"] >= 10.0
    assert report["large_speedup"] >= 5.0
    assert report["ok"] is False  # unrounded small speedup is < 10.0


def test_bench_paired_summary_medium_threshold_uses_unrounded_value(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        **_paired_common(4.0, 1.815),
        warm_acp={"process_warm_hit": False, "cold_turn_ms": 0.0, "warm_turn_ms": 0.0},
    )
    assert report["small_speedup"] >= 10.0
    assert report["medium_speedup"] == 10.0  # rounded display
    assert report["large_speedup"] >= 5.0
    assert report["ok"] is False  # unrounded medium speedup is < 10.0


def test_bench_speedup_pair_large_threshold_uses_unrounded_value():
    raw, display = bench._speedup_pair(14400.0, 2880.05)
    assert raw < 5.0
    assert display == 5.0
