"""Deterministic regressions for Codex Part B Round-1 blind review findings (Phase 3 Wave 2)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import subprocess
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import bench, cli, mcp_server
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ClaimedReport,
    DecisionKind,
    ObservedReport,
    RiskLevel,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
)
from oh_bros.paths import resolve_paths, resolve_worktree_root
from oh_bros.storage.artifacts import cap_mcp_json
from oh_bros.storage.sqlite_ledger import (
    ConflictError,
    Ledger,
    ScopeConflictError,
    validate_run_id,
)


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
    canonical = (root / "src/oh_bros/assets/plugin/skills/bros-review/SKILL.md").read_bytes()
    mirror = (root / "plugins/oh-bros/skills/bros-review/SKILL.md").read_bytes()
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
    created_worktrees: list[Path] = []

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
        worktree = worktree_root / f"native-{os.getpid()}-{row['task_id']}"
        worktree.mkdir(parents=True, exist_ok=True)
        created_worktrees.append(worktree)
        ledger.set_task_paths(str(row["task_id"]), worktree_path=str(worktree))
        return json.dumps({"ok": True, "task_id": row["task_id"], "created": True})

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", fake_prepare)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-dag-native", str(repo), "native", [_slice("one"), _slice("two", depends_on=("one",))]
        )
    )
    assert result["ok"] is False
    assert created_worktrees
    assert all(not worktree.exists() for worktree in created_worktrees)
    assert ledger.find_task_by_request("r-dag-native", "one") is None


def test_rollback_created_tasks_cancels_concurrently_claimed_and_removes_safe_worktree(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-rollback-claimed"
    worktree_root = resolve_worktree_root(repo, paths=paths)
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
    worktree = worktree_root / f"claimed-{os.getpid()}-{task_id}"
    worktree.mkdir(parents=True, exist_ok=True)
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
    # Accepted WRITE ancestors must also be integrated before a descendant is considered ready.
    ledger.mark_task_integrated(run_id=run_id, task_id=a, status="merged", commit_sha="a" * 40)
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
    ledger.mark_task_integrated(run_id=run_id, task_id=a, status="merged", commit_sha="a" * 40)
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


# ── R3 Part B: rollback always re-reads live state and cleans DB before disk ──


def test_rollback_rereads_state_and_cancels_even_when_cleanup_skips(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-rollback-reread"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="reread",
        project_root=str(repo),
        brief=TaskBrief(goal="reread", access=AccessMode.WRITE, write_scope=["x.txt"]),
        agent_id="writer",
        family="openai",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    called = {"cleanup": False}

    def skip_cleanup(*args: object, **kwargs: object) -> bool:
        called["cleanup"] = True
        return False

    monkeypatch.setattr(mcp_server, "_cleanup_aborted_prepared_task", skip_cleanup)
    problems = mcp_server._rollback_created_tasks(
        ledger, [task_id], run_id=run_id, project_root=repo, paths=paths
    )
    assert called["cleanup"] is True
    assert problems == []
    row_after = ledger.get_task(task_id)
    assert row_after is not None and row_after["state"] == "cancelled"


def test_rollback_records_incomplete_when_cancel_fails(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-rollback-cancel-fail"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="cancel-fail",
        project_root=str(repo),
        brief=TaskBrief(goal="cancel-fail"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    monkeypatch.setattr(mcp_server, "_cleanup_aborted_prepared_task", lambda *a, **k: False)

    def refuse_cancel(**kwargs: object) -> dict[str, object]:
        raise ConflictError("simulated concurrent cancellation guard")

    monkeypatch.setattr(ledger, "record_decision", refuse_cancel)
    problems = mcp_server._rollback_created_tasks(
        ledger, [task_id], run_id=run_id, project_root=repo, paths=paths
    )
    assert any("rollback_incomplete" in problem for problem in problems)
    assert any("cancel failed" in problem for problem in problems)
    assert ledger.get_task(task_id) is not None


def test_rollback_removes_worktree_only_after_db_cancel(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-rollback-order"
    worktree_root = resolve_worktree_root(repo, paths=paths)
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="order",
        project_root=str(repo),
        brief=TaskBrief(goal="order", access=AccessMode.WRITE, write_scope=["order.txt"]),
        agent_id="native:self",
        family="google",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    worktree = worktree_root / f"order-{task_id}"
    worktree.mkdir(parents=True, exist_ok=True)
    ledger.set_task_paths(task_id, worktree_path=str(worktree))
    ledger.claim_task_attempt(task_id=task_id, account_key="openai:default", pid=os.getpid())

    observed_states: list[str | None] = []
    real_remove = mcp_server._remove_created_native_worktree

    def recording_remove(worktree_path: object, project_root: Path, paths_arg: object, **kwargs: object) -> list[str]:
        current = ledger.get_task(task_id)
        observed_states.append(None if current is None else str(current["state"]))
        return real_remove(worktree_path, project_root, paths_arg, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(mcp_server, "_remove_created_native_worktree", recording_remove)
    problems = mcp_server._rollback_created_tasks(
        ledger, [task_id], run_id=run_id, project_root=repo, paths=paths
    )
    assert problems == []
    assert observed_states == ["cancelled"]
    assert not worktree.exists()


def test_cleanup_requires_rowcount_one_and_keeps_children(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-rowcount"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="rowcount",
        project_root=str(repo),
        brief=TaskBrief(goal="rowcount", access=AccessMode.WRITE, write_scope=["row.txt"]),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    ledger.append_risk_ratchet(run_id, task_id, "S1", "low", "high", "evidence", "reason")
    task_dir = paths.runs_dir / run_id / "tasks" / task_id
    task_dir.mkdir(parents=True)
    sentinel = task_dir / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "CREATE TRIGGER IF NOT EXISTS test_skip_task_delete BEFORE DELETE ON tasks "
            "BEGIN SELECT RAISE(IGNORE); END"
        )
    try:
        assert (
            mcp_server._cleanup_aborted_prepared_task(
                ledger, task_id, paths.runs_dir / run_id, runs_root=paths.runs_dir
            )
            is False
        )
    finally:
        with ledger._tx(immediate=True) as conn:
            conn.execute("DROP TRIGGER IF EXISTS test_skip_task_delete")

    assert ledger.get_task(task_id) is not None
    assert ledger.list_scope_leases(run_id)
    assert ledger.get_risk_ratchet(task_id)
    assert sentinel.read_text(encoding="utf-8") == "keep"


def _create_dir_link(link: Path, target: Path) -> bool:
    try:
        os.symlink(target, link, target_is_directory=True)
        return True
    except (OSError, NotImplementedError):
        pass
    try:
        created = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(target)],
            capture_output=True,
            text=True,
        )
    except OSError:
        return False
    return created.returncode == 0


def test_cleanup_refuses_symlinked_run_dir(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-link-run"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="link-run",
        project_root=str(repo),
        brief=TaskBrief(goal="link-run"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    target = paths.runs_dir.parent / f"{run_id}-target"
    target_task = target / "tasks" / task_id
    target_task.mkdir(parents=True)
    sentinel = target_task / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    run_dir = paths.runs_dir / run_id
    if not _create_dir_link(run_dir, target):
        pytest.skip("directory symlinks/junctions are not supported on this platform")

    assert mcp_server._cleanup_aborted_prepared_task(
        ledger, task_id, run_dir, runs_root=paths.runs_dir
    ) is True
    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert ledger.get_task(task_id) is None


def test_cleanup_refuses_symlinked_tasks_dir(repo):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-cleanup-link-tasks"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="link-tasks",
        project_root=str(repo),
        brief=TaskBrief(goal="link-tasks"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    run_dir = paths.runs_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    target = paths.runs_dir.parent / f"{run_id}-tasks-target"
    target_task = target / task_id
    target_task.mkdir(parents=True)
    sentinel = target_task / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    if not _create_dir_link(run_dir / "tasks", target):
        pytest.skip("directory symlinks/junctions are not supported on this platform")

    assert mcp_server._cleanup_aborted_prepared_task(
        ledger, task_id, run_dir, runs_root=paths.runs_dir
    ) is True
    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert ledger.get_task(task_id) is None


# ── R3 Part B: worktree cleanup safety and Git deregistration ───────────────


def test_remove_created_worktree_refuses_symlinked_parent_before_resolve(repo, tmp_path, monkeypatch):
    paths = resolve_paths()
    root = tmp_path / "wt-root"
    root.mkdir()
    monkeypatch.setattr(mcp_server, "resolve_worktree_root", lambda *a, **k: root)
    outside = tmp_path / "outside"
    outside.mkdir()
    task_id = "t-symlink-parent"
    outside_task = outside / task_id
    outside_task.mkdir()
    sentinel = outside_task / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")
    link = root / "linkdir"
    if not _create_dir_link(link, outside):
        pytest.skip("directory symlinks/junctions are not supported on this platform")

    problems = mcp_server._remove_created_native_worktree(
        link / task_id, repo, paths, task_id=task_id
    )
    assert sentinel.read_text(encoding="utf-8") == "keep"
    assert any("symlink" in problem or "reparse" in problem for problem in problems)


def test_remove_created_worktree_rejects_basename_not_matching_task(repo, tmp_path, monkeypatch):
    paths = resolve_paths()
    root = tmp_path / "wt-root"
    root.mkdir()
    monkeypatch.setattr(mcp_server, "resolve_worktree_root", lambda *a, **k: root)
    worktree = root / "run-t-other-a1"
    worktree.mkdir()
    sentinel = worktree / "keep.txt"
    sentinel.write_text("keep", encoding="utf-8")

    problems = mcp_server._remove_created_native_worktree(
        worktree, repo, paths, task_id="t-expected"
    )
    assert problems == []
    assert sentinel.read_text(encoding="utf-8") == "keep"


def test_remove_created_worktree_uses_git_worktree_remove(repo, tmp_path, monkeypatch):
    paths = resolve_paths()
    project = tmp_path / "git-project"
    bench._init_git_repo(project, {"tracked.txt": "v1"})
    root = tmp_path / "wt-root"
    root.mkdir()
    monkeypatch.setattr(mcp_server, "resolve_worktree_root", lambda *a, **k: root)
    task_id = "t-git-worktree"
    worktree = root / f"run-{task_id}-a1"
    subprocess.run(
        ["git", "-C", str(project), "worktree", "add", "--detach", str(worktree), "HEAD"],
        check=True,
        capture_output=True,
    )
    assert (worktree / ".git").exists()

    problems = mcp_server._remove_created_native_worktree(worktree, project, paths, task_id=task_id)
    assert problems == []
    assert not worktree.exists()
    listing = subprocess.run(
        ["git", "-C", str(project), "worktree", "list", "--porcelain"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.replace("\\", "/")
    assert str(worktree).replace("\\", "/") not in listing


def test_remove_created_worktree_reports_unresolved_cleanup_failure(repo, tmp_path, monkeypatch):
    paths = resolve_paths()
    root = tmp_path / "wt-root"
    root.mkdir()
    monkeypatch.setattr(mcp_server, "resolve_worktree_root", lambda *a, **k: root)
    task_id = "t-locked"
    worktree = root / f"run-{task_id}-a1"
    worktree.mkdir()

    def locked_rmtree(path: object, *args: object, **kwargs: object) -> None:
        raise OSError("fixture locked worktree")

    monkeypatch.setattr(mcp_server.shutil, "rmtree", locked_rmtree)
    problems = mcp_server._remove_created_native_worktree(worktree, repo, paths, task_id=task_id)
    assert any("removal failed" in problem for problem in problems)


# ── R3 Part B: run_id/project_root atomic binding and created-task tracking ──


def test_ensure_run_and_prepare_task_reject_project_root_reuse(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-root-binding"
    ledger.ensure_run(run_id, str(repo))
    other = repo.parent / "other-root-binding"
    other.mkdir(exist_ok=True)
    with pytest.raises(ValueError, match="project_root_mismatch"):
        ledger.ensure_run(run_id, str(other))

    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="root-one",
        project_root=str(repo),
        brief=TaskBrief(goal="root-one"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    assert row["run_id"] == run_id
    with pytest.raises(ValueError, match="project_root_mismatch"):
        ledger.prepare_task(
            run_id=run_id,
            request_id="root-two",
            project_root=str(other),
            brief=TaskBrief(goal="root-two"),
            agent_id="writer",
            family="openai",
            model=None,
            effort=None,
        )


def test_concurrent_first_prepare_same_run_different_roots_has_one_winner(repo):
    from concurrent.futures import ThreadPoolExecutor

    other = repo.parent / "other-concurrent-root"
    other.mkdir(exist_ok=True)
    db_path = resolve_paths().db_path
    start = __import__("threading").Barrier(2)

    def attempt(root: Path, request_id: str) -> str:
        ledger = Ledger(db_path)
        start.wait(timeout=10)
        try:
            ledger.prepare_task(
                run_id="r-root-race",
                request_id=request_id,
                project_root=str(root),
                brief=TaskBrief(goal=request_id),
                agent_id="writer",
                family="openai",
                model=None,
                effort=None,
            )
        except ValueError as exc:
            return "ValueError" if "project_root_mismatch" in str(exc) else f"other:{exc}"
        return "ok"

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(attempt, repo, "race-a")
        second = pool.submit(attempt, other, "race-b")
        outcomes = sorted([first.result(timeout=30), second.result(timeout=30)])
    assert outcomes == ["ValueError", "ok"]


def test_prepare_dag_tracks_created_task_even_when_receipt_is_capped(repo, monkeypatch):
    real_cap = mcp_server.cap_mcp_json

    def stripping_cap(payload: dict[str, object], max_bytes: int = 4096) -> str:
        if payload.get("created") is True:
            payload = {k: v for k, v in payload.items() if k not in ("created", "task_id")}
        return real_cap(payload, max_bytes)

    monkeypatch.setattr(mcp_server, "cap_mcp_json", stripping_cap)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-capped", str(repo), "capped", [_slice("only")])
    )
    assert result["ok"] is False
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.list_tasks("r-dag-capped") == []
    assert ledger.list_scope_leases("r-dag-capped") == []


def test_prepare_rolls_back_row_when_risk_ratchet_write_fails(repo, monkeypatch):
    def boom(*args: object, **kwargs: object) -> None:
        raise sqlite3.OperationalError("fixture ratchet write failure")

    monkeypatch.setattr(Ledger, "append_risk_ratchet", boom)
    reply = json.loads(
        mcp_server.oh_bros_prepare(
            "r-ratchet-fail",
            "ratchet-fail",
            str(repo),
            "harden auth boundary",
            role="implement",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["auth.py"],
            acceptance_criteria=[harness.CHECK],
        )
    )
    assert reply["ok"] is False
    assert "risk ratchet" in reply["error"]
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.find_task_by_request("r-ratchet-fail", "ratchet-fail") is None
    assert ledger.list_scope_leases("r-ratchet-fail") == []


def test_prepare_dag_acquires_run_scoped_batch_lock(repo, monkeypatch):
    real_mutex = mcp_server._file_mutex
    seen: list[Path] = []

    def recording_mutex(path: Path) -> object:
        seen.append(Path(path))
        return real_mutex(path)

    monkeypatch.setattr(mcp_server, "_file_mutex", recording_mutex)
    expected_name = f"prepare-run-{hashlib.sha256(b'r-dag-lock').hexdigest()}.sqlite"
    result = json.loads(
        mcp_server.oh_bros_prepare_dag("r-dag-lock", str(repo), "lock", [_slice("only")])
    )
    assert result["ok"], result
    assert any(path.name == expected_name for path in seen)

    seen.clear()
    standalone = json.loads(
        mcp_server.oh_bros_prepare(
            "r-dag-lock",
            "standalone-lock-check",
            str(repo),
            "lock check",
            role="explore",
            risk="low",
            access="read_only",
        )
    )
    assert standalone["ok"], standalone
    assert any(path.name == expected_name for path in seen)


# ── R3 Part B: transitive readiness and native gating ───────────────────────


def _ready_task(
    task_id: str, state: str, deps: list[str], *, access: str = "write", integrated: bool = False
) -> dict[str, object]:
    return {
        "task_id": task_id,
        "state": state,
        "depends_on_json": json.dumps(deps),
        "access": access,
        "integrated": 1 if integrated else 0,
        "brief_json": "",
    }


def test_compute_ready_tasks_checks_all_transitive_ancestors():
    tasks = [
        _ready_task("A", TaskState.PREPARED.value, [], access="read_only"),
        _ready_task("B", TaskState.ACCEPTED.value, ["A"], access="read_only"),
        _ready_task("C", TaskState.PREPARED.value, ["B"], access="read_only"),
    ]
    assert mcp_server._compute_ready_tasks(tasks) == ["A"]  # type: ignore[arg-type]

    tasks[0]["state"] = TaskState.ACCEPTED.value
    assert mcp_server._compute_ready_tasks(tasks) == ["C"]  # type: ignore[arg-type]


def test_native_ack_and_submit_block_on_reopened_transitive_ancestor(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-native-transitive"

    def native_task(
        request_id: str, deps: list[str], path: str, access: AccessMode = AccessMode.WRITE
    ) -> tuple[str, str]:
        row, _ = ledger.prepare_task(
            run_id=run_id,
            request_id=request_id,
            project_root=str(repo),
            brief=TaskBrief(
                goal=request_id,
                risk=RiskLevel.LOW,
                access=access,
                write_scope=[path] if access == AccessMode.WRITE else [],
                depends_on=deps,
                acceptance_criteria=[CHECK],
            ),
            agent_id="native:self",
            family="google",
            model="gpt",
            effort="high",
        )
        return str(row["task_id"]), row["lease_token"]

    a, _ = native_task("a", [], "a.txt")
    b, _ = native_task("b", [a], "", access=AccessMode.READ_ONLY)
    c, lease_token = native_task("c", [b], "c.txt")
    for task_id in (a, b, c):
        ledger.set_task_paths(task_id, worktree_path=str(repo.parent / f"wt-{task_id}"))
    for task_id in (a, b):
        _accept(ledger, run_id, task_id)
    ledger.mark_task_integrated(run_id=run_id, task_id=a, status="merged", commit_sha="a" * 40)
    assert ledger.get_unmet_dependencies(c) == []

    ledger.record_decision(
        run_id=run_id,
        task_id=a,
        expected_revision=int(ledger.get_task(a)["revision"]),  # type: ignore[index]
        decision=DecisionKind.CONTINUE,
        feedback="reopen transitive ancestor",
        override_reason="deterministic test evidence",
    )
    assert ledger.get_unmet_dependencies(c) == [a]
    with pytest.raises(ConflictError, match="unmet dependencies"):
        ledger.ack_native_task(run_id, c, max_parallel_writers=None, lease_token=lease_token)

    result = TaskExecutionResult(
        run_id=run_id,
        task_id=c,
        attempt=1,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="done"),
        observed=ObservedReport(
            agent_id="native:self",
            family="google",
            cwd=str(repo),
            exit_code=0,
            duration_s=0.1,
        ),
    )
    with pytest.raises(ConflictError, match="unmet dependencies"):
        ledger.submit_native_result(result, lease_token=lease_token)


def test_native_ack_refreshes_non_git_write_worktree_when_helper_available(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-native-refresh"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="refresh",
        project_root=str(repo),
        brief=TaskBrief(
            goal="refresh",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["refresh.txt"],
            acceptance_criteria=[CHECK],
        ),
        agent_id="native:self",
        family="google",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    ledger.set_task_paths(task_id, worktree_path=str(repo.parent / f"refresh-{task_id}"))
    calls: list[dict[str, object]] = []

    def refresh(**kwargs: object) -> tuple[str, str]:
        calls.append(dict(kwargs))
        return ("refreshed", "synced")

    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        refresh,
        raising=False,
    )
    reply = json.loads(mcp_server.oh_bros_native_ack(run_id, task_id, lease_token=row["lease_token"]))
    assert reply["ok"], reply
    assert len(calls) == 1
    assert calls[0]["task_id"] == task_id


# ── R3 Part B: integration review gate and ack refresh ──────────────────────


def test_integration_review_gate_blocks_deferred_even_without_effective_checks(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-review-gate-deferred"
    ledger.ensure_run(run_id, str(repo))
    monkeypatch.setattr(
        mcp_server,
        "_evaluate_release_gate",
        lambda *args, **kwargs: {
            "active_failures": [],
            "effective_checks": [],
            "proof_ok": False,
            "verification_deferred": True,
        },
    )
    assert mcp_server._check_review_target_verified(run_id, "integration", repo, ledger, paths) is not None
    assert (
        mcp_server._check_review_target_verified(
            run_id, "integration", repo, ledger, paths, allow_deferred_integration=True
        )
        is None
    )


def test_integration_review_gate_blocks_unproven_integrated_writer_without_checks(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-review-gate-writer"
    ledger.ensure_run(run_id, str(repo))
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="gate-writer",
        project_root=str(repo),
        brief=TaskBrief(goal="gate-writer", access=AccessMode.WRITE, write_scope=["gate.txt"]),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET integrated = 1 WHERE task_id = ?", (row["task_id"],))
    monkeypatch.setattr(
        mcp_server,
        "_evaluate_release_gate",
        lambda *args, **kwargs: {
            "active_failures": [],
            "effective_checks": [],
            "proof_ok": False,
            "verification_deferred": False,
        },
    )
    assert mcp_server._check_review_target_verified(run_id, "integration", repo, ledger, paths) is not None


# ── R3 Part B: artifact cap, CLI wrapper run_id, and bench hardening ────────


def test_cap_mcp_json_fallback_preserves_long_plan_ref():
    plan_ref = "/runs/r-1/" + ("nested/" * 100) + "dag_plan.json"
    assert len(plan_ref) > 600
    payload = {
        "ok": True,
        "plan_ref": plan_ref,
        "objective": "large",
        "blob": "X" * 8000,
    }
    parsed = json.loads(cap_mcp_json(payload))
    assert len(json.dumps(parsed, ensure_ascii=False).encode("utf-8")) <= 4096
    assert parsed["plan_ref"] == plan_ref


@pytest.mark.parametrize("value", [7, "", None])
def test_cli_rejects_explicit_invalid_wrapper_run_id(tmp_path, monkeypatch, capsys, value):
    import oh_bros.runtime as runtime_mod

    runtime_cls = Mock()
    monkeypatch.setattr(runtime_mod, "AutonomousDagRuntime", runtime_cls)
    plan_file = _write_json(tmp_path / "plan.json", {**_plan_payload("r-ok"), "run_id": value})
    rc = cli.main(["run", str(plan_file), "--json"])
    assert rc != 0
    assert runtime_cls.call_count == 0
    error = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert error["ok"] is False
    assert "invalid_run_id" in error["message"]


@pytest.mark.parametrize("value", [7, "", None])
def test_load_plan_document_rejects_explicit_invalid_nested_run_id(tmp_path, value):
    plan_file = _write_json(
        tmp_path / "plan.json",
        {"run_id": "r-wrapper", "plan": {**_plan_payload("r-nested"), "run_id": value}},
    )
    with pytest.raises(ValueError, match="invalid_run_id"):
        cli._load_plan_document(plan_file)


def test_bench_paired_summary_uses_exact_raw_duration_for_small_threshold(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        parallel_checks={"parallel_speedup": 120.0 / 43.000554},
        batch_integration={"verification_reduction_x": 4.0},
        warm_acp={"process_warm_hit": False, "cold_turn_ms": 0.0, "warm_turn_ms": 0.0},
        dag_runtime={"dead_air_ratio": 0.0},
        shadow_guard={"unquarantined_misses": 0},
    )
    assert report["replay_estimates"]["small"]["v05_s"] == 240.0  # rounded display only
    assert report["small_speedup"] == 10.0
    assert report["ok"] is False  # raw 2400 / 240.000554 = 9.999976x


def test_run_meta_suite_rejects_cleanup_only_regression(monkeypatch):
    reports = [
        (0, {"ok": True, "suites": {"telemetry": {"ok": True, "checks_count": 2, "errors": []}}}),
        (
            1,
            {
                "ok": False,
                "suites": {
                    "telemetry": {
                        "ok": False,
                        "checks_count": 2,
                        "errors": ["persisted check duration (999999s) exceeds measured wall clock (0.2s)"],
                        "temp_cleanup_errors": ["leftover temp tree"],
                    }
                },
            },
        ),
    ]
    monkeypatch.setattr(bench, "_invoke_bench_cli", lambda argv: reports.pop(0))
    result = bench.run_meta_suite()
    assert result["ok"] is False
    assert result["regressed_control"]["detected"] is False
    assert result["regressed_control"]["cleanup_errors"] == ["leftover temp tree"]


def test_run_meta_suite_accepts_defect_detected_without_cleanup_errors(monkeypatch):
    reports = [
        (0, {"ok": True, "suites": {"telemetry": {"ok": True, "checks_count": 2, "errors": []}}}),
        (
            1,
            {
                "ok": False,
                "suites": {
                    "telemetry": {
                        "ok": False,
                        "checks_count": 2,
                        "errors": ["persisted check duration (999999s) exceeds measured wall clock (0.2s)"],
                    }
                },
            },
        ),
    ]
    monkeypatch.setattr(bench, "_invoke_bench_cli", lambda argv: reports.pop(0))
    result = bench.run_meta_suite()
    assert result["ok"] is True
    assert result["regressed_control"]["detected"] is True
    assert result["regressed_control"]["cleanup_errors"] == []


def test_run_meta_suite_fails_when_healthy_control_has_cleanup_errors(monkeypatch):
    reports = [
        (
            0,
            {
                "ok": False,
                "suites": {"telemetry": {"ok": False, "checks_count": 2, "errors": [],
                                          "temp_cleanup_errors": ["leak"]}},
            },
        ),
        (
            1,
            {
                "ok": False,
                "suites": {
                    "telemetry": {
                        "ok": False,
                        "errors": ["persisted check duration (999999s) exceeds measured wall clock (0.2s)"],
                    }
                },
            },
        ),
    ]
    monkeypatch.setattr(bench, "_invoke_bench_cli", lambda argv: reports.pop(0))
    result = bench.run_meta_suite()
    assert result["ok"] is False
    assert result["healthy_control"]["cleanup_errors"] == ["leak"]


@pytest.mark.parametrize("env_name", ["OH_BROS_DATA_DIR", "PLUGIN_DATA"])
def test_bench_temp_base_fails_closed_when_configured_dir_uncreatable(tmp_path, monkeypatch, env_name):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    monkeypatch.delenv("OH_BROS_DATA_DIR", raising=False)
    monkeypatch.delenv("PLUGIN_DATA", raising=False)
    monkeypatch.setenv(env_name, str(blocker))
    with pytest.raises(OSError):
        bench._bench_temp_base()

# ── R4 Part B: rollback ownership, atomic cancel and worktree safety ─────────


def test_rollback_keeps_running_worktree_when_cancel_hits_revision_conflict(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r4-rollback-running"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="running",
        project_root=str(repo),
        brief=TaskBrief(goal="running", access=AccessMode.WRITE, write_scope=["run.txt"]),
        agent_id="native:self",
        family="google",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    worktree = repo.parent / f"r4-running-{task_id}"
    worktree.mkdir()
    ledger.set_task_paths(task_id, worktree_path=str(worktree))
    ledger.claim_task_attempt(task_id=task_id, account_key="openai:default", pid=os.getpid())
    monkeypatch.setattr(mcp_server, "_cleanup_aborted_prepared_task", lambda *a, **k: False)

    def refuse_cancel(**kwargs: object) -> dict[str, object]:
        raise ConflictError("fixture revision conflict after concurrent claim")

    monkeypatch.setattr(ledger, "record_decision", refuse_cancel)
    problems = mcp_server._rollback_created_tasks(
        ledger, [task_id], run_id=run_id, project_root=repo, paths=paths
    )
    assert worktree.is_dir(), "a still-running task must never lose its worktree"
    assert any("cancel failed" in problem for problem in problems)
    current = ledger.get_task(task_id)
    assert current is not None and current["state"] == "running"


def test_prepare_dag_rolls_back_when_post_commit_ratchet_read_fails(repo, monkeypatch):
    def boom(self: Ledger, task_id: str) -> list[dict[str, object]]:
        raise sqlite3.OperationalError("fixture post-commit ratchet read failure")

    monkeypatch.setattr(Ledger, "get_risk_ratchet", boom)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-r4-ratchet-read", str(repo), "ratchet read", [_slice("one")]
        )
    )
    assert result["ok"] is False
    assert "fixture post-commit ratchet read failure" in str(result["error"])
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.list_tasks("r-r4-ratchet-read") == []
    assert ledger.list_scope_leases("r-r4-ratchet-read") == []


def test_prepare_impl_never_claims_preexisting_task_for_rollback(repo):
    first = harness.ok(
        harness.prepare(repo, "preexisting-owned", agent="writer", acceptance_criteria=[harness.CHECK])
    )
    created: list[str] = []
    reply = json.loads(
        mcp_server._oh_bros_prepare_impl(
            created_out=created,
            run_id=harness.RUN,
            request_id="preexisting-owned",
            project_root=str(repo),
            goal="preexisting-owned",
            access="write",
            agent="writer",
            write_scope=["value.txt"],
            acceptance_criteria=[harness.CHECK],
            risk="medium",
        )
    )
    assert reply["ok"] is True
    assert reply["created"] is False
    assert reply["task_id"] == first["task_id"]
    assert created == [], "an idempotent replay must never be recorded as batch-created"

    ledger = Ledger(resolve_paths().db_path)
    problems = mcp_server._rollback_created_tasks(
        ledger, created, run_id=harness.RUN, project_root=repo, paths=resolve_paths()
    )
    assert problems == []
    assert ledger.get_task(first["task_id"]) is not None


def test_prepare_ratchet_failure_cancels_task_claimed_after_commit(repo, monkeypatch):
    claimed: list[str] = []

    def claim_then_fail(self: Ledger, run_id: str, task_id: str, *args: object, **kwargs: object) -> None:
        self.claim_task_attempt(task_id=task_id, account_key="openai:default", pid=os.getpid())
        claimed.append(task_id)
        raise sqlite3.OperationalError("fixture ratchet failure after concurrent claim")

    monkeypatch.setattr(Ledger, "append_risk_ratchet", claim_then_fail)
    reply = json.loads(
        mcp_server.oh_bros_prepare(
            "r-r4-ratchet-claim",
            "ratchet-claim",
            str(repo),
            "harden auth boundary",
            role="implement",
            risk="low",
            access="write",
            agent="writer",
            write_scope=["auth.py"],
            acceptance_criteria=[harness.CHECK],
        )
    )
    assert reply["ok"] is False
    assert "risk ratchet" in reply["error"]
    assert claimed
    row = Ledger(resolve_paths().db_path).get_task(claimed[0])
    assert row is not None and row["state"] == "cancelled"
    assert Ledger(resolve_paths().db_path).list_scope_leases("r-r4-ratchet-claim") == []


def test_prepare_idempotency_replay_rejects_foreign_project_root(repo):
    first = harness.ok(
        harness.prepare(repo, "root-replay", agent="writer", acceptance_criteria=[harness.CHECK])
    )
    other = repo.parent / "r4-foreign-root"
    other.mkdir()
    reply = json.loads(
        mcp_server.oh_bros_prepare(
            harness.RUN,
            "root-replay",
            str(other),
            "root-replay",
            access="write",
            agent="writer",
            write_scope=["value.txt"],
            acceptance_criteria=[harness.CHECK],
            risk="medium",
        )
    )
    assert reply["ok"] is False
    assert str(reply["error"]).startswith("project_root_mismatch")
    assert "task_id" not in reply
    ledger = Ledger(resolve_paths().db_path)
    assert ledger.get_task(first["task_id"]) is not None


def test_validated_run_id_rejects_symlinked_run_dir_alias(repo):
    paths = resolve_paths()
    paths.runs_dir.mkdir(parents=True, exist_ok=True)
    target = paths.runs_dir / "r4-real-run"
    target.mkdir()
    alias = paths.runs_dir / "r4-alias-run"
    if not _create_dir_link(alias, target):
        pytest.skip("directory symlinks/junctions are not supported on this platform")
    assert mcp_server._validated_run_id("r4-real-run", paths) == "r4-real-run"
    with pytest.raises(ValueError, match="symlink|reparse|outside"):
        mcp_server._validated_run_id("r4-alias-run", paths)


def test_remove_created_worktree_surfaces_git_failure_even_after_rmtree(repo, tmp_path, monkeypatch):
    paths = resolve_paths()
    root = tmp_path / "r4-wt-root"
    root.mkdir()
    monkeypatch.setattr(mcp_server, "resolve_worktree_root", lambda *a, **k: root)
    monkeypatch.setattr(mcp_server, "detect_git_repo", lambda *a, **k: (True, repo, "deadbeef"))
    task_id = "t-r4-gitfail"
    worktree = root / f"run-{task_id}-a1"
    worktree.mkdir()
    (worktree / ".git").write_text("gitdir: fixture", encoding="utf-8")

    class _Failed:
        returncode = 1
        stdout = ""
        stderr = "fixture git worktree remove failure"

    monkeypatch.setattr(mcp_server, "_run_git", lambda *a, **k: _Failed())
    problems = mcp_server._remove_created_native_worktree(worktree, repo, paths, task_id=task_id)
    assert not worktree.exists()
    assert any("git worktree remove failed" in problem for problem in problems)


def test_cleanup_surfaces_task_dir_rmtree_failure(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r4-cleanup-rmtree"
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="rmtree",
        project_root=str(repo),
        brief=TaskBrief(goal="rmtree"),
        agent_id="writer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    task_dir = paths.runs_dir / run_id / "tasks" / task_id
    task_dir.mkdir(parents=True)
    (task_dir / "keep.txt").write_text("keep", encoding="utf-8")
    real_rmtree = mcp_server.shutil.rmtree

    def locked_rmtree(path: object, *args: object, **kwargs: object) -> None:
        if Path(str(path)).name == task_id:
            raise OSError("fixture locked task directory")
        real_rmtree(path, *args, **kwargs)  # type: ignore[arg-type]

    errors: list[str] = []
    monkeypatch.setattr(mcp_server.shutil, "rmtree", locked_rmtree)
    assert mcp_server._cleanup_aborted_prepared_task(
        ledger, task_id, paths.runs_dir / run_id, runs_root=paths.runs_dir, errors=errors
    ) is True
    assert errors and "task directory removal failed" in errors[0]
    assert ledger.get_task(task_id) is None


# ── R4 Part B: native refresh gating for ack and direct submit ──────────────


def _native_task(
    ledger: Ledger,
    repo: Path,
    run_id: str,
    request_id: str,
    *,
    depends_on: list[str] | None = None,
    worktree: Path | None = None,
) -> tuple[str, str]:
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(repo),
        brief=TaskBrief(
            goal=request_id,
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=[f"{request_id}.txt"],
            depends_on=depends_on or [],
            acceptance_criteria=[CHECK],
        ),
        agent_id="native:self",
        family="google",
        model="gpt",
        effort="high",
    )
    task_id = str(row["task_id"])
    if worktree is not None:
        worktree.mkdir(parents=True, exist_ok=True)
        ledger.set_task_paths(task_id, worktree_path=str(worktree))
    return task_id, row["lease_token"]


def test_native_ack_dirty_refresh_fails_closed_without_running(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r4-native-ack-dirty"
    worktree = repo.parent / "r4-native-ack-dirty-wt"
    task_id, lease_token = _native_task(ledger, repo, run_id, "ack-dirty", worktree=worktree)

    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        lambda **kwargs: "dirty_conflict",
        raising=False,
    )
    reply = json.loads(mcp_server.oh_bros_native_ack(run_id, task_id, lease_token=lease_token))
    assert reply["ok"] is False
    assert "dirty_conflict" in reply["error"]
    row = ledger.get_task(task_id)
    assert row is not None and row["state"] == "prepared"
    assert ledger.list_active_leases() == []


def test_report_submit_direct_from_prepared_refreshes_integrated_upstream(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r4-submit-refresh"
    upstream = _prep_task(ledger, repo, run_id, "upstream", path="upstream.txt")
    _accept(ledger, run_id, upstream)
    ledger.mark_task_integrated(run_id=run_id, task_id=upstream, status="merged", commit_sha="a" * 40)
    downstream, lease_token = _native_task(
        ledger, repo, run_id, "downstream", depends_on=[upstream],
        worktree=repo.parent / "r4-submit-refresh-wt",
    )
    calls: list[dict[str, object]] = []

    def dirty(**kwargs: object) -> str:
        calls.append(dict(kwargs))
        return "dirty_conflict"

    monkeypatch.setattr(
        mcp_server.native_verify, "refresh_native_worktree_from_integration", dirty, raising=False
    )
    reply = json.loads(mcp_server.oh_bros_report_submit(run_id, downstream, "## Status\ndone", lease_token=lease_token))
    assert reply["ok"] is False
    assert "dirty_conflict" in reply["error"]
    assert calls and calls[0]["task_id"] == downstream
    row = ledger.get_task(downstream)
    assert row is not None and row["state"] == "prepared"


def test_legacy_boolean_refresh_false_with_dirty_worktree_fails_closed(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r4-legacy-dirty"
    worktree = repo.parent / "r4-legacy-dirty-wt"
    task_id, lease_token = _native_task(ledger, repo, run_id, "legacy-dirty", worktree=worktree)
    (worktree / "legacy.txt").write_text("worker edit", encoding="utf-8")
    snapshot = paths.runs_dir / run_id / "tasks" / task_id / "snapshots" / worktree.name
    snapshot.mkdir(parents=True)
    (snapshot / "legacy.txt").write_text("baseline", encoding="utf-8")

    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        None,
        raising=False,
    )
    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_non_git_native_worktree_from_integration",
        lambda **kwargs: False,
        raising=False,
    )
    row = ledger.get_task(task_id)
    assert row is not None
    error = mcp_server._refresh_native_worktree_on_ack(
        row, ledger.get_run(run_id), ledger=ledger, paths=paths
    )
    assert error is not None and "dirty_conflict" in error


# ── R4 Part B: cap_mcp_json plan_ref priority ───────────────────────────────


def test_cap_mcp_json_keeps_plan_ref_over_summary_and_run_id():
    plan_ref = "/runs/r-4/" + ("p" * 3800) + "/dag_plan.json"
    payload = {
        "ok": True,
        "run_id": "r-" + ("x" * 400),
        "plan_ref": plan_ref,
        "summary": "S" * 1200,
        "blob": "X" * 4000,
    }
    parsed = json.loads(cap_mcp_json(payload))
    assert len(json.dumps(parsed, ensure_ascii=False).encode("utf-8")) <= 4096
    assert parsed["plan_ref"] == plan_ref
    assert parsed["_truncated"] is True
    assert "run_id" not in parsed  # run_id is dropped before plan_ref


def test_cap_mcp_json_drops_summary_before_short_run_id():
    plan_ref = "/runs/r-4/" + ("p" * 4005) + "/dag_plan.json"
    payload = {
        "ok": True,
        "run_id": "r-short",
        "plan_ref": plan_ref,
        "summary": "S" * 1200,
        "blob": "X" * 4000,
    }
    parsed = json.loads(cap_mcp_json(payload))
    assert parsed["plan_ref"] == plan_ref
    assert parsed["run_id"] == "r-short"
    assert "summary" not in parsed


# ── R4 Part B: ledger dependency parity + atomic queued claim ───────────────


def test_unmet_write_ancestor_without_integration_log_is_blocked(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-r4-unmet-nolog"
    ancestor = _prep_task(ledger, repo, run_id, "ancestor", path="ancestor.txt")
    child = _prep_task(ledger, repo, run_id, "child", access=AccessMode.READ_ONLY, depends_on=[ancestor])
    _accept(ledger, run_id, ancestor)
    assert ledger.list_integrations(run_id) == []
    assert ledger.get_unmet_dependencies(child) == [ancestor]
    ledger.mark_task_integrated(run_id=run_id, task_id=ancestor, status="merged", commit_sha="a" * 40)
    assert ledger.get_unmet_dependencies(child) == []


def test_unmet_dependencies_treats_corrupt_depends_on_json_as_fail_closed(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-r4-corrupt-deps"
    ancestor = _prep_task(ledger, repo, run_id, "ancestor", path="ancestor.txt")
    child = _prep_task(ledger, repo, run_id, "child", access=AccessMode.READ_ONLY, depends_on=[ancestor])
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET depends_on_json = ? WHERE task_id = ?", ('{"bad": 1}', ancestor))
    assert ledger.get_unmet_dependencies(child) == ["<corrupt_depends_on>"]

    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET depends_on_json = ? WHERE task_id = ?", ("[1]", child))
    assert ledger.get_unmet_dependencies(child) == ["<corrupt_depends_on>"]


def test_try_claim_queued_attempt_rechecks_reopened_ancestor_atomically(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-r4-queued-recheck"
    ancestor = _prep_task(ledger, repo, run_id, "ancestor", path="ancestor.txt")
    child = _prep_task(ledger, repo, run_id, "child", access=AccessMode.READ_ONLY, depends_on=[ancestor])
    _accept(ledger, run_id, ancestor)
    ledger.mark_task_integrated(run_id=run_id, task_id=ancestor, status="merged", commit_sha="a" * 40)
    assert ledger.get_unmet_dependencies(child) == []
    ledger.enqueue_task_wait(task_id=child, bucket_key="openai:default", pid=os.getpid())
    ledger.record_decision(
        run_id=run_id,
        task_id=ancestor,
        expected_revision=int(ledger.get_task(ancestor)["revision"]),  # type: ignore[index]
        decision=DecisionKind.CONTINUE,
        feedback="reopen while child waits",
    )
    with pytest.raises(ConflictError, match="unmet dependencies"):
        ledger.try_claim_queued_attempt(
            task_id=child, bucket_key="openai:default", pid=os.getpid(), max_global=6, max_bucket=2
        )
    current = ledger.get_task(child)
    assert current is not None and current["state"] == "queued"
    assert ledger.list_active_leases() == []


# ── R4 Part B: bench warm rounding, measured pairing, meta controls ─────────


def test_bench_warm_review_component_never_rounds_sub_10x_speedup(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    monkeypatch.setattr(bench, "_warm_acp_savings_per_turn_s", lambda warm_acp: 8.49999856)
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        parallel_checks={"parallel_speedup": 2.0},
        batch_integration={"verification_reduction_x": 4.0},
        warm_acp={"process_warm_hit": True, "cold_turn_ms": 8500.0, "warm_turn_ms": 0.00144},
        dag_runtime={"dead_air_ratio": 0.0},
        shadow_guard={"unquarantined_misses": 0},
    )
    # Raw 2400 / 240.00000288 = 9.99999988x; intermediate rounding to 240.0 would falsely pass.
    assert report["small_speedup"] == 10.0  # rounded display only
    assert report["ok"] is False


def test_bench_paired_summary_never_lets_measured_workload_flip_failing_gate(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    common: dict[str, object] = {
        "parallel_checks": {"parallel_speedup": 2.0},
        "batch_integration": {"verification_reduction_x": 4.0},
        "warm_acp": {"process_warm_hit": True, "cold_turn_ms": 10.0, "warm_turn_ms": 10.0},
        "dag_runtime": {"dead_air_ratio": 0.0},
        "shadow_guard": {"unquarantined_misses": 0},
    }
    nominal = bench._bench_paired_summary(**common)  # type: ignore[arg-type]
    with_measured = bench._bench_paired_summary(  # type: ignore[arg-type]
        **common,
        measured_workload={
            "ok": True,
            "v04_wall_s": 4.0,
            "v05_wall_s": 1.0,
            "measured_speedup_x": 4.0,
            "implementation_speedup_x": 4.0,
            "orchestration_speedup_x": 4.0,
        },
    )
    assert nominal["small_speedup"] == 9.34
    assert nominal["ok"] is False
    assert with_measured["small_speedup"] == 9.34
    assert with_measured["ok"] is False
    assert with_measured["replay_estimates"] == nominal["replay_estimates"]
    assert with_measured["provenance"] == "observed_components_plus_replay_model"
    assert with_measured["replay_scaling"]["source"] == "product_components_only"
    assert with_measured["replay_scaling"]["implementation_component_scale"] == 1.0
    assert with_measured["replay_scaling"]["orchestration_component_scale"] == 1.0
    assert with_measured["measured_mini_workload"]["measured_speedup_x"] == 4.0
    assert all(est["label"] == "[estimate]" for est in with_measured["replay_estimates"].values())


def test_measured_mini_workload_reports_real_serial_vs_optimized_pairing(tmp_path):
    result = bench.measured_mini_workload(tmp_path)
    assert result["ok"] is True, result
    assert result["provenance"] == "measured_mini_workload"
    assert result["v04_wall_s"] > result["v05_wall_s"] > 0
    assert result["measured_speedup_x"] > 1.0
    phases = result["phases"]
    assert phases["per_accept_verification_runs"] == 3
    assert phases["batch_verification_runs"] == 1
    assert phases["serial_checks_s"] > phases["parallel_checks_s"] > 0
    assert phases["serial_integration_s"] > phases["batch_integration_s"] > 0


def test_run_meta_suite_rejects_empty_healthy_control(monkeypatch):
    reports = [
        (0, {}),
        (
            1,
            {
                "ok": False,
                "suites": {
                    "telemetry": {
                        "ok": False,
                        "checks_count": 2,
                        "errors": ["persisted check duration (999999s) exceeds measured wall clock (0.2s)"],
                    }
                },
            },
        ),
    ]
    monkeypatch.setattr(bench, "_invoke_bench_cli", lambda argv: reports.pop(0))
    result = bench.run_meta_suite()
    assert result["ok"] is False
    assert result["healthy_control"]["structure_ok"] is False


def test_run_meta_suite_rejects_unrelated_negative_control_error(monkeypatch):
    reports = [
        (0, {"ok": True, "suites": {"telemetry": {"ok": True, "checks_count": 2, "errors": []}}}),
        (
            1,
            {
                "ok": False,
                "suites": {
                    "telemetry": {"ok": False, "checks_count": 2, "errors": ["None"]}
                },
            },
        ),
    ]
    monkeypatch.setattr(bench, "_invoke_bench_cli", lambda argv: reports.pop(0))
    result = bench.run_meta_suite()
    assert result["ok"] is False
    assert result["regressed_control"]["defect_errors"] == []


# ── R5 Part B: run-level prepare lock, sibling baseline cleanup, transitive commit ─


def test_prepare_dag_rollback_blocks_concurrent_standalone_prepare_on_slice_a(repo, monkeypatch):
    run_id = "r-r5-dag-race"
    real_prepare = mcp_server.oh_bros_prepare
    real_rollback = mcp_server._rollback_created_tasks

    slice_a_created = threading.Event()
    standalone_started = threading.Event()
    standalone_done = threading.Event()
    order: list[str] = []
    dag_slice_a: dict[str, str] = {}
    blocked_before_failure = {"blocked": False}
    dag_out: dict[str, object] = {}
    standalone_out: dict[str, object] = {}
    errors: list[BaseException] = []

    def flaky_prepare(*args: object, **kwargs: object) -> str:
        req_id = kwargs.get("request_id")
        if req_id is None and len(args) > 1:
            req_id = args[1]
        if req_id == "slice-a":
            raw = real_prepare(*args, **kwargs)
            parsed = json.loads(raw)
            assert parsed["ok"] is True, parsed
            dag_slice_a["task_id"] = str(parsed["task_id"])
            slice_a_created.set()
            return raw
        if req_id == "slice-b":
            assert standalone_started.wait(timeout=5.0), "standalone thread never started"
            # Standalone prepare MUST remain blocked on `_run_prepare_lock` while slice-b fails.
            blocked_before_failure["blocked"] = not standalone_done.wait(timeout=0.2)
            return json.dumps({"ok": False, "error": "simulated slice-b failure"})
        return real_prepare(*args, **kwargs)

    def tracked_rollback(*args: object, **kwargs: object) -> list[str]:
        problems = real_rollback(*args, **kwargs)
        order.append("rollback_done")
        return problems

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", flaky_prepare)
    monkeypatch.setattr(mcp_server, "_rollback_created_tasks", tracked_rollback)

    def run_dag() -> None:
        try:
            dag_out["result"] = json.loads(
                mcp_server.oh_bros_prepare_dag(
                    run_id,
                    str(repo),
                    "concurrent prepare race",
                    [_slice("slice-a"), _slice("slice-b", depends_on=("slice-a",))],
                )
            )
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    def run_standalone() -> None:
        try:
            assert slice_a_created.wait(timeout=10.0), "slice-a was not created"
            standalone_started.set()
            raw = real_prepare(
                run_id,
                "slice-a",
                str(repo),
                "slice-a",
                role="implement",
                risk="low",
                access="write",
                write_scope=["slice-a.txt"],
                acceptance_criteria=[harness.CHECK],
            )
            order.append("standalone_done")
            standalone_out["result"] = json.loads(raw)
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)
        finally:
            standalone_done.set()

    t_dag = threading.Thread(target=run_dag, name="r5-prepare-dag")
    t_standalone = threading.Thread(target=run_standalone, name="r5-standalone-prepare")
    t_dag.start()
    t_standalone.start()
    t_dag.join(timeout=15.0)
    t_standalone.join(timeout=15.0)

    assert not t_dag.is_alive() and not t_standalone.is_alive()
    assert errors == [], errors
    assert blocked_before_failure["blocked"] is True
    assert order == ["rollback_done", "standalone_done"]

    dag_res = dag_out["result"]
    standalone_res = standalone_out["result"]
    assert isinstance(dag_res, dict) and dag_res["ok"] is False
    assert isinstance(standalone_res, dict) and standalone_res["ok"] is True, standalone_res
    assert standalone_res["created"] is True
    assert standalone_res["task_id"] != dag_slice_a["task_id"]

    ledger = Ledger(resolve_paths().db_path)
    assert ledger.get_task(dag_slice_a["task_id"]) is None
    surviving = ledger.get_task(str(standalone_res["task_id"]))
    assert surviving is not None and surviving["state"] == TaskState.PREPARED.value


def test_remove_created_native_worktree_and_dag_rollback_clean_sibling_baseline(repo, monkeypatch):
    paths = resolve_paths()
    nongit_project = repo.parent / "r5-nongit-project"
    nongit_project.mkdir()
    worktree_root = resolve_worktree_root(nongit_project, paths=paths)
    worktree_root.mkdir(parents=True, exist_ok=True)

    # Direct `_remove_created_native_worktree` removes BOTH `<work>` and `<work>.baseline`.
    direct_tid = "t-r5-direct-baseline"
    direct_wt = worktree_root / f"nongit-{os.getpid()}-{direct_tid}"
    direct_baseline = worktree_root / f"{direct_wt.name}.baseline"
    direct_wt.mkdir()
    direct_baseline.mkdir()
    (direct_wt / "app.txt").write_text("work", encoding="utf-8")
    (direct_baseline / ".env").write_text("SECRET=direct\n", encoding="utf-8")

    problems = mcp_server._remove_created_native_worktree(
        str(direct_wt), nongit_project, paths, task_id=direct_tid
    )
    assert problems == []
    assert not direct_wt.exists()
    assert not direct_baseline.exists()

    # Failed `oh_bros_prepare_dag` rollback also cleans up BOTH `<work>` and `<work>.baseline`.
    ledger = Ledger(paths.db_path)
    created_paths: list[Path] = []

    def fake_prepare(run_id: str, request_id: str, project_root: str, **kwargs: object) -> str:
        if request_id == "two":
            return json.dumps({"ok": False, "error": "simulated second slice failure"})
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
        wt = worktree_root / f"nongit-dag-{os.getpid()}-{row['task_id']}"
        baseline = wt.parent / f"{wt.name}.baseline"
        wt.mkdir(parents=True, exist_ok=True)
        baseline.mkdir(parents=True, exist_ok=True)
        (wt / "one.txt").write_text("v1", encoding="utf-8")
        (baseline / ".env").write_text("SECRET=dag\n", encoding="utf-8")
        created_paths.extend([wt, baseline])
        ledger.set_task_paths(str(row["task_id"]), worktree_path=str(wt))
        return json.dumps({"ok": True, "task_id": row["task_id"], "created": True})

    monkeypatch.setattr(mcp_server, "oh_bros_prepare", fake_prepare)
    result = json.loads(
        mcp_server.oh_bros_prepare_dag(
            "r-r5-nongit-baseline",
            str(nongit_project),
            "nongit sibling baseline rollback",
            [_slice("one"), _slice("two", depends_on=("one",))],
        )
    )
    assert result["ok"] is False
    assert len(created_paths) == 2
    assert all(not path.exists() for path in created_paths)
    assert ledger.list_tasks("r-r5-nongit-baseline") == []


def test_get_latest_integrated_commit_follows_transitive_write_ancestors(repo):
    ledger = Ledger(resolve_paths().db_path)
    run_id = "r-r5-transitive-commit"
    tip_a = "a" * 40
    task_a = _prep_task(ledger, repo, run_id, "task-a", access=AccessMode.WRITE, path="a.txt")
    _accept(ledger, run_id, task_a)
    ledger.mark_task_integrated(run_id=run_id, task_id=task_a, status="merged", commit_sha=tip_a)

    task_b = _prep_task(
        ledger, repo, run_id, "task-b", access=AccessMode.READ_ONLY, depends_on=[task_a]
    )
    _accept(ledger, run_id, task_b)

    task_c = _prep_task(
        ledger, repo, run_id, "task-c", access=AccessMode.WRITE, depends_on=[task_b], path="c.txt"
    )
    assert task_c
    assert ledger.get_latest_integrated_commit(run_id, [task_b]) == tip_a
    assert ledger.get_latest_integrated_commit(run_id, [task_c]) == tip_a

    # Also verify cycle safety when `depends_on_json` is corrupted into a cycle.
    cycle_run = "r-r5-transitive-cycle"
    x = _prep_task(ledger, repo, cycle_run, "x", access=AccessMode.READ_ONLY)
    y = _prep_task(ledger, repo, cycle_run, "y", access=AccessMode.READ_ONLY, depends_on=[x])
    with ledger._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET depends_on_json = ? WHERE task_id = ?", (json.dumps([y]), x))
    assert ledger.get_latest_integrated_commit(cycle_run, [y]) is None


# ── R6 Part B: native ack race window, bench raw metrics, diagnostic telemetry ─


def test_native_ack_rejects_unmet_dependency_before_calling_refresh(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r6-ack-unmet-race"
    upstream = _prep_task(ledger, repo, run_id, "upstream-a", path="a.txt")
    _accept(ledger, run_id, upstream)  # Accepted, NOT yet integrated.
    downstream, lease_token = _native_task(
        ledger,
        repo,
        run_id,
        "downstream-b",
        depends_on=[upstream],
        worktree=repo.parent / "r6-ack-unmet-wt",
    )
    refresh_calls: list[dict[str, object]] = []

    def racing_refresh(**kwargs: object) -> str:
        # Reproduce Codex R6 race: if refresh ran while A was unmet, A integrating during/after
        # refresh would let `ack_native_task` transition B to RUNNING on a stale worktree.
        refresh_calls.append(dict(kwargs))
        ledger.mark_task_integrated(
            run_id=run_id, task_id=upstream, status="merged", commit_sha="1" * 40
        )
        return "already_synced"

    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        racing_refresh,
        raising=False,
    )
    reply = json.loads(mcp_server.oh_bros_native_ack(run_id, downstream, lease_token=lease_token))
    assert reply["ok"] is False
    assert "unmet dependencies" in reply["error"]
    assert upstream in reply["error"]
    assert refresh_calls == []
    row = ledger.get_task(downstream)
    assert row is not None and row["state"] == TaskState.PREPARED.value
    assert ledger.list_active_leases() == []


@pytest.mark.parametrize(
    ("post_status", "expect_ok", "expected_error"),
    [
        ("refreshed", True, None),
        ("dirty_conflict", False, "dirty_conflict"),
        (("error", "git checkout failed"), False, "git checkout failed"),
    ],
)
def test_native_ack_post_ack_refresh_handles_concurrent_integration_and_fails_closed(
    repo, monkeypatch, post_status, expect_ok, expected_error
):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = f"r-r6-ack-post-{str(expect_ok).lower()}-{abs(hash(post_status)) % 10000}"
    upstream = _prep_task(ledger, repo, run_id, "upstream-a", path="a.txt")
    _accept(ledger, run_id, upstream)
    ledger.mark_task_integrated(
        run_id=run_id, task_id=upstream, status="merged", commit_sha="a" * 40
    )
    downstream, lease_token = _native_task(
        ledger,
        repo,
        run_id,
        "downstream-b",
        depends_on=[upstream],
        worktree=repo.parent / f"{run_id}-wt",
    )

    seen_seqs: list[int] = []

    def tracking_refresh(**kwargs: object) -> object:
        wm = mcp_server._integration_watermark(ledger, run_id)
        seen_seqs.append(wm[0])
        if len(seen_seqs) == 1:
            return "refreshed"
        return post_status

    real_ack = Ledger.ack_native_task
    injected = {"done": False}

    def ack_with_concurrent_merge(
        self: Ledger, ack_run_id: str, ack_task_id: str, **kwargs: object
    ) -> dict[str, object]:
        if ack_task_id == downstream and not injected["done"]:
            injected["done"] = True
            # Simulate upstream A integrating a second commit (seq=2) right between
            # pre-ack refresh and `ack_native_task`.
            self.mark_task_integrated(
                run_id=run_id, task_id=upstream, status="merged", commit_sha="b" * 40
            )
        return real_ack(self, ack_run_id, ack_task_id, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        tracking_refresh,
        raising=False,
    )
    monkeypatch.setattr(Ledger, "ack_native_task", ack_with_concurrent_merge)

    reply = json.loads(mcp_server.oh_bros_native_ack(run_id, downstream, lease_token=lease_token))
    assert seen_seqs == [1, 2], f"expected pre-ack seq=1 and post-ack seq=2, got {seen_seqs}"
    row = ledger.get_task(downstream)
    assert row is not None
    if expect_ok:
        assert reply["ok"] is True, reply
        assert reply["state"] == TaskState.RUNNING.value
        assert row["state"] == TaskState.RUNNING.value
        assert [lease["task_id"] for lease in ledger.list_active_leases()] == [downstream]
    else:
        assert reply["ok"] is False
        assert expected_error is not None and expected_error in reply["error"]
        assert row["state"] != TaskState.RUNNING.value
        assert row["state"] == TaskState.PREPARED.value
        assert ledger.list_active_leases() == []


def test_bench_paired_summary_prefers_unrounded_raw_component_metrics(monkeypatch, tmp_path):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    # Display-rounded `2.791` would yield 10.000194x (PASS), whereas unrounded `2.7906` yields
    # 9.999937x (FAIL). The acceptance gate MUST use the unrounded `*_raw` metric.
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        parallel_checks={"parallel_speedup": 2.791, "parallel_speedup_raw": 2.7906},
        batch_integration={"verification_reduction_x": 4.0},
        warm_acp={},
        dag_runtime={},
        shadow_guard={},
    )
    assert report["small_speedup"] == 10.0  # rounded display only
    assert report["ok"] is False

    # Confirm `_bench_parallel_checks` emits both display and raw unrounded speedup fields.
    serial = SimpleNamespace(wall_clock_s=2.7906, all_passed=True, parallel_workers=1, sum_check_s=4.0)
    parallel = SimpleNamespace(wall_clock_s=1.0, all_passed=True, parallel_workers=4, sum_check_s=5.0)
    monkeypatch.setattr(
        bench.verifier_mod,
        "verify_with_frozen_overlay",
        lambda **kwargs: serial if kwargs.get("max_parallel_checks") == 1 else parallel,
    )
    pc = bench._bench_parallel_checks(tmp_path)
    assert pc["parallel_speedup"] == 2.791
    assert pc["parallel_speedup_raw"] == pytest.approx(2.7906)

    # Confirm `dead_air_ratio_raw=0.0` is NOT skipped as falsy and `verification_reduction_x_raw`
    # overrides display rounding for the medium 10x gate.
    medium_fail = bench._bench_paired_summary(  # type: ignore[arg-type]
        parallel_checks={"parallel_speedup": 4.0, "parallel_speedup_raw": 4.0},
        batch_integration={"verification_reduction_x": 1.819, "verification_reduction_x_raw": 1.815},
        warm_acp={},
        dag_runtime={"dead_air_ratio": 0.05, "dead_air_ratio_raw": 0.0},
        shadow_guard={},
    )
    assert medium_fail["observed_components"]["dag_dead_air_ratio"] == 0.0
    assert medium_fail["medium_speedup"] == 10.0  # rounded display only
    assert medium_fail["ok"] is False


def test_bench_paired_summary_diagnostic_measured_workload_never_vetoes_passing_gate(monkeypatch):
    monkeypatch.setattr(
        bench, "run_quality_suite", lambda: {"ok": True, "total_fixtures": 30, "caught": 30}
    )
    report = bench._bench_paired_summary(  # type: ignore[arg-type]
        parallel_checks={"parallel_speedup": 4.0, "parallel_speedup_raw": 4.0},
        batch_integration={"verification_reduction_x": 4.0, "verification_reduction_x_raw": 4.0},
        warm_acp={},
        dag_runtime={"dead_air_ratio": 0.0, "dead_air_ratio_raw": 0.0},
        shadow_guard={"unquarantined_misses": 0},
        measured_workload={"ok": False},
    )
    assert report["ok"] is True
    assert report["measured_mini_workload"] == {"ok": False}


# ── R7 Part B: native ack reopen race, direct submit stale base, dag cancel ─


def test_native_ack_reverts_when_upstream_reopened_right_after_ack(repo, monkeypatch):
    (repo / "a.txt").write_text("a-v1\n", encoding="utf-8")
    (repo / "c.txt").write_text("c-v1\n", encoding="utf-8")
    harness.init_git(repo)

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r7-ack-reopen-post"

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "upstream-a",
                str(repo),
                "update a",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["a.txt"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    (Path(up_prep["worktree_path"]) / "a.txt").write_text("a-v2\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_id, upstream, "## Status\ndone\n## Summary\na", lease_token=up_prep["lease_token"])))
    up_rev = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec = harness.ok(json.loads(mcp_server.oh_bros_decide(run_id, upstream, up_rev, "accept")))
    assert dec["integration"]["merged"] == [upstream], dec
    up_after_merge = ledger.get_task(upstream)
    assert up_after_merge is not None and up_after_merge["integrated"] == 1
    merged_sha = str(up_after_merge["integration_commit"])
    assert merged_sha

    down_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "downstream-c",
                str(repo),
                "update c",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["c.txt"],
                depends_on=[upstream],
                acceptance_criteria=[],
            )
        )
    )
    downstream = str(down_prep["task_id"])

    real_ack = Ledger.ack_native_task
    reopened = {"done": False}

    def ack_then_reopen_upstream(
        self: Ledger, ack_run_id: str, ack_task_id: str, **kwargs: object
    ) -> dict[str, object]:
        claimed = real_ack(self, ack_run_id, ack_task_id, **kwargs)  # type: ignore[arg-type]
        if ack_task_id == downstream and not reopened["done"]:
            reopened["done"] = True
            up_row = self.get_task(upstream)
            assert up_row is not None
            # Reopen upstream A: clears `integrated=0` while Git integration branch stays at `merged_sha`.
            self.record_decision(
                run_id=run_id,
                task_id=upstream,
                expected_revision=int(up_row["revision"]),
                decision=DecisionKind.CONTINUE,
                feedback="reopen upstream right after downstream ack",
            )
        return claimed

    monkeypatch.setattr(Ledger, "ack_native_task", ack_then_reopen_upstream)

    reply = json.loads(mcp_server.oh_bros_native_ack(run_id, downstream, lease_token=down_prep["lease_token"]))
    assert reopened["done"] is True
    assert reply["ok"] is False
    assert "unmet dependencies" in reply["error"]
    assert upstream in reply["error"]

    c_row = ledger.get_task(downstream)
    assert c_row is not None and c_row["state"] != TaskState.RUNNING.value
    assert c_row["state"] == TaskState.PREPARED.value
    assert ledger.list_active_leases() == []

    # Confirm upstream A was reopened (`integrated=0`) while the Git integration branch still points at `merged_sha`.
    a_row = ledger.get_task(upstream)
    run_row = ledger.get_run(run_id)
    assert a_row is not None and a_row["integrated"] == 0
    assert run_row is not None and run_row["integration_branch"]
    branch_tip = harness.git(
        repo, "rev-parse", f"refs/heads/{run_row['integration_branch']}"
    ).decode("utf-8").strip()
    assert branch_tip == merged_sha


def test_native_ack_handles_upstream_reopen_during_pre_and_post_ack_refresh(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)

    # Case 1: upstream A reopens during pre-ack refresh -> abort BEFORE calling `ack_native_task`.
    run_pre = "r-r7-ack-reopen-pre"
    up_pre = _prep_task(ledger, repo, run_pre, "upstream-a", path="a.txt")
    _accept(ledger, run_pre, up_pre)
    ledger.mark_task_integrated(run_id=run_pre, task_id=up_pre, status="merged", commit_sha="a" * 40)
    down_pre, lease_token = _native_task(
        ledger,
        repo,
        run_pre,
        "downstream-c",
        depends_on=[up_pre],
        worktree=repo.parent / "r7-ack-reopen-pre-wt",
    )

    ack_calls: list[str] = []
    real_ack = Ledger.ack_native_task

    def spy_ack(self: Ledger, ack_run_id: str, ack_task_id: str, **kwargs: object) -> dict[str, object]:
        ack_calls.append(ack_task_id)
        return real_ack(self, ack_run_id, ack_task_id, **kwargs)  # type: ignore[arg-type]

    def reopen_in_pre_refresh(**kwargs: object) -> str:
        up_row = ledger.get_task(up_pre)
        assert up_row is not None
        ledger.record_decision(
            run_id=run_pre,
            task_id=up_pre,
            expected_revision=int(up_row["revision"]),
            decision=DecisionKind.CONTINUE,
            feedback="reopen during pre-ack refresh",
        )
        return "already_synced"

    monkeypatch.setattr(Ledger, "ack_native_task", spy_ack)
    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        reopen_in_pre_refresh,
        raising=False,
    )
    pre_reply = json.loads(mcp_server.oh_bros_native_ack(run_pre, down_pre, lease_token=lease_token))
    assert pre_reply["ok"] is False
    assert "unmet dependencies" in pre_reply["error"]
    assert up_pre in pre_reply["error"]
    assert ack_calls == []
    pre_row = ledger.get_task(down_pre)
    assert pre_row is not None and pre_row["state"] == TaskState.PREPARED.value
    assert ledger.list_active_leases() == []

    # Case 2: concurrent integration triggers post-ack refresh loop, and upstream A reopens during that refresh.
    run_loop = "r-r7-ack-reopen-loop"
    up_loop = _prep_task(ledger, repo, run_loop, "upstream-a", path="a.txt")
    _accept(ledger, run_loop, up_loop)
    ledger.mark_task_integrated(run_id=run_loop, task_id=up_loop, status="merged", commit_sha="1" * 40)
    down_loop, lease_token = _native_task(
        ledger,
        repo,
        run_loop,
        "downstream-c",
        depends_on=[up_loop],
        worktree=repo.parent / "r7-ack-reopen-loop-wt",
    )

    refresh_n = {"count": 0}

    def refresh_reopening_on_second_call(**kwargs: object) -> str:
        refresh_n["count"] += 1
        if refresh_n["count"] == 2:
            up_row = ledger.get_task(up_loop)
            assert up_row is not None
            ledger.record_decision(
                run_id=run_loop,
                task_id=up_loop,
                expected_revision=int(up_row["revision"]),
                decision=DecisionKind.CONTINUE,
                feedback="reopen during post-ack refresh loop",
            )
            return "refreshed"
        return "already_synced"

    injected = {"done": False}

    def ack_with_merge_before_claim(
        self: Ledger, ack_run_id: str, ack_task_id: str, **kwargs: object
    ) -> dict[str, object]:
        if ack_task_id == down_loop and not injected["done"]:
            injected["done"] = True
            self.mark_task_integrated(
                run_id=run_loop, task_id=up_loop, status="merged", commit_sha="2" * 40
            )
        return real_ack(self, ack_run_id, ack_task_id, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(Ledger, "ack_native_task", ack_with_merge_before_claim)
    monkeypatch.setattr(
        mcp_server.native_verify,
        "refresh_native_worktree_from_integration",
        refresh_reopening_on_second_call,
        raising=False,
    )
    loop_reply = json.loads(mcp_server.oh_bros_native_ack(run_loop, down_loop, lease_token=lease_token))
    assert refresh_n["count"] == 2
    assert loop_reply["ok"] is False
    assert "unmet dependencies" in loop_reply["error"]
    assert up_loop in loop_reply["error"]
    loop_row = ledger.get_task(down_loop)
    assert loop_row is not None and loop_row["state"] == TaskState.PREPARED.value
    assert ledger.list_active_leases() == []


def test_report_submit_direct_from_prepared_reloads_refreshed_git_base_commit(repo):
    (repo / "app.py").write_text("APP = 'v1'\n", encoding="utf-8")
    (repo / "other.py").write_text("OTHER = 'H1'\n", encoding="utf-8")
    (repo / "check_other_h2.py").write_text(
        "from pathlib import Path\n"
        "assert Path('other.py').read_text(encoding='utf-8').strip() == \"OTHER = 'H2'\"\n",
        encoding="utf-8",
    )
    harness.init_git(repo)
    h1 = harness.git(repo, "rev-parse", "HEAD").decode("utf-8").strip()

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r7-submit-stale-base"

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "upstream-a",
                str(repo),
                "update other.py to H2",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])

    # Prepare clean native write task B at H1 BEFORE upstream A integrates H2.
    check_h2 = {"id": "see-h2", "text": "other.py has H2", "check": f"{harness.PY} check_other_h2.py"}
    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "downstream-b",
                str(repo),
                "direct submit after upstream integration",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[check_h2],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    b_before = ledger.get_task(task_b)
    assert b_before is not None and b_before["base_commit_used"] == h1
    assert (b_wt / "other.py").read_text(encoding="utf-8") == "OTHER = 'H1'\n"

    # Now upstream A writes H2 to `other.py`, submits, and integrates into the run branch.
    (Path(up_prep["worktree_path"]) / "other.py").write_text("OTHER = 'H2'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_id, upstream, "## Status\ndone\n## Summary\nh2", lease_token=up_prep["lease_token"])))
    up_rev = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec = harness.ok(json.loads(mcp_server.oh_bros_decide(run_id, upstream, up_rev, "accept")))
    assert dec["integration"]["merged"] == [upstream], dec
    h2 = str(ledger.get_task(upstream)["integration_commit"])  # type: ignore[index]
    assert h2 and h2 != h1

    # Clean `prepared` task B calls `oh_bros_report_submit` directly without prior ack.
    reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id, task_b, "## Status\ndone\n## Summary\ndirect submit from prepared",
            lease_token=b_prep["lease_token"],
        )
    )
    assert reply["ok"] is True, reply
    assert reply["state"] == TaskState.SUCCEEDED.value, reply

    b_after = ledger.get_task(task_b)
    assert b_after is not None
    assert b_after["state"] == TaskState.SUCCEEDED.value
    assert b_after["base_commit_used"] == h2
    obs = json.loads(str(b_after["result_json"]))["observed"]
    assert obs["head_moved"] is False
    assert obs["scope_violations"] == []
    assert obs["reverted_violations"] == []
    assert (b_wt / "other.py").read_text(encoding="utf-8") == "OTHER = 'H2'\n"


def test_prepare_dag_retry_rejects_cancelled_slice_and_rolls_back_new_slices(repo, monkeypatch):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r7-dag-cancelled-retry"
    plan_ref = paths.runs_dir / run_id / "dag_plan.json"

    # Batch 1: slice "one" is claimed by a worker before slice "two" fails -> rollback cancels "one".
    real_prepare = mcp_server.oh_bros_prepare

    def fail_batch1_after_claim(*args: object, **kwargs: object) -> str:
        req_id = kwargs.get("request_id")
        if req_id is None and len(args) > 1:
            req_id = args[1]
        if req_id == "two":
            one_row = ledger.find_task_by_request(run_id, "one")
            assert one_row is not None
            ledger.claim_task_attempt(
                task_id=str(one_row["task_id"]), account_key="openai:default", pid=os.getpid()
            )
            return json.dumps({"ok": False, "error": "simulated batch-1 failure on two"})
        return real_prepare(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr(mcp_server, "oh_bros_prepare", fail_batch1_after_claim)
        batch1 = json.loads(
            mcp_server.oh_bros_prepare_dag(run_id, str(repo), "batch1", [_slice("one"), _slice("two")])
        )
    assert batch1["ok"] is False

    one_cancelled = ledger.find_task_by_request(run_id, "one")
    assert one_cancelled is not None and one_cancelled["state"] == TaskState.CANCELLED.value
    assert ledger.find_task_by_request(run_id, "two") is None
    assert not plan_ref.exists()

    # Batch 2a: retrying `["one", "two"]` refuses to reuse cancelled slice "one".
    retry_a = json.loads(
        mcp_server.oh_bros_prepare_dag(run_id, str(repo), "retry", [_slice("one"), _slice("two")])
    )
    assert retry_a["ok"] is False
    assert "slice_cancelled" in retry_a["error"]
    assert ledger.find_task_by_request(run_id, "two") is None
    assert ledger.list_scope_leases(run_id) == []
    assert not plan_ref.exists()

    # Batch 2b: retrying `["two", "one"]` creates "two" first, hits cancelled "one", and rolls back "two".
    retry_b = json.loads(
        mcp_server.oh_bros_prepare_dag(run_id, str(repo), "retry-order", [_slice("two"), _slice("one")])
    )
    assert retry_b["ok"] is False
    assert "slice_cancelled" in retry_b["error"]
    assert ledger.find_task_by_request(run_id, "two") is None
    assert ledger.list_scope_leases(run_id) == []
    assert not plan_ref.exists()
    one_still = ledger.find_task_by_request(run_id, "one")
    assert one_still is not None and one_still["state"] == TaskState.CANCELLED.value


# ── R8 Part B: running native write submit rejects stale upstream integration ─


def test_report_submit_running_native_git_task_rejects_stale_upstream_reintegration(
    repo, monkeypatch
):
    (repo / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (repo / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")
    (repo / "check_no_extra.py").write_text(
        "from pathlib import Path\n"
        "assert not Path('extra.py').exists(), 'extra.py appeared in H2'\n",
        encoding="utf-8",
    )
    harness.init_git(repo)

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    check_no_extra = {
        "id": "no-extra",
        "text": "extra.py absent",
        "check": f"{harness.PY} check_no_extra.py",
    }

    # 1. Stale pre-verify: A integrates H1 -> B acks on H1 (RUNNING) -> A continues & re-integrates H2 ->
    #    B edits app.py and submits -> MUST fail closed with `stale_upstream_integration` and stay RUNNING.
    run_stale = "r-r8-running-git-stale"
    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_stale,
                "upstream-a",
                str(repo),
                "update other.py and optional extra.py",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py", "extra.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    up_wt = Path(str(up_prep["worktree_path"]))
    (up_wt / "other.py").write_text("OTHER = 'H1'\n", encoding="utf-8")
    harness.ok(
        json.loads(mcp_server.oh_bros_report_submit(run_stale, upstream, "## Status\ndone\n## Summary\nh1", lease_token=up_prep["lease_token"]))
    )
    up_rev1 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec1 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_stale, upstream, up_rev1, "accept")))
    assert dec1["integration"]["merged"] == [upstream], dec1
    h1 = str(ledger.get_task(upstream)["integration_commit"])  # type: ignore[index]
    assert h1

    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_stale,
                "downstream-b",
                str(repo),
                "edit app.py on H1",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[check_no_extra],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    ack_b = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_stale, task_b, lease_token=b_prep["lease_token"])))
    assert ack_b["state"] == TaskState.RUNNING.value
    b_running = ledger.get_task(task_b)
    assert b_running is not None and b_running["base_commit_used"] == h1

    # Continue upstream A and re-integrate H2 != H1 while B is RUNNING.
    up_rev2 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    continued = harness.ok(
        json.loads(
            mcp_server.oh_bros_decide(run_stale, upstream, up_rev2, "continue", feedback="add extra.py")
        )
    )
    (up_wt / "extra.py").write_text("EXTRA = 'H2'\n", encoding="utf-8")
    harness.ok(
        json.loads(mcp_server.oh_bros_report_submit(run_stale, upstream, "## Status\ndone\n## Summary\nh2", lease_token=continued["lease_token"]))
    )
    up_rev3 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec2 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_stale, upstream, up_rev3, "accept")))
    assert dec2["integration"]["merged"] == [upstream], dec2
    h2 = str(ledger.get_task(upstream)["integration_commit"])  # type: ignore[index]
    assert h2 and h2 != h1
    assert ledger.get_unmet_dependencies(task_b) == []

    (b_wt / "app.py").write_text("APP = 'b-on-h1'\n", encoding="utf-8")
    stale_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_stale, task_b, "## Status\ndone\n## Summary\nstale git submit", files_touched=["app.py"],
            lease_token=ack_b["lease_token"],
        )
    )
    assert stale_reply["ok"] is False
    assert "stale_upstream_integration" in stale_reply["error"]
    b_after_stale = ledger.get_task(task_b)
    assert b_after_stale is not None and b_after_stale["state"] == TaskState.RUNNING.value

    # 2. Mid-verification race: upstream re-integrates H2 DURING `verify_native_write_submission` ->
    #    post-verify staleness re-check MUST also reject and keep B out of `succeeded`.
    run_mid = "r-r8-running-git-mid-verify"
    up_mid_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_mid,
                "upstream-a",
                str(repo),
                "mid-verify upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py", "extra.py"],
                acceptance_criteria=[],
            )
        )
    )
    up_mid = str(up_mid_prep["task_id"])
    up_mid_wt = Path(str(up_mid_prep["worktree_path"]))
    (up_mid_wt / "other.py").write_text("OTHER = 'H1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_mid, up_mid, "## Status\ndone\n## Summary\nh1", lease_token=up_mid_prep["lease_token"])))
    up_mid_rev1 = int(ledger.get_task(up_mid)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_mid, up_mid, up_mid_rev1, "accept")))

    b_mid_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_mid,
                "downstream-b",
                str(repo),
                "mid-verify downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[up_mid],
                acceptance_criteria=[check_no_extra],
            )
        )
    )
    b_mid = str(b_mid_prep["task_id"])
    b_mid_wt = Path(str(b_mid_prep["worktree_path"]))
    ack_mid = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_mid, b_mid, lease_token=b_mid_prep["lease_token"])))
    (b_mid_wt / "app.py").write_text("APP = 'mid-race'\n", encoding="utf-8")

    real_verify = mcp_server.verify_native_write_submission
    reintegrated_mid = {"done": False}

    def verify_with_mid_reintegration(*args: object, **kwargs: object) -> object:
        res = real_verify(*args, **kwargs)  # type: ignore[arg-type]
        task_arg = args[0] if args else kwargs.get("task_row")
        if isinstance(task_arg, dict) and task_arg.get("task_id") == b_mid and not reintegrated_mid["done"]:
            reintegrated_mid["done"] = True
            rev = int(ledger.get_task(up_mid)["revision"])  # type: ignore[index]
            continued = harness.ok(
                json.loads(mcp_server.oh_bros_decide(run_mid, up_mid, rev, "continue", feedback="mid race"))
            )
            (up_mid_wt / "extra.py").write_text("EXTRA = 'H2-mid'\n", encoding="utf-8")
            harness.ok(
                json.loads(mcp_server.oh_bros_report_submit(run_mid, up_mid, "## Status\ndone\n## Summary\nh2", lease_token=continued["lease_token"]))
            )
            rev2 = int(ledger.get_task(up_mid)["revision"])  # type: ignore[index]
            dec_mid = harness.ok(json.loads(mcp_server.oh_bros_decide(run_mid, up_mid, rev2, "accept")))
            assert dec_mid["integration"]["merged"] == [up_mid], dec_mid
        return res

    with monkeypatch.context() as mp:
        mp.setattr(mcp_server, "verify_native_write_submission", verify_with_mid_reintegration)
        mid_reply = json.loads(
            mcp_server.oh_bros_report_submit(
                run_mid, b_mid, "## Status\ndone\n## Summary\nmid verify race", files_touched=["app.py"],
                lease_token=ack_mid["lease_token"],
            )
        )
    assert reintegrated_mid["done"] is True
    assert mid_reply["ok"] is False
    assert "stale_upstream_integration" in mid_reply["error"]
    b_mid_after = ledger.get_task(b_mid)
    assert b_mid_after is not None and b_mid_after["state"] == TaskState.RUNNING.value

    # 3. Fresh upstream (H1 == H1, A did NOT re-integrate) -> RUNNING B submits cleanly!
    run_fresh = "r-r8-running-git-fresh"
    up_ok_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_fresh,
                "upstream-a",
                str(repo),
                "fresh upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    up_ok = str(up_ok_prep["task_id"])
    (Path(str(up_ok_prep["worktree_path"])) / "other.py").write_text("OTHER = 'H1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_fresh, up_ok, "## Status\ndone\n## Summary\nh1", lease_token=up_ok_prep["lease_token"])))
    up_ok_rev = int(ledger.get_task(up_ok)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_fresh, up_ok, up_ok_rev, "accept")))

    b_ok_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_fresh,
                "downstream-b",
                str(repo),
                "fresh downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[up_ok],
                acceptance_criteria=[check_no_extra],
            )
        )
    )
    b_ok = str(b_ok_prep["task_id"])
    b_ok_wt = Path(str(b_ok_prep["worktree_path"]))
    ack_ok = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_fresh, b_ok, lease_token=b_ok_prep["lease_token"])))
    (b_ok_wt / "app.py").write_text("APP = 'fresh-h1'\n", encoding="utf-8")
    fresh_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_fresh, b_ok, "## Status\ndone\n## Summary\nfresh git submit", files_touched=["app.py"],
            lease_token=ack_ok["lease_token"],
        )
    )
    assert fresh_reply["ok"] is True, fresh_reply
    assert fresh_reply["state"] == TaskState.SUCCEEDED.value


def test_report_submit_running_native_non_git_task_rejects_stale_upstream_snapshot(tmp_path, monkeypatch):
    # Ensure isolated data/config/cache/worktree dirs and non-Git project root.
    harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]
    project = tmp_path / "nongit-r8-project"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    (project / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (project / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")
    (project / "check_no_extra.py").write_text(
        "from pathlib import Path\n"
        "assert not Path('extra.py').exists(), 'extra.py appeared in S2'\n",
        encoding="utf-8",
    )

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    check_no_extra = {
        "id": "no-extra",
        "text": "extra.py absent",
        "check": f"{harness.PY} check_no_extra.py",
    }

    # 1. Stale non-Git snapshot: A integrates S1 -> B acks on S1 (RUNNING) -> A continues & re-integrates S2 ->
    #    B edits app.py and submits -> MUST fail closed with `stale_upstream_integration` and stay RUNNING.
    run_stale = "r-r8-running-nongit-stale"
    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_stale,
                "upstream-a",
                str(project),
                "non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py", "extra.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    up_wt = Path(str(up_prep["worktree_path"]))
    (up_wt / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(
        json.loads(mcp_server.oh_bros_report_submit(run_stale, upstream, "## Status\ndone\n## Summary\ns1", lease_token=up_prep["lease_token"]))
    )
    up_rev1 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec1 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_stale, upstream, up_rev1, "accept")))
    assert dec1["integration"]["merged"] == [upstream], dec1

    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_stale,
                "downstream-b",
                str(project),
                "non-git downstream on S1",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[check_no_extra],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    ack_b = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_stale, task_b, lease_token=b_prep["lease_token"])))
    assert ack_b["state"] == TaskState.RUNNING.value

    meta_b = paths.runs_dir / run_stale / "tasks" / task_b / "native_workspace.json"
    hints_b = json.loads(meta_b.read_text(encoding="utf-8"))
    assert hints_b.get("integration_snapshot_digest")

    # Continue A and re-integrate S2 != S1 while B is RUNNING.
    up_rev2 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    continued = harness.ok(
        json.loads(
            mcp_server.oh_bros_decide(run_stale, upstream, up_rev2, "continue", feedback="add extra.py")
        )
    )
    (up_wt / "extra.py").write_text("EXTRA = 'S2'\n", encoding="utf-8")
    harness.ok(
        json.loads(mcp_server.oh_bros_report_submit(run_stale, upstream, "## Status\ndone\n## Summary\ns2", lease_token=continued["lease_token"]))
    )
    up_rev3 = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    dec2 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_stale, upstream, up_rev3, "accept")))
    assert dec2["integration"]["merged"] == [upstream], dec2
    assert ledger.get_unmet_dependencies(task_b) == []

    (b_wt / "app.py").write_text("APP = 'b-on-s1'\n", encoding="utf-8")
    stale_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_stale, task_b, "## Status\ndone\n## Summary\nstale non-git submit", files_touched=["app.py"],
            lease_token=ack_b["lease_token"],
        )
    )
    assert stale_reply["ok"] is False
    assert "stale_upstream_integration" in stale_reply["error"]
    b_after = ledger.get_task(task_b)
    assert b_after is not None and b_after["state"] == TaskState.RUNNING.value

    # Legacy hints without `integration_snapshot_digest` MUST ALSO reject S2 != S1 via baseline hash fallback.
    hints_legacy = dict(hints_b)
    hints_legacy.pop("integration_snapshot_digest", None)
    meta_b.write_text(json.dumps(hints_legacy), encoding="utf-8")
    legacy_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_stale, task_b, "## Status\ndone\n## Summary\nlegacy stale non-git", files_touched=["app.py"],
            lease_token=ack_b["lease_token"],
        )
    )
    assert legacy_reply["ok"] is False
    assert "stale_upstream_integration" in legacy_reply["error"]
    b_after_legacy = ledger.get_task(task_b)
    assert b_after_legacy is not None and b_after_legacy["state"] == TaskState.RUNNING.value

    # 2. Fresh non-Git snapshot (S1 == S1) -> RUNNING B submits cleanly!
    run_fresh = "r-r8-running-nongit-fresh"
    up_ok_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_fresh,
                "upstream-a",
                str(project),
                "fresh non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    up_ok = str(up_ok_prep["task_id"])
    (Path(str(up_ok_prep["worktree_path"])) / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_fresh, up_ok, "## Status\ndone\n## Summary\ns1", lease_token=up_ok_prep["lease_token"])))
    up_ok_rev = int(ledger.get_task(up_ok)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_fresh, up_ok, up_ok_rev, "accept")))

    b_ok_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_fresh,
                "downstream-b",
                str(project),
                "fresh non-git downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[up_ok],
                acceptance_criteria=[check_no_extra],
            )
        )
    )
    b_ok = str(b_ok_prep["task_id"])
    b_ok_wt = Path(str(b_ok_prep["worktree_path"]))
    ack_ok = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_fresh, b_ok, lease_token=b_ok_prep["lease_token"])))
    (b_ok_wt / "app.py").write_text("APP = 'fresh-s1'\n", encoding="utf-8")
    fresh_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_fresh, b_ok, "## Status\ndone\n## Summary\nfresh non-git submit", files_touched=["app.py"],
            lease_token=ack_ok["lease_token"],
        )
    )
    assert fresh_reply["ok"] is True, fresh_reply
    assert fresh_reply["state"] == TaskState.SUCCEEDED.value


def test_submit_native_result_atomically_rejects_concurrent_upstream_reintegration(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R9 HIGH: `submit_native_result` atomically enforces upstream commit & integration_log seq."""
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)

    # 1. Direct SQLite ledger test:
    #    A integrated at H1 -> B (native:self, write, depends_on=[A], base_commit_used=H1) acked ->
    #    A re-integrates at H2 -> BOTH unconditional base_commit_used check AND explicit
    #    `expected_integration_seq` check reject B atomically inside BEGIN IMMEDIATE!
    run_direct = "r-r9-atomic-ledger-direct"
    h1 = "1" * 40
    h2 = "2" * 40
    h3 = "3" * 40
    a_row, _ = ledger.prepare_task(
        run_id=run_direct,
        request_id="up-a",
        project_root=str(repo),
        brief=TaskBrief(
            goal="upstream A",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["a.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_a = str(a_row["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_direct,
            task_id=task_a,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="a h1"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        lease_token=a_row["lease_token"],
    )
    a_rev = int(ledger.get_task(task_a)["revision"])  # type: ignore[index]
    ledger.record_decision(
        run_id=run_direct,
        task_id=task_a,
        expected_revision=a_rev,
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    ledger.mark_task_integrated(run_id=run_direct, task_id=task_a, status="merged", commit_sha=h1)

    b_row, _ = ledger.prepare_task(
        run_id=run_direct,
        request_id="down-b",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream B on H1",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["b.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_b = str(b_row["task_id"])
    ledger.set_task_base_commit_used(task_b, h1)
    acked_b = ledger.ack_native_task(run_direct, task_b, lease_token=b_row["lease_token"])
    assert acked_b["state"] == TaskState.RUNNING.value

    # Upstream A re-integrates at H2 (seq advances 1 -> 2) before B commits its H1 result.
    ledger.mark_task_integrated(run_id=run_direct, task_id=task_a, status="merged", commit_sha=h2)

    res_b = TaskExecutionResult(
        run_id=run_direct,
        task_id=task_b,
        attempt=int(acked_b["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="stale b on h1"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    # 1a. Unconditional `base_commit_used` check (no kwargs needed!).
    with pytest.raises(ConflictError, match="stale_upstream_integration"):
        ledger.submit_native_result(res_b, lease_token=acked_b["lease_token"])
    b_check1 = ledger.get_task(task_b)
    assert b_check1 is not None and b_check1["state"] == TaskState.RUNNING.value

    # 1b. Explicit `expected_integration_seq` check (protects non-Git runs where commit_sha is None too!).
    with pytest.raises(ConflictError, match="stale_upstream_integration"):
        ledger.submit_native_result(res_b, expected_upstream_commit=h2, expected_integration_seq=1, lease_token=acked_b["lease_token"])
    b_check2 = ledger.get_task(task_b)
    assert b_check2 is not None and b_check2["state"] == TaskState.RUNNING.value

    # 1c. Unrelated sibling D integrates H3 after A (H2) BEFORE downstream C prepares on run tip H3:
    #     C has `depends_on=[A]` and `base_commit_used=H3` (subsumes H2) -> must NOT false-positive!
    d_row, _ = ledger.prepare_task(
        run_id=run_direct,
        request_id="sib-d",
        project_root=str(repo),
        brief=TaskBrief(
            goal="sibling D",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["d.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_d = str(d_row["task_id"])
    ledger.mark_task_integrated(run_id=run_direct, task_id=task_d, status="merged", commit_sha=h3)
    c_row, _ = ledger.prepare_task(
        run_id=run_direct,
        request_id="down-c",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream C on run tip H3",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["c.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_c = str(c_row["task_id"])
    ledger.set_task_base_commit_used(task_c, h3)
    acked_c = ledger.ack_native_task(run_direct, task_c, lease_token=c_row["lease_token"])
    res_c = TaskExecutionResult(
        run_id=run_direct,
        task_id=task_c,
        attempt=int(acked_c["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="fresh c on h3"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    # Matching base commit (`h3 == h3`) with stale `expected_integration_seq` still fails on seq guard.
    with pytest.raises(ConflictError, match="integration_log advanced from seq 2 to 3"):
        ledger.submit_native_result(res_c, expected_upstream_commit=h3, expected_integration_seq=2, lease_token=acked_c["lease_token"])
    c_check = ledger.get_task(task_c)
    assert c_check is not None and c_check["state"] == TaskState.RUNNING.value
    sub_c = ledger.submit_native_result(
        res_c,
        expected_upstream_commit=h3,
        expected_integration_seq=3,
        lease_token=acked_c["lease_token"],
    )
    assert sub_c["state"] == TaskState.SUCCEEDED.value

    # 2. End-to-end `oh_bros_report_submit` race window (Git):
    #    Inject upstream A's H2 re-integration AFTER the post-verify `_check_running_native_upstream_stale`
    #    passes and right BEFORE `ledger.submit_native_result` opens its SQLite `BEGIN IMMEDIATE` TX.
    run_e2e = "r-r9-post-verify-to-tx-race"
    (repo / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (repo / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")
    harness.init_git(repo)

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_e2e,
                "upstream-a",
                str(repo),
                "e2e upstream A",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py", "extra.py"],
                acceptance_criteria=[],
            )
        )
    )
    up_id = str(up_prep["task_id"])
    up_wt = Path(str(up_prep["worktree_path"]))
    (up_wt / "other.py").write_text("OTHER = 'H1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_e2e, up_id, "## Status\ndone\n## Summary\nh1", lease_token=up_prep["lease_token"])))
    up_rev1 = int(ledger.get_task(up_id)["revision"])  # type: ignore[index]
    dec1 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_e2e, up_id, up_rev1, "accept")))
    assert dec1["integration"]["merged"] == [up_id], dec1
    e2e_h1 = str(ledger.get_task(up_id)["integration_commit"])  # type: ignore[index]

    down_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_e2e,
                "downstream-b",
                str(repo),
                "e2e downstream B",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[up_id],
                acceptance_criteria=[],
            )
        )
    )
    down_id = str(down_prep["task_id"])
    down_wt = Path(str(down_prep["worktree_path"]))
    ack_down = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_e2e, down_id, lease_token=down_prep["lease_token"])))
    assert ack_down["state"] == TaskState.RUNNING.value
    down_rev_before = int(ack_down["revision"])
    (down_wt / "app.py").write_text("APP = 'b-on-h1'\n", encoding="utf-8")

    # Hook right BEFORE `Ledger.submit_native_result` commits B (i.e., strictly AFTER post-verify
    # `_check_running_native_upstream_stale` returned None!).
    real_submit = Ledger.submit_native_result
    race_state = {"injected": False}

    def submit_with_late_reintegration(
        self: Ledger,
        result: TaskExecutionResult,
        *,
        expected_upstream_commit: str | None = None,
        expected_integration_seq: int | None = None,
        **kwargs,
    ) -> dict[str, object]:
        if result.task_id == down_id and not race_state["injected"]:
            race_state["injected"] = True
            rev = int(self.get_task(up_id)["revision"])  # type: ignore[index]
            continued = harness.ok(
                json.loads(mcp_server.oh_bros_decide(run_e2e, up_id, rev, "continue", feedback="late race"))
            )
            (up_wt / "extra.py").write_text("EXTRA = 'H2-late'\n", encoding="utf-8")
            harness.ok(
                json.loads(mcp_server.oh_bros_report_submit(run_e2e, up_id, "## Status\ndone\n## Summary\nh2", lease_token=continued["lease_token"]))
            )
            rev2 = int(self.get_task(up_id)["revision"])  # type: ignore[index]
            dec2 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_e2e, up_id, rev2, "accept")))
            assert dec2["integration"]["merged"] == [up_id], dec2
            e2e_h2 = str(self.get_task(up_id)["integration_commit"])  # type: ignore[index]
            assert e2e_h2 and e2e_h2 != e2e_h1
        return real_submit(
            self,
            result,
            expected_upstream_commit=expected_upstream_commit,
            expected_integration_seq=expected_integration_seq,
            **kwargs,
        )

    with monkeypatch.context() as mp:
        mp.setattr(Ledger, "submit_native_result", submit_with_late_reintegration)
        race_reply = json.loads(
            mcp_server.oh_bros_report_submit(
                run_e2e, down_id, "## Status\ndone\n## Summary\nlate race submit", files_touched=["app.py"],
                lease_token=ack_down["lease_token"],
            )
        )
    assert race_state["injected"] is True
    assert race_reply["ok"] is False
    assert "stale_upstream_integration" in race_reply["error"]
    assert race_reply["task_id"] == down_id
    assert race_reply["state"] == TaskState.RUNNING.value
    assert race_reply["revision"] == down_rev_before
    down_after = ledger.get_task(down_id)
    assert down_after is not None and down_after["state"] == TaskState.RUNNING.value
    # No orphan report.md published for the rejected submission.
    assert not (paths.runs_dir / run_e2e / "tasks" / down_id / "a1" / "report.md").exists()

    # 3. End-to-end non-Git race window: `expected_integration_seq` atomically rejects late merge too!
    ng_project = tmp_path / "nongit-r9-race-project"
    ng_project.mkdir()
    (ng_project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    (ng_project / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (ng_project / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")
    run_ng = "r-r9-nongit-post-verify-race"
    ng_up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_ng,
                "ng-up",
                str(ng_project),
                "non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py", "extra.py"],
                acceptance_criteria=[],
            )
        )
    )
    ng_up = str(ng_up_prep["task_id"])
    ng_up_wt = Path(str(ng_up_prep["worktree_path"]))
    (ng_up_wt / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_ng, ng_up, "## Status\ndone\n## Summary\ns1", lease_token=ng_up_prep["lease_token"])))
    ng_rev1 = int(ledger.get_task(ng_up)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_ng, ng_up, ng_rev1, "accept")))

    ng_down_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_ng,
                "ng-down",
                str(ng_project),
                "non-git downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[ng_up],
                acceptance_criteria=[],
            )
        )
    )
    ng_down = str(ng_down_prep["task_id"])
    ng_down_wt = Path(str(ng_down_prep["worktree_path"]))
    ng_ack = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_ng, ng_down, lease_token=ng_down_prep["lease_token"])))
    (ng_down_wt / "app.py").write_text("APP = 'ng-on-s1'\n", encoding="utf-8")

    ng_race = {"injected": False}

    def submit_with_late_nongit_reintegration(
        self: Ledger,
        result: TaskExecutionResult,
        *,
        expected_upstream_commit: str | None = None,
        expected_integration_seq: int | None = None,
        **kwargs,
    ) -> dict[str, object]:
        if result.task_id == ng_down and not ng_race["injected"]:
            ng_race["injected"] = True
            rev = int(self.get_task(ng_up)["revision"])  # type: ignore[index]
            continued = harness.ok(
                json.loads(mcp_server.oh_bros_decide(run_ng, ng_up, rev, "continue", feedback="ng late race"))
            )
            (ng_up_wt / "extra.py").write_text("EXTRA = 'S2-late'\n", encoding="utf-8")
            harness.ok(
                json.loads(mcp_server.oh_bros_report_submit(run_ng, ng_up, "## Status\ndone\n## Summary\ns2", lease_token=continued["lease_token"]))
            )
            rev2 = int(self.get_task(ng_up)["revision"])  # type: ignore[index]
            dec2 = harness.ok(json.loads(mcp_server.oh_bros_decide(run_ng, ng_up, rev2, "accept")))
            assert dec2["integration"]["merged"] == [ng_up], dec2
        return real_submit(
            self,
            result,
            expected_upstream_commit=expected_upstream_commit,
            expected_integration_seq=expected_integration_seq,
            **kwargs,
        )

    with monkeypatch.context() as mp:
        mp.setattr(Ledger, "submit_native_result", submit_with_late_nongit_reintegration)
        ng_reply = json.loads(
            mcp_server.oh_bros_report_submit(
                run_ng, ng_down, "## Status\ndone\n## Summary\nng late race", files_touched=["app.py"],
                lease_token=ng_ack["lease_token"],
            )
        )
    assert ng_race["injected"] is True
    assert ng_reply["ok"] is False
    assert "stale_upstream_integration" in ng_reply["error"]
    assert ng_reply["task_id"] == ng_down
    assert ng_reply["state"] == TaskState.RUNNING.value
    assert ng_reply["revision"] == int(ng_ack["revision"])
    ng_after = ledger.get_task(ng_down)
    assert ng_after is not None and ng_after["state"] == TaskState.RUNNING.value


def test_report_submit_running_non_git_scandir_permission_error_returns_structured_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R9 MEDIUM: `PermissionError` during non-Git snapshot digest returns structured `_err`, never crashes."""
    harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]
    project = tmp_path / "nongit-r9-scandir-project"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: false\n",
        encoding="utf-8",
    )
    (project / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (project / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r9-nongit-scandir-perm"

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "upstream-a",
                str(project),
                "non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    (Path(str(up_prep["worktree_path"])) / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_id, upstream, "## Status\ndone\n## Summary\ns1", lease_token=up_prep["lease_token"])))
    up_rev = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_id, upstream, up_rev, "accept")))

    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "downstream-b",
                str(project),
                "non-git downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    ack_b = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_id, task_b, lease_token=b_prep["lease_token"])))
    assert ack_b["state"] == TaskState.RUNNING.value
    rev_before = int(ack_b["revision"])
    (b_wt / "app.py").write_text("APP = 'edited'\n", encoding="utf-8")

    def deny_scandir(*args: object, **kwargs: object) -> object:
        raise PermissionError("scandir denied")

    # 1. Modern hints path (`integration_snapshot_digest` present): `_non_git_snapshot_digest` raises.
    with monkeypatch.context() as mp:
        mp.setattr(mcp_server.native_verify, "_non_git_snapshot_digest", deny_scandir)
        reply_modern = json.loads(
            mcp_server.oh_bros_report_submit(
                run_id, task_b, "## Status\ndone\n## Summary\nperm modern", files_touched=["app.py"],
                lease_token=ack_b["lease_token"],
            )
        )
    assert reply_modern["ok"] is False
    assert "stale_upstream_integration" in reply_modern["error"]
    assert "scandir denied" in reply_modern["error"]
    assert reply_modern["task_id"] == task_b
    assert reply_modern["state"] == TaskState.RUNNING.value
    assert reply_modern["revision"] == rev_before
    b_after_modern = ledger.get_task(task_b)
    assert b_after_modern is not None and b_after_modern["state"] == TaskState.RUNNING.value

    # 2. Legacy hints path (no `integration_snapshot_digest`): bounded snapshot hashing raises.
    meta_b = paths.runs_dir / run_id / "tasks" / task_b / "native_workspace.json"
    hints = json.loads(meta_b.read_text(encoding="utf-8"))
    hints.pop("integration_snapshot_digest", None)
    meta_b.write_text(json.dumps(hints), encoding="utf-8")

    with monkeypatch.context() as mp:
        mp.setattr(mcp_server.runner, "_bounded_filtered_snapshot_hashes", deny_scandir)
        reply_legacy = json.loads(
            mcp_server.oh_bros_report_submit(
                run_id, task_b, "## Status\ndone\n## Summary\nperm legacy", files_touched=["app.py"],
                lease_token=ack_b["lease_token"],
            )
        )
    assert reply_legacy["ok"] is False
    assert "stale_upstream_integration" in reply_legacy["error"]
    assert "scandir denied" in reply_legacy["error"]
    assert reply_legacy["task_id"] == task_b
    assert reply_legacy["state"] == TaskState.RUNNING.value
    assert reply_legacy["revision"] == rev_before
    b_after_legacy = ledger.get_task(task_b)
    assert b_after_legacy is not None and b_after_legacy["state"] == TaskState.RUNNING.value


def test_r10_submit_native_result_rejects_mismatched_expected_upstream_commit_even_with_current_seq(
    repo: Path,
) -> None:
    """R10 MEDIUM: caller-supplied `expected_upstream_commit` must never override `base_commit_used`."""
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r10-expected-upstream-commit-consistency"
    h1 = "a" * 40
    h2 = "b" * 40

    a_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="up-a",
        project_root=str(repo),
        brief=TaskBrief(
            goal="upstream write A",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["a.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_a = str(a_row["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_id,
            task_id=task_a,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="a h1"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        lease_token=a_row["lease_token"],
    )
    a_rev = int(ledger.get_task(task_a)["revision"])  # type: ignore[index]
    ledger.record_decision(
        run_id=run_id,
        task_id=task_a,
        expected_revision=a_rev,
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    ledger.mark_task_integrated(run_id=run_id, task_id=task_a, status="merged", commit_sha=h1)

    b_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="down-b-stale",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream B based on H1",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["b.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_b = str(b_row["task_id"])
    ledger.set_task_base_commit_used(task_b, h1)
    acked_b = ledger.ack_native_task(run_id, task_b, lease_token=b_row["lease_token"])
    assert acked_b["state"] == TaskState.RUNNING.value

    # Upstream A re-integrates to H2, advancing integration_log seq 1 -> 2.
    ledger.mark_task_integrated(run_id=run_id, task_id=task_a, status="merged", commit_sha=h2)
    current_seq = int(ledger.list_integrations(run_id)[-1]["seq"])
    assert current_seq == 2

    res_b = TaskExecutionResult(
        run_id=run_id,
        task_id=task_b,
        attempt=int(acked_b["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="stale b trying to spoof H2 + current seq"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )

    # Direct caller passes BOTH the NEW upstream commit H2 AND the CURRENT seq N:
    # must fail closed because task's recorded base_commit_used is still H1!
    with pytest.raises(
        ConflictError,
        match=r"stale_upstream_integration: expected_upstream_commit .* does not match task base_commit_used",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=h2,
            expected_integration_seq=current_seq,
            lease_token=acked_b["lease_token"],
        )
    b_after = ledger.get_task(task_b)
    assert b_after is not None and b_after["state"] == TaskState.RUNNING.value

    # Valid submission where base_commit_used == H2, expected_upstream_commit == H2,
    # and expected_integration_seq == current_seq still succeeds cleanly.
    fresh_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="down-fresh-h2",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream fresh based on H2",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["fresh.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_fresh = str(fresh_row["task_id"])
    ledger.set_task_base_commit_used(task_fresh, h2)
    acked_fresh = ledger.ack_native_task(run_id, task_fresh, lease_token=fresh_row["lease_token"])
    sub_fresh = ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_id,
            task_id=task_fresh,
            attempt=int(acked_fresh["attempt"]),
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="fresh on h2"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        expected_upstream_commit=h2,
        expected_integration_seq=current_seq,
        lease_token=acked_fresh["lease_token"],
    )
    assert sub_fresh["state"] == TaskState.SUCCEEDED.value

    # Missing persisted `base_commit_used` fails closed even when caller supplies `expected_upstream_commit`
    # matching the latest integrated commit H2 (caller input cannot substitute for persisted state).
    empty_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="down-empty-base",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream without recorded base_commit_used",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["empty_base.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_empty = str(empty_row["task_id"])
    acked_empty = ledger.ack_native_task(run_id, task_empty, lease_token=empty_row["lease_token"])
    res_empty = TaskExecutionResult(
        run_id=run_id,
        task_id=task_empty,
        attempt=int(acked_empty["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="empty base_commit_used"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h2[:12]}",
    ):
        ledger.submit_native_result(
            res_empty,
            expected_upstream_commit=h1,
            expected_integration_seq=current_seq,
            lease_token=acked_empty["lease_token"],
        )
    empty_mid = ledger.get_task(task_empty)
    assert empty_mid is not None and empty_mid["state"] == TaskState.RUNNING.value

    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h2[:12]}",
    ):
        ledger.submit_native_result(
            res_empty,
            expected_upstream_commit=h2,
            expected_integration_seq=current_seq,
            lease_token=acked_empty["lease_token"],
        )
    empty_after = ledger.get_task(task_empty)
    assert empty_after is not None and empty_after["state"] == TaskState.RUNNING.value


def test_r11_submit_native_result_rejects_missing_base_commit_when_git_upstream_integrated(
    repo: Path,
) -> None:
    """R11 MEDIUM #12: empty `base_commit_used` + empty `expected_upstream_commit` fails closed for Git upstream."""
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)

    # 1. Git upstream integrated with commit H1 at seq = 1:
    #    dependent write task with empty base_commit_used and expected_upstream_commit=None must fail closed.
    run_git = "r-r11-missing-base-commit-git"
    h1 = "c" * 40
    a_row, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="up-git-a",
        project_root=str(repo),
        brief=TaskBrief(
            goal="upstream git write A",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["a.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_a = str(a_row["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_git,
            task_id=task_a,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="a h1"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        lease_token=a_row["lease_token"],
    )
    a_rev = int(ledger.get_task(task_a)["revision"])  # type: ignore[index]
    ledger.record_decision(
        run_id=run_git,
        task_id=task_a,
        expected_revision=a_rev,
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    ledger.mark_task_integrated(run_id=run_git, task_id=task_a, status="merged", commit_sha=h1)
    assert int(ledger.list_integrations(run_git)[-1]["seq"]) == 1

    b_row, _ = ledger.prepare_task(
        run_id=run_git,
        request_id="down-git-b",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream write B without base_commit_used",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["b.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_b = str(b_row["task_id"])
    ledger.set_task_base_commit_used(task_b, "")
    acked_b = ledger.ack_native_task(run_git, task_b, lease_token=b_row["lease_token"])
    assert acked_b["state"] == TaskState.RUNNING.value

    res_b = TaskExecutionResult(
        run_id=run_git,
        task_id=task_b,
        attempt=int(acked_b["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="missing base commit"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h1[:12]}",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=None,
            expected_integration_seq=1,
            lease_token=acked_b["lease_token"],
        )
    b_after = ledger.get_task(task_b)
    assert b_after is not None and b_after["state"] == TaskState.RUNNING.value

    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h1[:12]}",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=None,
            expected_integration_seq=None,
            lease_token=acked_b["lease_token"],
        )
    b_after_noseq = ledger.get_task(task_b)
    assert b_after_noseq is not None and b_after_noseq["state"] == TaskState.RUNNING.value

    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h1[:12]}",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit="   ",
            expected_integration_seq=1,
            lease_token=acked_b["lease_token"],
        )
    b_after_ws = ledger.get_task(task_b)
    assert b_after_ws is not None and b_after_ws["state"] == TaskState.RUNNING.value

    # 2. Non-Git upstream integration (`commit_sha=None`, `seq=1`):
    #    empty `base_commit_used` with matching `expected_integration_seq=1` still succeeds cleanly.
    run_ng = "r-r11-missing-base-commit-nongit"
    ng_a_row, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="up-ng-a",
        project_root=str(repo),
        brief=TaskBrief(
            goal="upstream non-git write A",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["a.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    ng_task_a = str(ng_a_row["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_ng,
            task_id=ng_task_a,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="ng a"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        lease_token=ng_a_row["lease_token"],
    )
    ng_a_rev = int(ledger.get_task(ng_task_a)["revision"])  # type: ignore[index]
    ledger.record_decision(
        run_id=run_ng,
        task_id=ng_task_a,
        expected_revision=ng_a_rev,
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    ledger.mark_task_integrated(run_id=run_ng, task_id=ng_task_a, status="merged", commit_sha=None)
    assert int(ledger.list_integrations(run_ng)[-1]["seq"]) == 1

    ng_b_row, _ = ledger.prepare_task(
        run_id=run_ng,
        request_id="down-ng-b",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream non-git write B",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["b.py"],
            depends_on=[ng_task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    ng_task_b = str(ng_b_row["task_id"])
    ledger.set_task_base_commit_used(ng_task_b, "")
    acked_ng_b = ledger.ack_native_task(run_ng, ng_task_b, lease_token=ng_b_row["lease_token"])
    res_ng_b = TaskExecutionResult(
        run_id=run_ng,
        task_id=ng_task_b,
        attempt=int(acked_ng_b["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="non-git ok"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    with pytest.raises(ConflictError, match="integration_log advanced"):
        ledger.submit_native_result(
            res_ng_b,
            expected_upstream_commit=None,
            expected_integration_seq=0,
            lease_token=acked_ng_b["lease_token"],
        )
    sub_ng_b = ledger.submit_native_result(
        res_ng_b,
        expected_upstream_commit=None,
        expected_integration_seq=1,
        lease_token=acked_ng_b["lease_token"],
    )
    assert sub_ng_b["state"] == TaskState.SUCCEEDED.value


def test_r11_mcp_legacy_non_git_stale_check_preflights_and_excludes_baseline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R11 MEDIUM #11: legacy non-Git stale check preflights `current_baseline` and honors excludes/budgets."""
    harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]
    project = tmp_path / "nongit-r11-legacy-budget"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(
        (
            "version: 1\n"
            "hydration:\n"
            "  mode: none\n"
            "verification:\n"
            "  baseline_required: false\n"
            "snapshot_exclude:\n"
            "  - 'cache/**'\n"
            "  - '*.tmpcache'\n"
            "max_snapshot_files: 6\n"
            "max_snapshot_bytes: 512\n"
        ),
        encoding="utf-8",
    )
    (project / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (project / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r11-legacy-nongit-budget"

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "upstream-a",
                str(project),
                "non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    (Path(str(up_prep["worktree_path"])) / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_id, upstream, "## Status\ndone\n## Summary\ns1", lease_token=up_prep["lease_token"])))
    up_rev = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_id, upstream, up_rev, "accept")))

    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "downstream-b",
                str(project),
                "non-git downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    ack_b = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_id, task_b, lease_token=b_prep["lease_token"])))
    assert ack_b["state"] == TaskState.RUNNING.value
    rev_before = int(ack_b["revision"])
    (b_wt / "app.py").write_text("APP = 'edited'\n", encoding="utf-8")

    # Force the legacy fallback branch (no `integration_snapshot_digest` in hints).
    run_dir = paths.runs_dir / run_id
    task_dir = run_dir / "tasks" / task_b
    meta_b = task_dir / "native_workspace.json"
    hints = json.loads(meta_b.read_text(encoding="utf-8"))
    hints.pop("integration_snapshot_digest", None)
    meta_b.write_text(json.dumps(hints), encoding="utf-8")

    run_row = ledger.get_run(run_id)
    assert run_row is not None
    int_snap = mcp_server.native_verify._resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
    assert int_snap is not None
    current_baseline = mcp_server.native_verify._resolve_non_git_task_baseline(task_dir, run_dir, b_wt)
    assert current_baseline.is_dir()

    # 1. `current_baseline` exceeding `max_snapshot_bytes` fails fast in preflight BEFORE hashing.
    oversized = current_baseline / "huge.bin"
    oversized.write_bytes(b"Z" * 1024)
    hash_spy = Mock(wraps=mcp_server.runner._bounded_filtered_snapshot_hashes)
    try:
        with monkeypatch.context() as mp:
            mp.setattr(mcp_server.runner, "_bounded_filtered_snapshot_hashes", hash_spy)
            reply_bytes = json.loads(
                mcp_server.oh_bros_report_submit(
                    run_id, task_b, "## Status\ndone\n## Summary\nbytes overflow", files_touched=["app.py"],
                    lease_token=ack_b["lease_token"],
                )
            )
        assert reply_bytes["ok"] is False
        assert "stale_upstream_integration" in reply_bytes["error"]
        assert reply_bytes["state"] == TaskState.RUNNING.value
        assert reply_bytes["revision"] == rev_before
        assert hash_spy.call_count == 0
        b_after_bytes = ledger.get_task(task_b)
        assert b_after_bytes is not None and b_after_bytes["state"] == TaskState.RUNNING.value

        # Defense-in-depth: even if preflight is skipped (TOCTOU growth), bounded hashing still rejects.
        with monkeypatch.context() as mp:
            mp.setattr(mcp_server, "preflight_snapshot_budget", lambda *args, **kwargs: (0, 0))
            reply_toctou = json.loads(
                mcp_server.oh_bros_report_submit(
                    run_id, task_b, "## Status\ndone\n## Summary\ntoctou overflow", files_touched=["app.py"],
                    lease_token=ack_b["lease_token"],
                )
            )
        assert reply_toctou["ok"] is False
        assert "stale_upstream_integration" in reply_toctou["error"]
        b_after_toctou = ledger.get_task(task_b)
        assert b_after_toctou is not None and b_after_toctou["state"] == TaskState.RUNNING.value
    finally:
        oversized.unlink(missing_ok=True)

    # 2. `current_baseline` exceeding `max_snapshot_files` fails fast in preflight BEFORE hashing.
    extra_files = [current_baseline / f"extra_{idx}.txt" for idx in range(7)]
    hash_spy_files = Mock(wraps=mcp_server.runner._bounded_filtered_snapshot_hashes)
    try:
        for path in extra_files:
            path.write_text("x\n", encoding="utf-8")
        with monkeypatch.context() as mp:
            mp.setattr(mcp_server.runner, "_bounded_filtered_snapshot_hashes", hash_spy_files)
            reply_files = json.loads(
                mcp_server.oh_bros_report_submit(
                    run_id, task_b, "## Status\ndone\n## Summary\nfiles overflow", files_touched=["app.py"],
                    lease_token=ack_b["lease_token"],
                )
            )
        assert reply_files["ok"] is False
        assert "stale_upstream_integration" in reply_files["error"]
        assert reply_files["state"] == TaskState.RUNNING.value
        assert reply_files["revision"] == rev_before
        assert hash_spy_files.call_count == 0
    finally:
        for path in extra_files:
            path.unlink(missing_ok=True)

    # 3. Excluded files matching `contract.snapshot_exclude` in `current_baseline` and `int_snap`
    #    are skipped by both preflight and bounded hashing (no budget failure and no false staleness).
    (current_baseline / "cache").mkdir(exist_ok=True)
    (current_baseline / "cache" / "base_only.bin").write_bytes(b"B" * 2048)
    (current_baseline / "local.tmpcache").write_bytes(b"L" * 2048)
    (int_snap / "cache").mkdir(exist_ok=True)
    (int_snap / "cache" / "int_only.bin").write_bytes(b"I" * 2048)

    task_row = ledger.get_task(task_b)
    assert task_row is not None
    brief_b = TaskBrief.model_validate_json(str(task_row["brief_json"]))
    assert (
        mcp_server._check_running_native_upstream_stale(
            task_row, run_row, brief_b, ledger=ledger, paths=paths
        )
        is None
    )

    # Mirror baseline's excluded files into the worktree while keeping a different excluded file in `int_snap`
    # so end-to-end `oh_bros_report_submit` exercises both pre-verify and post-verify legacy stale checks.
    (b_wt / "cache").mkdir(exist_ok=True)
    (b_wt / "cache" / "base_only.bin").write_bytes(b"B" * 2048)
    (b_wt / "local.tmpcache").write_bytes(b"L" * 2048)

    ok_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id, task_b, "## Status\ndone\n## Summary\nexcluded cache ok", files_touched=["app.py"],
            lease_token=ack_b["lease_token"],
        )
    )
    assert ok_reply["ok"] is True, ok_reply
    assert ok_reply["state"] == TaskState.SUCCEEDED.value


def test_r12_submit_native_result_requires_persisted_base_commit_even_when_caller_supplies_sha(
    repo: Path,
) -> None:
    """R12 MEDIUM #9: caller-supplied `expected_upstream_commit` cannot substitute for missing `base_commit_used`."""
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r12-persisted-base-commit-required"
    h1 = "d" * 40
    h2 = "e" * 40

    a_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="up-a",
        project_root=str(repo),
        brief=TaskBrief(
            goal="upstream git write A",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["a.py"],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_a = str(a_row["task_id"])
    ledger.submit_native_result(
        TaskExecutionResult(
            run_id=run_id,
            task_id=task_a,
            attempt=1,
            state=TaskState.SUCCEEDED,
            claimed=ClaimedReport(status="done", summary="a h1"),
            observed=ObservedReport(
                agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
            ),
        ),
        lease_token=a_row["lease_token"],
    )
    a_rev = int(ledger.get_task(task_a)["revision"])  # type: ignore[index]
    ledger.record_decision(
        run_id=run_id,
        task_id=task_a,
        expected_revision=a_rev,
        decision=DecisionKind.ACCEPT,
        feedback="ok",
    )
    ledger.mark_task_integrated(run_id=run_id, task_id=task_a, status="merged", commit_sha=h1)
    ledger.mark_task_integrated(run_id=run_id, task_id=task_a, status="merged", commit_sha=h2)
    cur_seq = int(ledger.list_integrations(run_id)[-1]["seq"])
    assert cur_seq == 2

    # 1. Managed `native:self` write task with empty persisted `base_commit_used=""`:
    #    passing `expected_upstream_commit=H2` and `expected_integration_seq=cur_seq` MUST fail closed.
    b_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="down-b-empty-base",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream managed write B without persisted base",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["b.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:self",
        family="google",
        model="gemini",
        effort="high",
    )
    task_b = str(b_row["task_id"])
    ledger.set_task_base_commit_used(task_b, "")
    acked_b = ledger.ack_native_task(run_id, task_b, lease_token=b_row["lease_token"])
    res_b = TaskExecutionResult(
        run_id=run_id,
        task_id=task_b,
        attempt=int(acked_b["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="spoofed expected_upstream_commit"),
        observed=ObservedReport(
            agent_id="native:self", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h2[:12]}",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=h2,
            expected_integration_seq=cur_seq,
            lease_token=acked_b["lease_token"],
        )
    b_after = ledger.get_task(task_b)
    assert b_after is not None and b_after["state"] == TaskState.RUNNING.value

    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h2[:12]}",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=h2,
            expected_integration_seq=None,
            lease_token=acked_b["lease_token"],
        )
    b_after_noseq = ledger.get_task(task_b)
    assert b_after_noseq is not None and b_after_noseq["state"] == TaskState.RUNNING.value

    # 2. Seq-fenced non-`native:self` write task with empty `base_commit_used` also fails closed.
    c_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id="down-c-seq-fenced",
        project_root=str(repo),
        brief=TaskBrief(
            goal="downstream seq-fenced write C without persisted base",
            risk=RiskLevel.LOW,
            access=AccessMode.WRITE,
            write_scope=["c.py"],
            depends_on=[task_a],
            acceptance_criteria=[],
        ),
        agent_id="native:research",
        family="google",
        model="gemini",
        effort="high",
    )
    task_c = str(c_row["task_id"])
    ledger.set_task_base_commit_used(task_c, "")
    acked_c = ledger.ack_native_task(run_id, task_c, lease_token=c_row["lease_token"])
    res_c = TaskExecutionResult(
        run_id=run_id,
        task_id=task_c,
        attempt=int(acked_c["attempt"]),
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="seq fenced without persisted base"),
        observed=ObservedReport(
            agent_id="native:research", family="google", cwd=str(repo), exit_code=0, duration_s=0.1
        ),
    )
    with pytest.raises(
        ConflictError,
        match=rf"stale_upstream_integration: missing persisted base_commit_used.*{h2[:12]}",
    ):
        ledger.submit_native_result(
            res_c,
            expected_upstream_commit=h2,
            expected_integration_seq=cur_seq,
            lease_token=acked_c["lease_token"],
        )
    c_after = ledger.get_task(task_c)
    assert c_after is not None and c_after["state"] == TaskState.RUNNING.value

    # Without `expected_integration_seq`, supplying an `expected_upstream_commit` that disagrees with
    # empty persisted `base_commit_used` is still rejected by the strict consistency check.
    with pytest.raises(
        ConflictError,
        match=r"stale_upstream_integration: expected_upstream_commit .* does not match task base_commit_used",
    ):
        ledger.submit_native_result(
            res_c,
            expected_upstream_commit=h2,
            expected_integration_seq=None,
            lease_token=acked_c["lease_token"],
        )

    # 3. Once persisted `base_commit_used` is set to H2, mismatched `expected_upstream_commit=H1`
    #    is rejected while matching `expected_upstream_commit=H2` + `expected_integration_seq=cur_seq` succeeds.
    ledger.set_task_base_commit_used(task_b, h2)
    with pytest.raises(
        ConflictError,
        match=r"stale_upstream_integration: expected_upstream_commit .* does not match task base_commit_used",
    ):
        ledger.submit_native_result(
            res_b,
            expected_upstream_commit=h1,
            expected_integration_seq=cur_seq,
            lease_token=acked_b["lease_token"],
        )
    sub_b = ledger.submit_native_result(
        res_b,
        expected_upstream_commit=h2,
        expected_integration_seq=cur_seq,
        lease_token=acked_b["lease_token"],
    )
    assert sub_b["state"] == TaskState.SUCCEEDED.value


def test_r12_mcp_modern_non_git_stale_check_forwards_contract_snapshot_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R12 MEDIUM #12: modern non-Git stale check forwards `max_snapshot_files`/`max_snapshot_bytes`."""
    harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]
    project = tmp_path / "nongit-r12-modern-budget"
    project.mkdir()
    (project / ".oh-bros.yaml").write_text(
        (
            "version: 1\n"
            "hydration:\n"
            "  mode: none\n"
            "verification:\n"
            "  baseline_required: false\n"
            "snapshot_exclude:\n"
            "  - 'cache/**'\n"
            "max_snapshot_files: 6\n"
            "max_snapshot_bytes: 512\n"
        ),
        encoding="utf-8",
    )
    (project / "app.py").write_text("APP = 'v0'\n", encoding="utf-8")
    (project / "other.py").write_text("OTHER = 'v0'\n", encoding="utf-8")

    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    run_id = "r-r12-modern-nongit-budget"

    up_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "upstream-a",
                str(project),
                "non-git upstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["other.py"],
                acceptance_criteria=[],
            )
        )
    )
    upstream = str(up_prep["task_id"])
    (Path(str(up_prep["worktree_path"])) / "other.py").write_text("OTHER = 'S1'\n", encoding="utf-8")
    harness.ok(json.loads(mcp_server.oh_bros_report_submit(run_id, upstream, "## Status\ndone\n## Summary\ns1", lease_token=up_prep["lease_token"])))
    up_rev = int(ledger.get_task(upstream)["revision"])  # type: ignore[index]
    harness.ok(json.loads(mcp_server.oh_bros_decide(run_id, upstream, up_rev, "accept")))

    b_prep = harness.ok(
        json.loads(
            mcp_server.oh_bros_prepare(
                run_id,
                "downstream-b",
                str(project),
                "non-git downstream",
                role="implement",
                risk="low",
                access="write",
                agent="native:self",
                write_scope=["app.py"],
                depends_on=[upstream],
                acceptance_criteria=[],
            )
        )
    )
    task_b = str(b_prep["task_id"])
    b_wt = Path(str(b_prep["worktree_path"]))
    ack_b = harness.ok(json.loads(mcp_server.oh_bros_native_ack(run_id, task_b, lease_token=b_prep["lease_token"])))
    assert ack_b["state"] == TaskState.RUNNING.value
    (b_wt / "app.py").write_text("APP = 'edited'\n", encoding="utf-8")

    # Confirm the modern hints branch (`integration_snapshot_digest` present) is active.
    run_dir = paths.runs_dir / run_id
    meta_b = run_dir / "tasks" / task_b / "native_workspace.json"
    hints = json.loads(meta_b.read_text(encoding="utf-8"))
    assert "integration_snapshot_digest" in hints

    run_row = ledger.get_run(run_id)
    task_row = ledger.get_task(task_b)
    assert run_row is not None and task_row is not None
    brief_b = TaskBrief.model_validate_json(str(task_row["brief_json"]))
    int_snap = mcp_server.native_verify._resolve_non_git_integration_snapshot(run_row, run_dir, paths=paths)
    assert int_snap is not None

    # 1. Verify `_check_running_native_upstream_stale` forwards `max_files=6` and `max_bytes=512`
    #    explicitly to `native_verify._non_git_snapshot_digest` (and down to bounded snapshot hashing).
    digest_spy = Mock(wraps=mcp_server.native_verify._non_git_snapshot_digest)
    hash_spy = Mock(wraps=mcp_server.runner._bounded_filtered_snapshot_hashes)
    with monkeypatch.context() as mp:
        mp.setattr(mcp_server.native_verify, "_non_git_snapshot_digest", digest_spy)
        mp.setattr(mcp_server.runner, "_bounded_filtered_snapshot_hashes", hash_spy)
        stale_err = mcp_server._check_running_native_upstream_stale(
            task_row, run_row, brief_b, ledger=ledger, paths=paths
        )
    assert stale_err is None
    assert digest_spy.call_count == 1
    assert digest_spy.call_args.kwargs["max_files"] == 6
    assert digest_spy.call_args.kwargs["max_bytes"] == 512
    assert hash_spy.call_count == 1
    assert hash_spy.call_args.kwargs["max_files"] == 6
    assert hash_spy.call_args.kwargs["max_bytes"] == 512

    # 2. Defense-in-depth (TOCTOU): even when preflight is bypassed, `_non_git_snapshot_digest`
    #    itself enforces `contract.max_snapshot_bytes` and `contract.max_snapshot_files`.
    oversized = int_snap / "toctou_huge.bin"
    try:
        oversized.write_bytes(b"B" * 1024)
        with monkeypatch.context() as mp:
            mp.setattr(mcp_server, "preflight_snapshot_budget", lambda *args, **kwargs: (0, 0))
            err_bytes = mcp_server._check_running_native_upstream_stale(
                task_row, run_row, brief_b, ledger=ledger, paths=paths
            )
        assert err_bytes is not None
        assert "stale_upstream_integration: unable to verify non-Git integration snapshot" in err_bytes
    finally:
        oversized.unlink(missing_ok=True)

    extra_files = [int_snap / f"toctou_extra_{idx}.txt" for idx in range(7)]
    try:
        for path in extra_files:
            path.write_text("x\n", encoding="utf-8")
        with monkeypatch.context() as mp:
            mp.setattr(mcp_server, "preflight_snapshot_budget", lambda *args, **kwargs: (0, 0))
            err_files = mcp_server._check_running_native_upstream_stale(
                task_row, run_row, brief_b, ledger=ledger, paths=paths
            )
        assert err_files is not None
        assert "stale_upstream_integration: unable to verify non-Git integration snapshot" in err_files
    finally:
        for path in extra_files:
            path.unlink(missing_ok=True)

    # 3. Normal end-to-end submission still succeeds with the forwarded contract snapshot limits.
    ok_reply = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id, task_b, "## Status\ndone\n## Summary\nmodern budget ok", files_touched=["app.py"],
            lease_token=ack_b["lease_token"],
        )
    )
    assert ok_reply["ok"] is True, ok_reply
    assert ok_reply["state"] == TaskState.SUCCEEDED.value
