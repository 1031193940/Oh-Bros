"""Deterministic regressions for Codex Part B Round-1 blind review findings (Phase 3 Wave 2)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from pathlib import Path
from unittest.mock import Mock

import pytest

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import bench, cli, mcp_server
from oh_bros.contracts import AcceptanceCriterion, AccessMode, RiskLevel, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger, ScopeConflictError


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
