"""F16 pairs share the registered inputs, never the state or the success counter."""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import sys

import pytest

from oh_bros import bench
from oh_bros.routing.ratchet import evaluate_release_gate_policy


@pytest.fixture
def inputs(tmp_path):
    source = tmp_path / "src"
    bench._init_git_repo(source, {"input.txt": "registered snapshot\n"})
    config = tmp_path / "config"
    config.mkdir()
    (config / "machine.yaml").write_text("setting: original\n", encoding="utf-8")
    return source, config


_PREPARE = """
import json, os
from pathlib import Path
from oh_bros.paths import resolve_paths, ensure_dirs
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.contracts import TaskBrief

p = resolve_paths()
ensure_dirs(p)
db = Ledger(p.db_path)
row, created = db.prepare_task(run_id="same-run", request_id="same-request", project_root=str(Path.cwd()),
    brief=TaskBrief(goal="same goal"), family="offline", agent_id="bench", model=None, effort=None)
print(json.dumps([created, os.getpid(), str(p.db_path), Path("input.txt").read_text()]))
"""


def _tree(root):
    return {p.relative_to(root): p.read_bytes() if p.is_file() else None for p in root.rglob("*")}


def test_fresh_process_ledger_repo_config_and_provider_state_per_pair_and_arm(tmp_path, inputs):
    source, config = inputs
    base = tmp_path / "arms"
    a, b, c = (bench.create_isolated_arm_workspace(base, pid, name, source, config)
               for pid, name in (("p1", "baseline"), ("p1", "candidate"), ("p2", "baseline")))
    def prepare(arm):
        child = arm.run([sys.executable, "-c", _PREPARE])
        assert child.returncode == 0, child.stderr
        return json.loads(child.stdout)

    before = _tree(b.root)
    first = prepare(a)
    assert first[0] is True and prepare(a)[0] is False
    env = a.environment()
    for key in ("OH_BROS_CONFIG_DIR", "OH_BROS_CACHE_DIR", "OH_BROS_WORKTREE_ROOT", "CODEX_HOME", "DSH_HOME"):
        directory = Path(env[key])
        directory.mkdir(exist_ok=True, parents=True)
        (directory / "warm").write_text("private")
    (a.root / "config" / "machine.yaml").write_text("setting: changed")
    (a.repo / "input.txt").write_text("dirty")
    assert _tree(b.root) == before
    assert (config / "machine.yaml").read_text() == "setting: original\n"
    assert (source / "input.txt").read_text() == "registered snapshot\n"
    other, another_pair = prepare(b), prepare(c)
    assert other[0] is another_pair[0] is True
    assert first[1] != other[1] and len({first[2], other[2], another_pair[2]}) == 3
    assert first[3] == other[3] == another_pair[3] == "registered snapshot\n"
    with pytest.raises(FileExistsError):
        bench.create_isolated_arm_workspace(base, "p1", "baseline", source, config)


def _pass(unit="u", worker=100, host=20):
    evidence = dict(state_id="git:tree", spec_digest="spec", proof_ok=True, proof_passed=True,
                    risk_effective_final="high", strict=True, author_families=["author"],
                    delivered_review_families=["independent"], review_verdicts=["pass"], review_task_id="review-1")
    return dict(delivery_unit_id=unit, agent_tokens=worker, host_tokens=host,
                applied_state="applied", applied_target="git:tree", gate_evidence=evidence,
                verification=dict(verification_level="full", passed=True, integration_state_id="git:tree",
                                  spec_digest="spec"),
                apply_result=dict(ok=True, mode="apply", release_gate=evaluate_release_gate_policy(evidence)))


def _trial(*attempts, wall=10, orch=2):
    return dict(attempts=list(attempts), wall_s=wall, orchestration_s=orch)


def _pair(unit, left, right, *, kind="code", stratum="cold"):
    return dict(pair_id="p-" + unit, delivery_unit_id=unit, kind=kind, stratum=stratum, baseline=left, candidate=right)


@pytest.mark.parametrize("section,key,value", [
    ("apply_result", "mode", "branch"), ("apply_result", "mode", "patch"),
    ("apply_result", "mode", "mark_applied"), ("apply_result", "ok", False),
    ("apply_result", "already_applied", True), ("apply_result", "release_gate", {"allowed": True}),
    ("verification", "verification_level", "incremental"), ("verification", "passed", False),
    ("verification", "spec_digest", "stale-spec"), ("verification", "integration_state_id", "stale-tree"),
    ("record", "applied_target", "other-tree"), ("record", "applied_state", "patch_exported"),
    ("record", "override_reason", "skip"), ("record", "manual_skip", True),
    ("gate_evidence", "author_families", ["independent"]), ("gate_evidence", "review_verdicts", ["fail"]),
    ("gate_evidence", "author_families", []),
    ("gate_evidence", "risk_effective_final", "critical"), ("gate_evidence", "verification_deferred", True),
])
def test_code_requires_exact_full_proof_independent_reviews_and_real_apply(section, key, value):
    attempt = _pass()
    assert bench.evaluate_delivery_unit_success(attempt)
    (attempt if section == "record" else attempt[section])[key] = value
    if section == "gate_evidence":
        attempt["apply_result"]["release_gate"] = evaluate_release_gate_policy(attempt[section])
    assert not bench.evaluate_delivery_unit_success(attempt)


_PAIRED_LEDGER = """
import json, sqlite3
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.integrator import collect_release_gate_evidence
p = resolve_paths()
db = Ledger(p.db_path)
rid = "paired-control"
"""

_SEED_PAIRED_PROOF = """
run = db.get_run(rid)
e = collect_release_gate_evidence(run, p.runs_dir / rid, db)
db.record_integration_verification(rid, integration_state_id=e["state_id"], spec_digest=e["spec_digest"],
                                   checks=[], passed=True)
review, _ = db.prepare_task(run_id=rid, request_id="review", project_root=run["project_root"],
    brief=TaskBrief(goal="review", role="verify_review", review_target="integration",
                    upstream_refs=["blind-integration-full.md"]),
    family="reviewer", agent_id="reviewer", model=None, effort=None)
observed = {"family":"reviewer", "review_target":"integration", "integration_state_id":e["state_id"],
            "spec_digest":e["spec_digest"], "review_policy_digest":e["review_policy_digest"],
            "review_verdict":"pass", "review_coverage_ok":True}
with sqlite3.connect(p.db_path) as conn:
    conn.execute("UPDATE tasks SET state='succeeded',result_json=? WHERE task_id=?",
                 (json.dumps({"observed":observed}), review["task_id"]))
"""


def test_real_failed_gate_exports_and_mark_applied_keep_cost_and_time(tmp_path, inputs):
    arm = bench.create_isolated_arm_workspace(tmp_path / "arms", "p", "a", *inputs)
    child = arm.run([sys.executable, "-c", "from oh_bros.bench import _paired_control_driver; _paired_control_driver()"],
                    stdin=json.dumps({"delivery_unit_id": "u"}))
    assert child.returncode == 0, child.stderr
    attempts = json.loads(child.stdout)["attempts"]
    branch, patch, blocked = (record["apply_result"] for record in attempts)
    assert branch["ok"] and branch["mode"] == "branch" and branch["branch"]
    assert patch["ok"] and patch["mode"] == "patch" and Path(patch["patch"]).is_file()
    assert not blocked["ok"] and blocked["release_gate"]["allowed"] is False
    assert all("apply" not in r["release_gate"]["allowed_modes"] for r in (branch, patch))
    arm.run(["git", "merge", "--ff-only", branch["branch"]]).check_returncode()
    mark = arm.run([sys.executable, "-c", _PAIRED_LEDGER + """
from oh_bros.workspace.integrator import apply_run_to_main
reason = "paired experiment manual override"
for override in ("", reason):
    denied = apply_run_to_main(rid, ledger=db, mark_applied=True, override_reason=override)
    assert not denied["ok"] and denied["error"] == "release_gate_blocked", denied
    assert "missing_integration_verification" in denied["reasons"]
""" + _SEED_PAIRED_PROOF + """
print(json.dumps(apply_run_to_main(rid, ledger=db, mark_applied=True, override_reason=reason)))
"""])
    assert mark.returncode == 0, mark.stderr
    receipt = json.loads(mark.stdout)
    assert receipt["ok"] and receipt["applied_state"] == "applied" and receipt["mode"] == "mark_applied"
    attempts.append(dict(delivery_unit_id="u", applied_state="applied", apply_result=receipt))
    for attempt in attempts:
        attempt.update(agent_tokens=8, host_tokens=2)
    trial = _trial(*attempts, wall=17)
    r = bench.summarize_paired_experiment([_pair("u", trial, trial)])
    for a in (r["baseline"], r["candidate"]):
        assert (a["attempts"], a["unique_successes"], a["success_rate"]) == (4, 0, 0)
        assert (a["agent_only_total_tokens"], a["end_to_end_total_tokens"]) == (32, 40)
        assert a["agent_only_kpi"] is a["end_to_end_kpi"] is None
        assert a["wall_s"]["p95"] == 17
    assert r["verdict"] == "inconclusive"


def test_observer_counts_real_gated_apply_once(tmp_path_factory, inputs):
    arm = bench.create_isolated_arm_workspace(tmp_path_factory.mktemp("ok"), "p", "a", *inputs)
    child = arm.run([sys.executable, "-c", "from oh_bros.bench import _paired_control_driver; _paired_control_driver()"],
                    stdin=json.dumps({"delivery_unit_id": "u"}))
    assert child.returncode == 0, child.stderr
    assert not (arm.repo / "control.txt").exists()
    # Seed verification and a distinct, target-bound review in the ledger. The production gate
    # collects these records and the real apply transaction moves and checks the destination HEAD.
    child = arm.run([sys.executable, "-c", _PAIRED_LEDGER + _SEED_PAIRED_PROOF + """
from oh_bros.bench import observe_paired_apply
print(json.dumps([observe_paired_apply(rid, "u", ledger=db, paths=p) for _ in range(2)]))
"""])
    assert child.returncode == 0, child.stderr
    first, repeat = json.loads(child.stdout)
    assert bench.evaluate_delivery_unit_success(first), first
    assert not bench.evaluate_delivery_unit_success(repeat)
    assert (arm.repo / "control.txt").read_text() == "unverified change\n"


def test_duplicate_success_retries_late_usage_and_read_only_queue():
    # Include the reconciled late cost of a failed attempt and two observations for the same delivery.
    trial = _trial(dict(delivery_unit_id="u", error="timeout", agent_tokens=9, host_tokens=1), _pass(), _pass())
    report = _trial(dict(delivery_unit_id="r", access="read_only", report_state="accepted", agent_tokens=6, host_tokens=1))
    r = bench.summarize_paired_experiment([_pair("u", trial, trial), _pair("r", report, report, kind="report")])
    a = r["baseline"]
    assert (a["attempts"], a["unique_successes"], a["success_rate"]) == (4, 1, 1)
    assert (a["report_units"], a["accepted_reports"], a["accepted_report_rate"]) == (1, 1, 1)
    assert a["accepted_report"] == ["r"]
    assert a["agent_only_kpi"] == a["agent_only_total_tokens"] == 215
    assert a["end_to_end_kpi"] == a["end_to_end_total_tokens"] == 257
    assert a["errors"] == {"timeout": 1}


def test_paired_quantiles_bootstrap_ratios_and_preregistered_threshold():
    pairs = [_pair(str(i), _trial(_pass(str(i), 100, 0), wall=x), _trial(_pass(str(i), y, 0), wall=x + 2))
             for i, (x, y) in enumerate([(10, 30), (20, 60), (30, 90)])]
    def summarize():
        return bench.summarize_paired_experiment(pairs, seed=23, bootstrap_samples=600)
    result = summarize()
    assert result["ci_95"] == summarize()["ci_95"]
    assert [p["diff"]["agent_only_kpi"] for p in result["pairs"]] == [-70, -40, -10]
    assert result["baseline"]["wall_s"] == {"p50": 20, "p95": 29, "missing": 0}
    assert result["baseline"]["orchestration_ratio"]["p50"] == .1
    assert result["candidate"]["wall_s"]["p95"] == 31
    assert result["ci_95"]["wall_s_p95"] == [2, 2]
    assert result["ci_95"]["paired_wall_s_p95"] == [2, 2]
    assert result["ci_95"]["end_to_end_kpi"] == [-70, -10]
    assert result["ci_95"]["end_to_end_kpi_remaining_ratio"] == [.3, .9]
    assert result["comparisons"]["agent_only_kpi"]["savings_rate"] == pytest.approx(.4)
    assert result["verdict"] == "benefit_proven"
    assert bench.summarize_paired_experiment(pairs, target_remaining_ratio=.7)["verdict"] == "inconclusive"
    for remaining in (.7, .3):
        for pair in pairs:
            pair["candidate"]["attempts"][0]["agent_tokens"] = int(100 * remaining)
        result = summarize()
        assert result["comparisons"]["end_to_end_kpi"] == {
            "remaining_ratio": remaining, "savings_rate": pytest.approx(1 - remaining)}


def test_pairing_preserves_task_identity_for_timing_and_resampling():
    pairs = [_pair("a", _trial(_pass("a"), wall=3), _trial(_pass("a"), wall=23)),
             _pair("b", _trial(_pass("b"), wall=23), _trial(_pass("b"), wall=3))]
    r = bench.summarize_paired_experiment(pairs)
    assert r["baseline"]["wall_s"] == r["candidate"]["wall_s"]
    assert r["paired_quantiles"]["paired_wall_s_p95"] == pytest.approx(18)
    assert r["ci_95"]["paired_wall_s_p95"] == [-20, 20]


def test_missing_host_or_worker_usage_and_quality_regression_block_verdict():
    pairs = [_pair(u, _trial(_pass(u)), _trial(_pass(u, 20, 2))) for u in ("a", "b")]
    partial = copy.deepcopy(pairs)
    del partial[0]["candidate"]["attempts"][0]["host_tokens"]
    r = bench.summarize_paired_experiment(partial, target_kpi="agent_only_kpi")
    assert r["candidate"]["end_to_end_total_tokens"] == 42   # known lower bound
    assert r["candidate"]["agent_only_kpi"] == 20 and r["candidate"]["host_calls_missing"] == 1
    assert not r["candidate"]["end_to_end_determinable"] and r["candidate"]["end_to_end_kpi"] is None
    assert r["comparisons"]["end_to_end_kpi"]["savings_rate"] is None and r["verdict"] == "inconclusive"
    partial[1]["candidate"]["attempts"][0]["rounds_missing_usage"] = 2
    r = bench.summarize_paired_experiment(partial)
    assert r["candidate"]["rounds_missing_usage"] == 2 and r["candidate"]["agent_only_kpi"] is None
    pairs[0]["candidate"]["quality_regressed"] = True
    assert bench.summarize_paired_experiment(pairs)["verdict"] == "quality_regressed"
    del pairs[0]["candidate"]["quality_regressed"]
    pairs[1]["candidate"]["attempts"][0]["applied_target"] = "different"
    r = bench.summarize_paired_experiment(pairs)
    assert r["candidate"]["success_rate"] == .5 and r["verdict"] == "quality_regressed"
    assert r["ci_95"]["end_to_end_kpi"] is None   # Some resamples contain only failed candidate units.


def test_interleaved_schedule_equivalent_warmup_and_driver_failure(tmp_path, inputs):
    tasks = [{"pair_id": f"p{i}", "delivery_unit_id": f"u{i}", "kind": "code",
              "stratum": "warm" if i % 2 else "cold"} for i in range(4)]
    warm = [sys.executable, "-c", "from pathlib import Path; Path('warm').touch()"]
    driver = [sys.executable, "-c", """
import json, sys
from pathlib import Path
t = json.load(sys.stdin)
print(json.dumps(dict(warm=Path("warm").exists(), attempts=[dict(delivery_unit_id=t["delivery_unit_id"],
    agent_tokens=7, host_tokens=0)])))
sys.exit(2 if t["pair_id"] == "p1" else 0)
"""]
    def run(name):
        return bench.run_paired_experiment(tmp_path / name, *inputs, tasks, baseline_command=driver,
                                          candidate_command=driver, warmup_command=warm, seed=7, bootstrap_samples=20)
    first, second = run("one"), run("two")
    orders = [(p["pair_id"], p["order"]) for p in first["trials"]]
    assert orders == [(p["pair_id"], p["order"]) for p in second["trials"]]
    assert len({tuple(order) for _, order in orders}) == 2
    for p in first["trials"]:
        for arm in ("baseline", "candidate"):
            assert p[arm]["warm"] is (p["stratum"] == "warm")
    assert first["baseline"]["agent_only_total_tokens"] == 28
    assert first["candidate"]["errors"]["driver_exit_2"] == 1
    assert not first["complete"] and first["verdict"] == "inconclusive"


def test_paired_bench_entry_returns_offline_control(tmp_path_factory, monkeypatch):
    # Leave room for the production SQLite apply-lock filename on Windows.
    tmp_path = tmp_path_factory.mktemp("f16")
    monkeypatch.setenv("OH_BROS_DATA_DIR", os.fspath(tmp_path))
    code, group = bench.run_bench(suite="paired")
    control = group["suites"]["paired"]
    assert code == 0, [control["trials"][0][arm] for arm in ("baseline", "candidate")]
    assert control["provenance"] == "offline_negative_control" and control["verdict"] == "inconclusive"
    assert not list((tmp_path / "_bench_tmp").iterdir())
