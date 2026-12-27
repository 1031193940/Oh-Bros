"""M3 Wave 2C: MCP convergence breaker, finding adjudications, Delta re-review, shards, native policy."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import mcp_server as mcp
from oh_bros.contracts import AccessMode, AgentRecord, DecisionKind, ModelOption, RiskLevel, TaskBrief, TaskRole
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review as blind
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import compute_review_policy_digest, load_project_contract


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=M3 Spec", "-c", "user.email=spec@example.test", *args],
        cwd=cwd, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return result.stdout.strip()


def _init_repo(repo: Path) -> str:
    repo.mkdir(exist_ok=True)
    _git(repo, "init")
    _git(repo, "config", "core.autocrlf", "false")
    (repo / "value.py").write_text("x = 1\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "none"},
                    "verification": {"baseline_required": False, "require_checks": "none"}}),
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    return _git(repo, "rev-parse", "HEAD")


def _commit(repo: Path, files: dict[str, str]) -> str:
    for name, content in files.items():
        (repo / name).write_text(content, encoding="utf-8")
        _git(repo, "add", name)
    _git(repo, "commit", "-m", "change")
    return _git(repo, "rev-parse", "HEAD")


def _db() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _sql(db_path: Path, statement: str, params: tuple[Any, ...] = ()) -> None:
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(statement, params)


def _agent(aid: str, family: str) -> AgentRecord:
    return AgentRecord(
        agent_id=aid, display_name=aid, vendor=family, family=family, executor="cli",
        selected_binary=sys.executable, health="L3", capabilities=["code_read", "code_write"],
        model_options=[ModelOption(slug=family, family=family, tier="flagship",
                                   credential="verified", efforts=["high", "xhigh"])],
    )


@pytest.fixture(autouse=True)
def _clean_caches():
    mcp._clear_prepare_caches()
    mcp._invalidate_quick_discovery_cache()
    yield
    mcp._clear_prepare_caches()
    mcp._invalidate_quick_discovery_cache()


@pytest.fixture
def paths():
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


@pytest.fixture(autouse=True)
def _pin_legacy_v1_review_plan(paths):
    """Keep M3 Wave 2C legacy v1 tests pinned to review_plan_v2=false without affecting P1-C."""
    (paths.config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8"
    )


@pytest.fixture
def project(tmp_path, paths, monkeypatch):
    del paths
    repo = tmp_path / "project"
    _init_repo(repo)
    agents = [_agent("writer-a", "openai"), _agent("reviewer-b", "deepseek"), _agent("reviewer-c", "google")]
    ledger = _db()
    for agent in agents:
        ledger.save_agent_record(agent)
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    return repo


def _prepare_row(ledger: Ledger, run_id: str, root: Path, request_id: str, brief: TaskBrief, *,
                 agent_id: str = "writer-a", family: str = "openai",
                 base_commit: str | None = None) -> dict[str, Any]:
    row, _ = ledger.prepare_task(run_id=run_id, request_id=request_id, project_root=str(root),
                                 brief=brief, agent_id=agent_id, family=family, model=None,
                                 effort=None, base_commit=base_commit)
    return row


def _seed_integration(ledger: Ledger, repo: Path, run_id: str, *, risk: str = "medium") -> tuple[str, str]:
    head = _git(repo, "rev-parse", "HEAD")
    ledger.ensure_run(run_id, str(repo), base_commit=head)
    ledger.set_run_integration_info(run_id, worktree=str(repo))
    brief = TaskBrief(goal="edit source", access=AccessMode.WRITE, write_scope=["value.py"],
                      risk=RiskLevel(risk))
    row = _prepare_row(ledger, run_id, repo, "impl", brief, base_commit=head)
    result = {"claimed": {"status": "done", "findings": []},
              "observed": {"diff_files": ["value.py"], "added_lines": 3, "file_additions": {"value.py": 3}}}
    _sql(ledger.db_path, "UPDATE tasks SET integrated=1, state='accepted', result_json=? WHERE task_id=?",
         (json.dumps(result), str(row["task_id"])))
    return head, str(row["task_id"])


def _seed_review(ledger: Ledger, repo: Path, run_id: str, request_id: str, *, state_id: str | None = None,
                 findings: list[dict[str, Any]] | None = None, pack: Path | None = None,
                 base_commit: str | None = None, review_verdict: str | None = "pass",
                 review_coverage_ok: bool | None = True) -> str:
    brief = TaskBrief(goal="review integration", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
                      review_target="integration", upstream_refs=[str(pack)] if pack is not None else [])
    row = _prepare_row(ledger, run_id, repo, request_id, brief, agent_id="reviewer-c",
                       family="google", base_commit=base_commit)
    observed: dict[str, Any] = {"review_target": "integration"}
    if state_id:
        observed["integration_state_id"] = state_id
    if review_verdict is not None:
        observed["review_verdict"] = review_verdict
    if review_coverage_ok is not None:
        observed["review_coverage_ok"] = review_coverage_ok
    result = {"claimed": {"status": "done", "findings": findings or []}, "observed": observed}
    _sql(ledger.db_path, "UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
         (json.dumps(result), str(row["task_id"])))
    return str(row["task_id"])


def test_repair_growth_advisory_spans_tasks_and_rounds(project):
    ledger = _db()
    run_id = "repair-growth"
    head, _ = _seed_integration(ledger, project, run_id)

    def accept(path, added, removed=0):
        brief = TaskBrief(goal="repair", access=AccessMode.WRITE, write_scope=[path])
        task = _prepare_row(ledger, run_id, project, path, brief, base_commit=head)
        result = {"attempt": 1, "observed": {"added_lines": added, "removed_lines": removed}}
        _sql(ledger.db_path, "UPDATE tasks SET state='succeeded', attempt=1, result_json=? WHERE task_id=?",
             (json.dumps(result), task["task_id"]))
        ledger.record_decision(run_id=run_id, task_id=task["task_id"], expected_revision=task["revision"],
                               decision=DecisionKind.ACCEPT)

    _seed_review(ledger, project, run_id, "r1", review_verdict="fail")
    accept("source.py", 350, 50)
    _seed_review(ledger, project, run_id, "r2", review_verdict="fail")
    accept("tests/test_source.py", 200)
    assert json.loads(mcp.oh_bros_status(run_id)).get("review_convergence", {}).get("trigger") != "simplify"
    accept("more.py", 1)
    advice = json.loads(mcp.oh_bros_status(run_id))["review_convergence"]
    assert advice["trigger"] == "simplify" and not advice["should_halt"]
    assert "501" in advice["reason"]
    assert json.loads(mcp.oh_bros_status(run_id, view="focus"))["review_convergence"] == advice
    accept("simplify.py", 0, 10)
    assert json.loads(mcp.oh_bros_status(run_id)).get("review_convergence", {}).get("trigger") != "simplify"


def _gate(state_id: str) -> dict[str, Any]:
    return {"active_failures": [], "verification_deferred": False, "proof_ok": True,
            "state_id": state_id, "effective_checks": []}


def _prepare(project: Path, run_id: str, request_id: str, **kwargs: Any) -> dict[str, Any]:
    options = {"role": "verify_review", "access": "read_only", "review_target": "integration"}
    options.update(kwargs)
    return json.loads(mcp.oh_bros_prepare(run_id, request_id, str(project), "review integration", **options))


def _fake_pack(tmp_path: Path, *, truncated: bool = False) -> SimpleNamespace:
    pack_path = tmp_path / "blind-pack.md"
    pack_path.write_text("# Blind Review Pack\nreview_target: integration\n", encoding="utf-8")
    return SimpleNamespace(pack_path=pack_path, implementer_families=["openai"], truncated=truncated,
                           target_diff_files=["src/a.py", "src/b.py", "src/omitted.py"],
                           omitted_files=["src/omitted.py"], p0_p1_omitted_files=["src/omitted.py"])


def _write_pack(path: Path, fields: dict[str, str]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# Blind Review Pack", *(f"{key}: {value}" for key, value in fields.items()), "", "# Body"]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


@pytest.mark.parametrize(("risk", "rounds", "limit", "trigger"),
                         [("medium", 5, 5, "round_cap_low_medium"),
                          ("high", 8, 8, "round_cap_high_critical"),
                          ("critical", 8, 8, "round_cap_high_critical")])
def test_convergence_round_cap_blocks_prepare(project, monkeypatch, risk, rounds, limit, trigger):
    ledger = _db()
    run_id = f"m3s2c-conv-{risk}"
    _seed_integration(ledger, project, run_id, risk=risk)
    for index in range(rounds):
        _seed_review(ledger, project, run_id, f"review-{index}")
    head = _git(project, "rev-parse", "HEAD")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    reply = _prepare(project, run_id, "blocked-review")
    assert reply["ok"] is False, reply
    assert reply["error"] == "review_convergence_needs_decision"
    assert reply["convergence"]["trigger"] == trigger
    assert reply["convergence"]["round_count"] == rounds
    assert reply["convergence"]["round_limit"] == limit


def test_convergence_override_and_status_projection(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-conv-override"
    head, _ = _seed_integration(ledger, project, run_id)
    for index in range(5):
        _seed_review(ledger, project, run_id, f"review-{index}")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda run_id, **kwargs: _fake_pack(tmp_path))
    reply = _prepare(project, run_id, "override-review", override_reason="explicit extra round")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "full"
    assert reply["family"] in {"deepseek", "google"} and reply["tier"] == "flagship"
    assert reply["effort"] in {"high", "xhigh"}
    stored = TaskBrief.model_validate_json(ledger.get_task(reply["task_id"])["brief_json"])
    assert stored.override_reason == "explicit extra round"
    replay = _prepare(project, run_id, "override-review", override_reason="explicit extra round")
    assert replay["task_id"] == reply["task_id"]
    raw_status = mcp.oh_bros_status(run_id)
    assert len(raw_status.encode("utf-8")) <= mcp.MCP_MAX_BYTES
    status = json.loads(raw_status)
    assert status["review_convergence"] == {"should_halt": True, "trigger": "round_cap_low_medium",
                                            "round_count": 5, "round_limit": 5, "oscillating_files": []}


@pytest.mark.parametrize("pin", ["strict", "prefer"])
def test_extra_round_cannot_authorize_the_writer_as_reviewer(project, monkeypatch, tmp_path, pin):
    ledger = _db()
    run_id = "review-override-pin"
    head, _ = _seed_integration(ledger, project, run_id)
    for index in range(5):
        _seed_review(ledger, project, run_id, f"prior-{index}")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda *args, **kwargs: _fake_pack(tmp_path))
    before = len(ledger.list_tasks(run_id))
    reply = _prepare(project, run_id, "retry", agent="writer-a", pin_mode=pin, override_reason="extra round")
    if pin == "strict":
        assert not reply["ok"] and "excluded family" in str(reply), reply
        assert len(ledger.list_tasks(run_id)) == before
    else:
        assert reply["ok"] and reply["family"] in {"deepseek", "google"}, reply


@pytest.mark.parametrize("family,tier,efforts", [
    ("openai", "flagship", ["high"]),
    ("unknown", "flagship", ["high"]),
    ("google", "workhorse", ["high"]),
    ("google", "flagship", ["medium"]),
])
def test_extra_round_cannot_lower_review_requirements(paths, family, tier, efforts):
    reviewer = _agent("pinned", family)
    reviewer.model_options = [ModelOption(slug="pinned", family=family, tier=tier,
                                          credential="verified", efforts=efforts)]
    brief = TaskBrief(goal="extra round", role="verify_review", access="read_only", review_target="integration",
                      override_reason="further review", allow_tier_downgrade=True,
                      agent="pinned", exclude_families=["openai"])
    router = Router(_db(), paths=paths)
    assert router.route(brief, [reviewer]).selected_agent is None
    assert brief.override_reason == "further review" and brief.allow_tier_downgrade
    fallback = brief.model_copy(update={"pin_mode": "prefer"})
    decision = router.route(fallback, [reviewer, _agent("independent", "deepseek")])
    assert decision.selected_agent and decision.selected_agent.agent_id == "independent"
    assert decision.review_independence == "independent"


def test_invalid_review_mode_is_rejected(project):
    reply = _prepare(project, "m3s2c-bad-mode", "review", review_mode="sideways")
    assert reply["ok"] is False
    assert "review_mode" in reply["error"]


@pytest.mark.parametrize("options", [{"review_paths": ["value.py"]}, {"review_target": "workspace_diff"}])
def test_forced_delta_never_dispatches_a_shard_or_workspace_review(project, paths, monkeypatch, options):
    run_id = "forced-delta"
    ledger, _ = _delta_run(project, paths, run_id, review_verdict="fail")
    tip = _commit(project, {"value.py": "x = 12\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{tip}"))
    before = ledger.list_tasks(run_id)
    reply = _prepare(project, run_id, "forced", review_mode="delta", **options)
    assert reply.get("error") == "delta_rereview_ineligible"
    assert ledger.list_tasks(run_id) == before
    assert _prepare(project, run_id, "auto", review_mode="auto", **options)["review_pack_mode"] == "full"


def test_decide_persists_adjudications_and_rejects_malformed(project):
    ledger = _db()
    run_id = "m3s2c-adjudications"
    ledger.ensure_run(run_id, str(project))
    first = _prepare_row(ledger, run_id, project, "cancel-a", TaskBrief(goal="cancel", access=AccessMode.READ_ONLY))
    items = [{"finding_key": "review.finding.alpha", "disposition": "accepted_risk",
              "rationale": "documented local-only deployment", "severity": "high", "decided_by": "maintainer"},
             {"finding_key": "review.finding.beta", "disposition": "deferred",
              "rationale": "moved to the next milestone"}]
    reply = json.loads(mcp.oh_bros_decide(run_id, str(first["task_id"]), int(first["revision"]), "cancel",
                                          override_reason="adjudication spec", adjudicate_findings=items))
    assert reply["ok"] is True, reply
    assert reply["adjudications_recorded"] == 2
    rows = ledger.list_finding_adjudications(run_id)
    assert [row["finding_key"] for row in rows] == ["review.finding.alpha", "review.finding.beta"]
    assert rows[0]["decided_by"] == "maintainer" and rows[1]["severity"] == "medium"

    second = _prepare_row(ledger, run_id, project, "cancel-b", TaskBrief(goal="cancel", access=AccessMode.READ_ONLY))
    for malformed in (
        [{"finding_key": "x", "disposition": "ignored", "rationale": "why"}],
        [{"finding_key": "x", "disposition": "deferred", "rationale": "  "}],
    ):
        bad = json.loads(mcp.oh_bros_decide(run_id, str(second["task_id"]), int(second["revision"]),
                                            "cancel", adjudicate_findings=malformed))
        assert bad["ok"] is False and bad["error"] == "invalid_finding_adjudication"
    assert ledger.get_task(str(second["task_id"]))["state"] == "prepared"  # type: ignore[index]
    assert len(ledger.list_finding_adjudications(run_id)) == 2


def _prior_pack(paths, run_id: str, repo: Path, state_id: str, brief: TaskBrief, file: str,
                *, name: str = "blind-prior.md", truncated: bool = False,
                p0_p1_omitted_files: list[str] | None = None) -> Path:
    spec = blind.compute_spec_digest([brief])
    contract = load_project_contract(repo)
    contract_sha = blind.compute_contract_sha256(repo) or "none"
    policy = compute_review_policy_digest(contract, [])
    fields = {
        "review_target": "integration", "diff_sha256": "prior-diff-sha", "spec_digest": spec,
        "contract_spec_digest": blind._contract_spec_digest(spec, contract_sha, policy),
        "integration_state_id": state_id, "truncated": json.dumps(truncated), "omitted_files": "[]",
        "target_diff_files": json.dumps([file]),
        "p0_p1_omitted_files": json.dumps(p0_p1_omitted_files or []),
        "contract_sha256": contract_sha, "review_policy_digest": policy,
    }
    return _write_pack(paths.runs_dir / run_id / "reviews" / name, fields)


def _delta_run(project: Path, paths, run_id: str, *, review_verdict: str = "pass",
               review_coverage_ok: bool | None = True, truncated: bool = False,
               p0_p1_omitted_files: list[str] | None = None):
    ledger = _db()
    head, _task_id = _seed_integration(ledger, project, run_id)
    row = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    pack = _prior_pack(paths, run_id, project, f"git:{head}",
                       TaskBrief.model_validate_json(row["brief_json"]), "value.py",
                       truncated=truncated, p0_p1_omitted_files=p0_p1_omitted_files)
    _seed_review(ledger, project, run_id, "prior-review", state_id=f"git:{head}", pack=pack,
                 base_commit=head, review_verdict=review_verdict,
                 review_coverage_ok=review_coverage_ok)
    return ledger, head


def test_prepare_uses_delta_pack_when_eligible(project, paths, monkeypatch):
    run_id = "m3s2c-delta-eligible"
    ledger, _head = _delta_run(project, paths, run_id)
    assert ledger
    new_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    reply = _prepare(project, run_id, "delta-review", review_mode="auto")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "delta" and "blind-delta-" in reply["blind_review_pack"]
    header = Path(reply["blind_review_pack"]).read_text(encoding="utf-8")
    for key in ("contract_spec_digest:", "review_policy_digest:", "contract_sha256:"):
        assert key in header


@pytest.mark.parametrize("change", ["repair", "original", "risk", "scope", "intent"])
def test_repair_evidence_preserves_baseline_and_live_binding(project, paths, monkeypatch, change):
    run_id = "repair-" + change
    ledger, head = _delta_run(project, paths, run_id, review_verdict="fail")
    baseline = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    if change == "original":
        _sql(ledger.db_path, """UPDATE tasks SET brief_json=json_set(brief_json, '$.frozen_paths',
             json_array('config')) WHERE task_id=?""", (baseline["task_id"],))
    if change == "intent":
        _sql(ledger.db_path, "UPDATE runs SET intent_revision=1 WHERE run_id=?", (run_id,))
    repair = TaskBrief(goal="repair", access=AccessMode.WRITE,
                       risk=RiskLevel.HIGH if change == "risk" else RiskLevel.MEDIUM,
                       write_scope=["other.py" if change == "scope" else "value.py"],
                       acceptance_criteria=[{"id": "R1", "text": "Check repaired value"}])
    row = _prepare_row(ledger, run_id, project, "fix", repair, base_commit=head)
    _sql(ledger.db_path, "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?", (row["task_id"],))
    tip = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{tip}"))
    if change != "repair":
        assert _prepare(project, run_id, "forced", review_mode="delta")["error"] == "delta_rereview_ineligible"
    reply = _prepare(project, run_id, "auto", review_mode="auto")
    assert reply["ok"], reply
    if change != "repair":
        assert reply["review_pack_mode"] == "full"
        return
    assert reply["review_pack_mode"] == "delta", reply
    pack = Path(reply["blind_review_pack"])
    meta = blind.parse_blind_review_pack_metadata(pack)
    assert meta["integration_state_id"] == f"git:{tip}"
    assert meta["spec_digest"] == blind.compute_spec_digest([TaskBrief.model_validate_json(baseline["brief_json"]), repair])
    assert "Check repaired value" in pack.read_text("utf8")


def test_latest_full_round_can_anchor_one_delta_then_requires_full(project, paths, monkeypatch):
    run_id = "repeated-full"
    ledger, _ = _delta_run(project, paths, run_id)
    baseline = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    head = _commit(project, {"value.py": "x = 2\n"})
    pack = _prior_pack(paths, run_id, project, f"git:{head}", TaskBrief.model_validate_json(baseline["brief_json"]),
                       "value.py", name="blind-second.md")
    _seed_review(ledger, project, run_id, "second", state_id=f"git:{head}", pack=pack, review_verdict="fail",
                 findings=[{"severity": "high", "location": "value.py:1", "detail": "wrong value"}])
    tip = _commit(project, {"value.py": "x = 3\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{tip}"))
    reply = _prepare(project, run_id, "delta", review_mode="auto")
    assert reply["review_pack_mode"] == "delta", reply
    delta = Path(reply["blind_review_pack"])
    assert "wrong value" in delta.read_text("utf8")
    _seed_review(ledger, project, run_id, "delta-pass", state_id=f"git:{tip}", pack=delta)
    assert _prepare(project, run_id, "final", review_mode="auto")["review_pack_mode"] == "full"
    assert _prepare(project, run_id, "again", review_mode="delta")["error"] == "delta_rereview_ineligible"


def test_explicit_delta_errors_when_delta_loc_exceeds_limit(project, paths, monkeypatch):
    run_id = "m3s2c-delta-loc"
    _delta_run(project, paths, run_id)
    new_head = _commit(project, {"value.py": "x = 1\n" + "".join(f"v{i} = {i}\n" for i in range(70))})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    explicit = _prepare(project, run_id, "delta-explicit", review_mode="delta")
    assert explicit["ok"] is False and explicit["error"] == "delta_rereview_ineligible"
    assert "delta_loc" in explicit["detail"]
    auto = _prepare(project, run_id, "delta-auto", review_mode="auto")
    assert auto["ok"] is True, auto
    assert auto["review_pack_mode"] == "full" and "delta_loc" in auto["delta_escalation_reason"]


def test_large_repair_focuses_full_pack_without_losing_diff(project, paths, monkeypatch):
    run_id = "large-repair"
    ledger, head = _delta_run(project, paths, run_id, review_verdict="fail")
    pack = paths.runs_dir / run_id / "reviews" / "blind-prior.md"
    _seed_review(ledger, project, run_id, "peer", state_id=f"git:{head}", pack=pack, review_verdict="fail",
                 findings=[{"severity": "high", "location": "value.py:1", "detail": "wrong value"}])
    tip = _commit(project, {"value.py": "x = 2\n" + "".join(f"v{i} = {i}\n" for i in range(70))})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{tip}"))
    reply = _prepare(project, run_id, "large", review_mode="auto")
    assert reply["review_pack_mode"] == "full"
    full = _prepare(project, run_id, "explicit", review_mode="full")
    focused = Path(reply["blind_review_pack"]).read_text("utf8")
    assert "wrong value" in focused and "+v69 = 69" in focused
    assert "## Self-Contained Review Context" not in focused
    auto_meta = blind.parse_blind_review_pack_metadata(Path(reply["blind_review_pack"]))
    full_meta = blind.parse_blind_review_pack_metadata(Path(full["blind_review_pack"]))
    for key in ("diff_sha256", "spec_digest", "contract_spec_digest", "integration_state_id", "target_diff_files"):
        assert auto_meta[key] == full_meta[key]


def test_delta_escalates_on_high_ast_trigger(project, paths, monkeypatch):
    run_id = "m3s2c-delta-ast"
    _delta_run(project, paths, run_id)
    new_head = _commit(project, {"value.py": "x = 1\nimport re\npat = re.compile('x')\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    reply = _prepare(project, run_id, "delta-ast", review_mode="auto")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "full" and "A2" in reply["delta_escalation_reason"]


def test_delta_escalates_on_contract_spec_digest_drift(project, paths, monkeypatch):
    run_id = "m3s2c-delta-contract"
    _delta_run(project, paths, run_id)
    new_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    (project / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "none"},
                    "verification": {"baseline_required": False, "require_checks": "none"},
                    "review": {"threat_model": "shared_host"}}),
        encoding="utf-8",
    )
    mcp._clear_prepare_caches()
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    reply = _prepare(project, run_id, "delta-contract", review_mode="auto")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "full" and "spec digest changed" in reply["delta_escalation_reason"]


def test_delta_ast_check_reads_isolated_integration_worktree(project, paths, monkeypatch):
    """A7/A1/A3 AST checks must see the integration branch post-image, not the main workspace."""
    run_id = "m3s2c-delta-isolated-root"
    ledger, _head = _delta_run(project, paths, run_id)
    new_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    isolated = project.parent / "integration-worktree"
    _git(project, "worktree", "add", "--detach", str(isolated), new_head)
    ledger.set_run_integration_info(run_id, worktree=str(isolated))
    captured: dict[str, Any] = {}

    def fake_check(**kwargs: Any) -> SimpleNamespace:
        captured.update(kwargs)
        return SimpleNamespace(eligible=False, escalation_reason="captured for root assertion")

    monkeypatch.setattr(mcp, "check_delta_rereview_eligibility", fake_check)
    pack, reason = mcp._build_eligible_delta_pack(
        run_id, ledger, paths, load_project_contract(project), project,
        ledger.get_run(run_id), f"git:{new_head}",
    )
    assert pack is None
    assert reason == "captured for root assertion"
    assert captured["project_root"] == isolated


def test_prior_full_review_rejects_unverified_and_unions_multi_reviewer_findings(project, paths):
    run_id = "m3s2c-prior-union"
    ledger = _db()
    head, _ = _seed_integration(ledger, project, run_id)
    integrated = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    brief = TaskBrief.model_validate_json(integrated["brief_json"])
    state = f"git:{head}"
    pack_a = _prior_pack(paths, run_id, project, state, brief, "value.py",
                         name="blind-prior-a.md")
    pack_b = _prior_pack(paths, run_id, project, state, brief, "tests/test_value.py",
                         name="blind-prior-b.md")
    valid_a = {"severity": "high", "location": "value.py:1", "detail": "valid finding A"}
    valid_b = {"severity": "medium", "location": "tests/test_value.py:2", "detail": "valid finding B"}
    _seed_review(
        ledger, project, run_id, "unverified", state_id=state, pack=pack_a,
        findings=[{"severity": "high", "location": "value.py:1", "detail": "unverified finding"}],
        review_verdict="unverified",
    )
    _seed_review(
        ledger, project, run_id, "uncovered", state_id=state, pack=pack_a,
        findings=[{"severity": "high", "location": "value.py:1", "detail": "uncovered finding"}],
        review_coverage_ok=False,
    )
    _seed_review(ledger, project, run_id, "good-a", state_id=state, pack=pack_a,
                 findings=[valid_a], base_commit=head)
    _seed_review(ledger, project, run_id, "good-b", state_id=state, pack=pack_b,
                 findings=[valid_b], base_commit=head)

    prior = mcp._prior_full_integration_review(run_id, ledger, paths)
    assert prior is not None
    assert prior["state_id"] == state
    assert prior["prev_files"] == ["value.py", "tests/test_value.py"]
    assert len(prior["findings"]) == 2
    assert any("valid finding A" in item for item in prior["findings"])
    assert any("valid finding B" in item for item in prior["findings"])
    assert not any("unverified finding" in item or "uncovered finding" in item
                   for item in prior["findings"])
    assert prior["meta"]["spec_digest"]
    assert prior["meta"]["contract_spec_digest"]


@pytest.mark.parametrize(
    ("review_verdict", "review_coverage_ok", "truncated", "p0_p1_omitted_files", "expect_delta"),
    [
        ("fail", True, True, ["value.py"], False),
        ("fail", None, True, ["value.py"], False),
        ("fail", True, False, [], True),
        ("fail", True, True, [], True),
        ("pass", True, True, ["value.py"], True),
    ],
    ids=["truncated-fail-covered", "truncated-fail-coverage-unknown",
         "untruncated-fail", "truncated-fail-no-p0-p1", "truncated-pass-covered"],
)
def test_truncated_prior_full_review_requires_covered_pass(
    project, paths, monkeypatch, tmp_path, review_verdict, review_coverage_ok,
    truncated, p0_p1_omitted_files, expect_delta,
):
    """A truncated full pack may only seed Delta re-review from a covered pass."""
    run_id = (f"m3s2c-prior-trunc-{review_verdict}-{int(truncated)}-"
              f"{len(p0_p1_omitted_files)}-{int(review_coverage_ok is True)}")
    ledger, _head = _delta_run(
        project, paths, run_id, review_verdict=review_verdict,
        review_coverage_ok=review_coverage_ok, truncated=truncated,
        p0_p1_omitted_files=p0_p1_omitted_files,
    )
    new_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda run_id, **kwargs: _fake_pack(tmp_path))

    prior = mcp._prior_full_integration_review(run_id, ledger, paths)
    assert (prior is not None) is expect_delta

    auto = _prepare(project, run_id, "prior-truncated-auto", review_mode="auto")
    assert auto["ok"] is True, auto
    assert auto["review_pack_mode"] == ("delta" if expect_delta else "full")

    delta = _prepare(project, run_id, "prior-truncated-delta", review_mode="delta")
    if expect_delta:
        assert delta["ok"] is True, delta
        assert delta["review_pack_mode"] == "delta"
    else:
        assert delta["ok"] is False, delta
        assert delta["error"] == "delta_rereview_ineligible"


def _seed_multi_reviewer_round(
    ledger: Ledger, paths, run_id: str, repo: Path, *, state_id: str, brief: TaskBrief,
    order: list[str], pack_name: str, truncated: bool = True,
    p0_p1_omitted_files: list[str] | None = None,
) -> None:
    pack = _prior_pack(paths, run_id, repo, state_id, brief, "value.py", name=pack_name,
                       truncated=truncated, p0_p1_omitted_files=p0_p1_omitted_files)
    for index, verdict in enumerate(order):
        findings = [] if verdict == "pass" else [
            {"severity": "high", "location": "value.py:1", "detail": "blocking finding"}
        ]
        _seed_review(ledger, repo, run_id, f"{pack_name}-{index}", state_id=state_id, pack=pack,
                     base_commit=state_id.removeprefix("git:"), review_verdict=verdict,
                     review_coverage_ok=True, findings=findings)


@pytest.mark.parametrize("order", [["pass", "fail"], ["fail", "pass"]],
                         ids=["pass-then-fail", "fail-then-pass"])
def test_multi_reviewer_truncated_round_fails_closed(project, paths, monkeypatch, tmp_path, order):
    """A failing peer on a truncated pack must fail the whole round, regardless of order."""
    run_id = "m3s2c-multi-trunc-" + "-".join(order)
    ledger = _db()
    head, _ = _seed_integration(ledger, project, run_id)
    integrated = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    brief = TaskBrief.model_validate_json(integrated["brief_json"])
    _seed_multi_reviewer_round(ledger, paths, run_id, project, state_id=f"git:{head}",
                               brief=brief, order=order, pack_name="blind-multi.md",
                               p0_p1_omitted_files=["value.py"])
    assert mcp._prior_full_integration_review(run_id, ledger, paths) is None

    new_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{new_head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda run_id, **kwargs: _fake_pack(tmp_path))
    auto = _prepare(project, run_id, "multi-trunc-auto", review_mode="auto")
    assert auto["ok"] is True, auto
    assert auto["review_pack_mode"] == "full"
    delta = _prepare(project, run_id, "multi-trunc-delta", review_mode="delta")
    assert delta["ok"] is False, delta
    assert delta["error"] == "delta_rereview_ineligible"


def test_disqualified_truncated_round_does_not_fall_back_to_eligible_earlier_round(project, paths):
    run_id = "m3s2c-multi-trunc-fallback"
    ledger = _db()
    head, _ = _seed_integration(ledger, project, run_id)
    integrated = next(task for task in ledger.list_tasks(run_id) if task.get("integrated"))
    brief = TaskBrief.model_validate_json(integrated["brief_json"])
    _seed_multi_reviewer_round(ledger, paths, run_id, project, state_id=f"git:{head}", brief=brief,
                               order=["pass"], pack_name="blind-round1.md", truncated=False,
                               p0_p1_omitted_files=[])
    assert mcp._prior_full_integration_review(run_id, ledger, paths) is not None
    second_head = _commit(project, {"value.py": "x = 1\ny = 2\n"})
    _seed_multi_reviewer_round(ledger, paths, run_id, project, state_id=f"git:{second_head}",
                               brief=brief, order=["pass", "fail"], pack_name="blind-round2.md",
                               p0_p1_omitted_files=["value.py"])
    assert mcp._prior_full_integration_review(run_id, ledger, paths) is None


# (d) truncated review shard guidance.


def test_truncated_review_receipt_surfaces_suggested_shards(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-shards"
    head, _ = _seed_integration(ledger, project, run_id)
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack",
                        lambda run_id, **kwargs: _fake_pack(tmp_path, truncated=True))
    reply = _prepare(project, run_id, "shard-review", review_mode="full")
    assert reply["ok"] is True, reply
    assert reply["suggested_shards"] and all(isinstance(shard, list) for shard in reply["suggested_shards"])


def test_truncated_pack_forwards_byte_sizes_and_rename_pairs(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-shard-bytes"
    head, _ = _seed_integration(ledger, project, run_id)
    pack = _fake_pack(tmp_path, truncated=True)
    pack.file_patch_bytes = {"src/a.py": 100, "src/b.py": 100, "src/omitted.py": 49_000}
    pack.renames = {"src/a.py": "src/b.py"}
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda run_id, **kwargs: pack)

    reply = _prepare(project, run_id, "shard-byte-review", review_mode="full")
    assert reply["ok"] is True, reply
    assert reply["oversized_single_files"] == ["src/omitted.py"]
    assert any({"src/a.py", "src/b.py"} <= set(shard) for shard in reply["suggested_shards"])


def test_same_state_second_reviewer_allowed_on_final_critical_round(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-same-state-reviewer"
    head, _ = _seed_integration(ledger, project, run_id, risk="critical")
    for index in range(7):
        _seed_review(ledger, project, run_id, f"critical-round-{index}",
                     state_id=f"git:{str(index) * 40}")
    _seed_review(ledger, project, run_id, "critical-final-first", state_id=f"git:{head}",
                 base_commit=head)
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack",
                        lambda run_id, **kwargs: _fake_pack(tmp_path))

    reply = _prepare(project, run_id, "critical-final-second", risk="critical",
                     exclude_families=["google"], review_mode="full")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "full"
    assert reply["family"] not in {"openai", "google"}
    assert reply["effort"] == "xhigh"

    negative_run = "m3s2c-same-state-reviewer-mismatch"
    negative_head, _ = _seed_integration(ledger, project, negative_run, risk="critical")
    for index in range(7):
        _seed_review(ledger, project, negative_run, f"neg-round-{index}",
                     state_id=f"git:{str(index) * 40}")
    _seed_review(ledger, project, negative_run, "neg-final", state_id=f"git:{'f' * 40}")
    monkeypatch.setattr(mcp, "_evaluate_release_gate",
                        lambda *args, **kwargs: _gate(f"git:{negative_head}"))
    negative = _prepare(project, negative_run, "critical-final-mismatch", risk="critical",
                        exclude_families=["google"], review_mode="full")
    assert negative["ok"] is False, negative
    assert negative["error"] == "review_convergence_needs_decision"
    assert negative["convergence"]["trigger"] == "round_cap_high_critical"
    assert negative["convergence"]["round_count"] == 8
    assert negative["convergence"]["round_limit"] == 8
    assert "8/8" in negative["detail"]


def test_observed_file_additions_parses_diff_artifact_per_file(tmp_path):
    artifact = tmp_path / "diff.patch"
    added_test_lines = "".join(f"+assert value == {index}\n" for index in range(150))
    artifact.write_text(
        "diff --git a/src/core.py b/src/core.py\n"
        "--- a/src/core.py\n"
        "+++ b/src/core.py\n"
        "@@ -0,0 +1 @@\n"
        "+VALUE = 1\n"
        "diff --git a/tests/test_foo.py b/tests/test_foo.py\n"
        "--- a/tests/test_foo.py\n"
        "+++ b/tests/test_foo.py\n"
        f"@@ -0,0 +1,{150} @@\n"
        f"{added_test_lines}",
        encoding="utf-8",
    )
    observed = {
        "diff_files": ["src/core.py", "tests/test_foo.py"],
        "added_lines": 151,
        "diff_artifact_ref": str(artifact),
    }
    assert mcp._observed_file_additions(observed) == {
        "src/core.py": 1,
        "tests/test_foo.py": 150,
    }
    assert mcp._observed_file_additions({
        "diff_files": ["src/core.py", "tests/test_foo.py"],
        "added_lines": 151,
    }) == {"src/core.py": 76, "tests/test_foo.py": 75}


def test_diff_artifact_additions_counts_hunk_line_that_looks_like_file_header(tmp_path):
    artifact = tmp_path / "diff-plusplus.patch"
    artifact.write_text(
        "diff --git a/src/core.py b/src/core.py\n"
        "--- a/src/core.py\n"
        "+++ b/src/core.py\n"
        "@@ -1,2 +1,3 @@\n"
        "+VALUE = 1\n"
        "+++ foo\n"
        "diff --git a/src/other.py b/src/other.py\n"
        "--- a/src/other.py\n"
        "+++ b/src/other.py\n"
        "@@ -0,0 +1 @@\n"
        "+OTHER = 2\n",
        encoding="utf-8",
    )
    assert mcp._diff_artifact_additions(artifact) == {"src/core.py": 2, "src/other.py": 1}


# (e) native review policy persistence.


def test_report_submit_persists_contract_and_policy_digest(project, paths):
    ledger = _db()
    run_id = "m3s2c-native-policy"
    head = _git(project, "rev-parse", "HEAD")
    ledger.ensure_run(run_id, str(project), base_commit=head)
    pack = _write_pack(paths.runs_dir / run_id / "reviews" / "blind-native.md", {
        "review_target": "integration", "diff_sha256": "diff-sha", "spec_digest": "spec-sha",
        "integration_state_id": "git:" + head, "truncated": "false", "omitted_files": "[]",
        "target_diff_files": "[]", "p0_p1_omitted_files": "[]",
        "contract_sha256": "contract-sha", "review_policy_digest": "policy-sha",
    })
    brief = TaskBrief(goal="native review", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
                      review_target="integration", upstream_refs=[str(pack)])
    row = _prepare_row(ledger, run_id, project, "native-review", brief,
                       agent_id="native:research", family="google", base_commit=head)
    reply = json.loads(mcp.oh_bros_report_submit(
        run_id, str(row["task_id"]), "## Summary\npass\n\nVerdict: pass\n", succeeded=True, lease_token=row["lease_token"]))
    assert reply["ok"] is True, reply
    submitted = json.loads(ledger.get_task(str(row["task_id"]))["result_json"])  # type: ignore[index]
    assert submitted["observed"]["contract_sha256"] == "contract-sha"
    assert submitted["observed"]["review_policy_digest"] == "policy-sha"


def test_high_three_clean_rounds_allows_round_four(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-high-three-clean"
    head, _ = _seed_integration(ledger, project, run_id, risk="high")
    for index in range(3):
        _seed_review(ledger, project, run_id, f"high-clean-{index}",
                     state_id=f"git:{str(index) * 40}")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda *args, **kwargs: _fake_pack(tmp_path))

    reply = _prepare(project, run_id, "high-clean-round-four", risk="high", review_mode="full")
    assert reply["ok"] is True, reply
    status = json.loads(mcp.oh_bros_status(run_id))
    assert status["review_convergence"]["trigger"] == "checkpoint"
    assert not status["review_convergence"]["should_halt"]
    assert reply["review_convergence"]["trigger"] == "checkpoint"
    convergence = mcp._evaluate_run_review_convergence(
        run_id, ledger, load_project_contract(project)
    )
    assert convergence.round_count == 3
    assert convergence.round_limit == 8
    assert convergence.trigger == "checkpoint"


@pytest.mark.parametrize(("risk", "rounds"), [("medium", 5), ("high", 8)])
def test_blank_override_reason_at_cap_still_blocks(project, monkeypatch, risk, rounds):
    ledger = _db()
    run_id = f"m3s2c-blank-override-{risk}"
    head, _ = _seed_integration(ledger, project, run_id, risk=risk)
    for index in range(rounds):
        _seed_review(ledger, project, run_id, f"blank-review-{index}")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    reply = _prepare(project, run_id, "blank-override", override_reason="   ")
    assert reply["ok"] is False, reply
    assert reply["error"] == "review_convergence_needs_decision"


def test_mcp_oscillation_before_cap_and_cap_precedence(project, monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m3s2c-oscillation-c4"
    head, first_write = _seed_integration(ledger, project, run_id, risk="critical")

    def ts(seq: int) -> str:
        return f"2030-01-01T00:00:{seq:02d}.000000+00:00"

    def stamp(task_id: str, seq: int) -> None:
        _sql(ledger.db_path, "UPDATE tasks SET created_at=?, updated_at=? WHERE task_id=?",
             (ts(seq), ts(seq), task_id))

    stamp(first_write, 0)
    first_review = _seed_review(ledger, project, run_id, "osc-review-0",
                                state_id=f"git:{'a' * 40}")
    stamp(first_review, 1)

    second_brief = TaskBrief(goal="edit source again", access=AccessMode.WRITE,
                             write_scope=["value.py"], risk=RiskLevel.CRITICAL)
    second_row = _prepare_row(ledger, run_id, project, "impl-2", second_brief, base_commit=head)
    second_result = {
        "claimed": {"status": "done", "findings": []},
        "observed": {"diff_files": ["value.py"], "added_lines": 8,
                     "file_additions": {"value.py": 8}},
    }
    _sql(ledger.db_path,
         "UPDATE tasks SET integrated=1, state='accepted', result_json=?, created_at=?, updated_at=? "
         "WHERE task_id=?",
         (json.dumps(second_result), ts(2), ts(2), str(second_row["task_id"])))

    seq = 2

    def add_review(request_id: str, state_id: str,
                   findings: list[dict[str, Any]] | None = None) -> str:
        nonlocal seq
        task_id = _seed_review(ledger, project, run_id, request_id, state_id=state_id,
                               findings=findings)
        seq += 1
        stamp(task_id, seq)
        return task_id

    high_finding = [{"severity": "high", "location": "value.py:1", "detail": "growth finding"}]
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{head}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", lambda *args, **kwargs: _fake_pack(tmp_path))

    add_review("osc-review-1", f"git:{'b' * 40}", high_finding)
    add_review("osc-review-2", f"git:{head}", high_finding)
    convergence3 = mcp._evaluate_run_review_convergence(
        run_id, ledger, load_project_contract(project)
    )
    assert convergence3.round_count == 3
    assert convergence3.trigger == "file_growth_oscillation"
    blocked3 = _prepare(project, run_id, "osc-attempt-r3", risk="critical",
                        exclude_families=["google"], review_mode="full")
    assert blocked3["ok"] is False, blocked3
    assert blocked3["error"] == "review_convergence_needs_decision"
    assert blocked3["convergence"]["trigger"] == "file_growth_oscillation"
    status = json.loads(mcp.oh_bros_status(run_id))
    assert status["review_convergence"]["trigger"] == "file_growth_oscillation"

    add_review("osc-review-3", f"git:{'c' * 40}", high_finding)
    add_review("osc-review-4", f"git:{'d' * 40}", high_finding)
    add_review("osc-review-5", f"git:{'e' * 40}", high_finding)
    round7_id = add_review("osc-review-6", f"git:{head}", high_finding)
    convergence7 = mcp._evaluate_run_review_convergence(
        run_id, ledger, load_project_contract(project)
    )
    assert convergence7.round_count == 7
    assert convergence7.trigger == "file_growth_oscillation"
    blocked7 = _prepare(project, run_id, "osc-attempt-r7", risk="critical",
                        exclude_families=["google"], review_mode="full")
    assert blocked7["ok"] is False, blocked7
    assert blocked7["error"] == "review_convergence_needs_decision"
    assert blocked7["convergence"]["trigger"] == "file_growth_oscillation"

    round7_task = ledger.get_task(round7_id)
    assert round7_task is not None
    round7_result = json.loads(round7_task["result_json"])
    round7_result["observed"]["integration_state_id"] = f"git:{'f' * 40}"
    _sql(ledger.db_path, "UPDATE tasks SET result_json=? WHERE task_id=?",
         (json.dumps(round7_result), round7_id))
    add_review("osc-review-7", f"git:{head}", high_finding)
    convergence8 = mcp._evaluate_run_review_convergence(
        run_id, ledger, load_project_contract(project)
    )
    assert convergence8.round_count == 8
    assert convergence8.round_limit == 8
    assert convergence8.trigger == "round_cap_high_critical"
    assert convergence8.oscillating_files == ["value.py"]

    reply = _prepare(project, run_id, "osc-final-allowed", risk="critical",
                     exclude_families=["google"], review_mode="full")
    assert reply["ok"] is True, reply
    assert reply["review_pack_mode"] == "full"
    assert reply["family"] not in {"openai", "google"}
    assert reply["effort"] == "xhigh"
