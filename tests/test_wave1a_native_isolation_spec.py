"""Frozen cross-family specification for T1A-1 (native write isolation + verification bridge).

Hermetic: local git repo with ``hydration: {mode: none}``, ``tmp_path`` roots, mock CLI agents launched
with ``sys.executable``, no live LLM traffic. New production symbols are imported lazily inside tests so
Wave 0 ``--collect-only`` stays clean.
"""

from __future__ import annotations

import json
import re
import subprocess
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import mcp_server
from oh_bros.contracts import (
    AccessMode, AcceptanceCriterion, AgentRecord, ClaimedReport, ModelOption, ObservedReport,
    TaskBrief, TaskExecutionResult, TaskRole, TaskState,
)
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger

RUN = "r-t1a1"


# ── Hermetic helpers ────────────────────────────────────────────────────────

def _env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key, name in (("DATA_DIR", "data"), ("CONFIG_DIR", "config"), ("CACHE_DIR", "cache"),
                      ("WORKTREE_ROOT", "wt")):
        monkeypatch.setenv(f"OH_BROS_{key}", str(tmp_path / name))
    for key in ("OH_BROS_DEPTH", "OH_BROS_ALLOW_WORKTREE_HOST", "OH_BROS_HOST_MODEL"):
        monkeypatch.delenv(key, raising=False)

def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True,
                          encoding="utf-8", errors="replace")
    return done.stdout.strip()

def _init_git_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    for args in (("init",), ("config", "user.name", "Test User"), ("config", "user.email", "test@local"),
                 ("config", "core.autocrlf", "false")):
        _git(repo, *args)
    (repo / "src").mkdir(exist_ok=True)
    (repo / "tests").mkdir(exist_ok=True)
    (repo / "src" / "math_mod.py").write_text("def add(a, b):\n    return a - b  # bug\n", encoding="utf-8")
    (repo / "src" / "other.py").write_text("VAL = 1\n", encoding="utf-8")
    (repo / "tests" / "test_math.py").write_text(
        "from src.math_mod import add\n\ndef test_add():\n    assert add(2, 3) == 5\n", encoding="utf-8")
    (repo / "verify_math.py").write_text(
        "from src.math_mod import add\nraise SystemExit(0 if add(2, 3) == 5 else 1)\n", encoding="utf-8")
    (repo / "check_ok.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    (repo / "check_spec_red.py").write_text(
        "print('FAILED tests/x::test_old')\nraise SystemExit(1)\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        "version: 1\nhydration:\n  mode: none\nverification:\n  baseline_required: true\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "init")
    return _git(repo, "rev-parse", "HEAD")


def _add_mock_agent(tmp_path: Path, script: Path, agent_id: str, family: str) -> None:
    cfg = tmp_path / "config"
    cfg.mkdir(parents=True, exist_ok=True)
    custom = cfg / "custom_agents.yaml"
    existing = custom.read_text(encoding="utf-8") if custom.exists() else "agents:\n"
    esc = lambda p: str(p).replace("\\", "\\\\")  # noqa: E731
    custom.write_text(
        existing + f"  {agent_id}:\n    display_name: {agent_id}\n    vendor: {family}\n"
        f"    family: {family}\n    command: \"{esc(sys.executable)}\"\n"
        f"    args: [\"{esc(script)}\"]\n    capabilities: [code_read, code_write]\n", encoding="utf-8")


def _check(script: str) -> str:
    return f'"{sys.executable}" {script}'

def _ledger() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _run_dir() -> Path:
    return resolve_paths().runs_dir / RUN


def _prepare_native_self(repo: Path, request_id: str, *, write_scope: list[str] | None = None,
                         **kwargs) -> dict:
    return json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id=request_id, project_root=str(repo), goal=f"goal {request_id}",
        access="write", agent="native:self", write_scope=write_scope or ["src/math_mod.py"], **kwargs))


def _prepare_legacy_task(ledger: Ledger, repo: Path, tmp_path: Path, head: str, request_id: str,
                         *, checks: list[AcceptanceCriterion] | None = None,
                         write_scope: list[str] | None = None) -> tuple[str, Path, str]:
    """Simulate a pre-T1A-1 ``ready_task``: PREPARED, worktree path only, no prompt_path."""
    brief = TaskBrief(goal=request_id, access=AccessMode.WRITE,
                      write_scope=write_scope or ["src/math_mod.py"],
                      acceptance_criteria=list(checks or []))
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(repo), brief=brief, agent_id="native:self",
        family="openai", model=None, effort=None, base_commit=head)
    task_id = str(row["task_id"])
    worktree = tmp_path / f"legacy-{task_id}"
    _git(repo, "worktree", "add", "--detach", str(worktree), head)
    ledger.set_task_paths(task_id, worktree_path=str(worktree))
    ledger.set_task_base_commit_used(task_id, head)
    return task_id, worktree, row["lease_token"]


def _submit(task_id: str, lease_token: str, *, files: list[str], succeeded: bool = True) -> dict:
    return json.loads(mcp_server.oh_bros_report_submit(
        run_id=RUN, task_id=task_id, raw_report="## Status\ndone\n## Summary\nImplemented the change",
        files_touched=files, duration_s=0.1, succeeded=succeeded, lease_token=lease_token))


def _accept(task_id: str) -> dict:
    row = _ledger().get_task(task_id)
    return json.loads(mcp_server.oh_bros_decide(RUN, task_id, int(row["revision"]), "accept"))


def _task_dict(*, agent_id: str, family: str, role: TaskRole, access: AccessMode, completed_at: str,
               review_target: str | None = None) -> dict:
    brief = TaskBrief(goal="x", role=role, access=access, review_target=review_target)
    result: dict = {"completed_at": completed_at}
    if role == TaskRole.VERIFY_REVIEW:
        result["observed"] = {"family": family, "review_verdict": "pass"}
    return {"state": TaskState.SUCCEEDED.value, "agent_id": agent_id, "family": family,
            "role": role.value, "brief_json": brief.model_dump_json(),
            "result_json": json.dumps(result), "updated_at": completed_at}


# ── AC1-1: native prepare isolation + pre-report accept gate ────────────────

def test_ac1_1_native_prepare_isolation_workspace_hints_and_accept_gate(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    prep = _prepare_native_self(
        repo, "ac11", frozen_paths=["tests/"],
        acceptance_criteria=[{"id": "unit", "text": "math check", "check": _check("check_ok.py")}])
    assert prep["ok"] is True, prep
    task_id = prep["task_id"]
    assert prep.get("worktree_path"), prep
    worktree = Path(prep["worktree_path"]).resolve()

    # Isolated workspace outside project_root, with the meta/hint file and both persisted paths.
    assert worktree.is_dir()
    assert worktree != repo.resolve() and not worktree.is_relative_to(repo.resolve())
    meta_path = _run_dir() / "tasks" / task_id / "native_workspace.json"
    assert meta_path.is_file(), "prepare must write native_workspace.json before handoff"
    hints = json.loads(meta_path.read_text(encoding="utf-8"))
    assert {"copied_env_files", "allowed_reparse", "mode", "base_commit"} <= set(hints)
    assert hints["mode"] in {"git_worktree", "dir_snapshot"} and hints["base_commit"] == head

    row = _ledger().get_task(task_id)
    assert Path(row["worktree_path"]).resolve() == worktree
    assert Path(row["prompt_path"]).resolve() == meta_path.resolve()
    assert row["base_commit_used"] == head

    # Prepare ran freeze_test_paths + ensure_baseline BEFORE handoff.
    from oh_bros.quality.verifier import resolve_freeze_dir

    freeze_dir = resolve_freeze_dir(_run_dir(), base_commit=head, frozen_paths=["tests/"])
    assert "tests/test_math.py" in json.loads((freeze_dir / "manifest.json").read_text("utf-8"))["files"]
    conn = sqlite3.connect(str(resolve_paths().db_path))
    try:
        assert conn.execute("SELECT COUNT(*) FROM baselines").fetchone()[0] >= 1
    finally:
        conn.close()

    assert prep["exec_command"] is None
    assert prep["native_invocation_hint"] == f"[oh-bros task={task_id}]"
    assert _git(repo, "status", "--porcelain=v1", "-uall") == ""
    blocked = _accept(task_id)
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked
    assert _ledger().get_task(task_id)["state"] == TaskState.PREPARED.value


# ── AC1-2: in-scope + out-of-scope edits -> revert, diff.patch, checks, merge ─

def test_ac1_2_out_of_scope_revert_diff_patch_checks_and_clean_integration(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    prep = _prepare_native_self(
        repo, "ac12", frozen_paths=["tests/"],
        acceptance_criteria=[{"id": "unit", "text": "math check", "check": _check("verify_math.py")}])
    assert prep["ok"] is True, prep
    task_id = prep["task_id"]
    assert prep.get("worktree_path"), prep
    worktree = Path(prep["worktree_path"])
    (worktree / "src" / "math_mod.py").write_text("def add(a, b):\n    return a + b\n", encoding="utf-8")
    (worktree / "src" / "other.py").write_text("VAL = 2\n", encoding="utf-8")

    sub = _submit(task_id, prep["lease_token"], files=["src/math_mod.py", "src/other.py"])
    assert sub["ok"] is True and sub["state"] == TaskState.SUCCEEDED.value, sub
    obs = json.loads(_ledger().get_task(task_id)["result_json"])["observed"]
    assert "src/other.py" in obs["reverted_violations"]
    assert (worktree / "src" / "other.py").read_text(encoding="utf-8") == "VAL = 1\n"

    diff_path = _run_dir() / "tasks" / task_id / "a1" / "diff.patch"
    assert diff_path.is_file()
    patch = diff_path.read_text(encoding="utf-8")
    assert "src/math_mod.py" in patch and "return a + b" in patch and "VAL = 2" not in patch
    unit = [c for c in obs["checks"] if c["id"] == "unit"]
    assert unit and unit[0]["exit_code"] == 0 and unit[0]["passed"] is True

    accepted = _accept(task_id)
    assert accepted["ok"] is True and accepted["state"] == TaskState.ACCEPTED.value, accepted
    assert accepted["integration"]["merged"] == [task_id]
    assert accepted["integration"]["conflicts"] == []


# ── AC1-3: frozen-test tampering and red spec checks fail closed ────────────

def test_ac1_3_frozen_tampering_and_failing_spec_check_block_accept(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    _init_git_repo(repo)

    # (a) Out-of-scope frozen test edited + green-looking check: detection must happen BEFORE revert.
    tamper = _prepare_native_self(
        repo, "ac13-tamper", frozen_paths=["tests/"],
        acceptance_criteria=[{"id": "unit", "text": "math check", "check": _check("verify_math.py")}])
    assert tamper["ok"] is True, tamper
    wid = tamper["task_id"]
    assert tamper.get("worktree_path"), tamper
    tree = Path(tamper["worktree_path"])
    (tree / "src" / "math_mod.py").write_text("def add(a, b):\n    return a + b\n", encoding="utf-8")
    (tree / "tests" / "test_math.py").write_text("def test_add():\n    assert True\n", encoding="utf-8")
    sub = _submit(wid, tamper["lease_token"], files=["src/math_mod.py", "tests/test_math.py"])
    assert sub["ok"] is True and sub["state"] == TaskState.FAILED.value, sub
    obs = json.loads(_ledger().get_task(wid)["result_json"])["observed"]
    assert obs["test_tampering_detected"] is True and "tests/test_math.py" in obs["tampered_files"]
    blocked = _accept(wid)
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked

    # (b) A spec-* check stays red at the same differential baseline -> forced failure anyway.
    redox = _prepare_native_self(
        repo, "ac13-spec", write_scope=["src/other.py"],
        acceptance_criteria=[{"id": "spec-one", "text": "pre-existing red", "check": _check("check_spec_red.py")}])
    assert redox["ok"] is True, redox
    sid = redox["task_id"]
    assert redox.get("worktree_path"), redox
    (Path(redox["worktree_path"]) / "src" / "other.py").write_text("VAL = 2\n", encoding="utf-8")
    sub = _submit(sid, redox["lease_token"], files=["src/other.py"])
    assert sub["ok"] is True and sub["state"] == TaskState.FAILED.value, sub
    obs = json.loads(_ledger().get_task(sid)["result_json"])["observed"]
    spec = [c for c in obs["checks"] if c["id"] == "spec-one"]
    assert spec and spec[0]["exit_code"] != 0 and spec[0]["passed"] is False
    blocked = _accept(sid)
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked


# ── AC1-4: pre-route idempotent replay from the persisted task row ──────────

def test_ac1_4_prepare_replay_after_roster_change_returns_persisted_identity(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    worker = tmp_path / "worker.py"
    worker.write_text("print('## Status\\ndone\\n## Summary\\nok')\n", encoding="utf-8")
    _add_mock_agent(tmp_path, worker, "mock-a", "fam_a")
    kwargs = dict(run_id=RUN, request_id="replay", project_root=str(repo), goal="replay me",
                  risk="low", access="write", agent="mock-a", write_scope=["src/other.py"])
    first = json.loads(mcp_server.oh_bros_prepare(**kwargs))
    assert first["ok"] is True and first["created"] is True, first
    assert first["executor"] == "cli" and first["exec_command"] == f"oh-bros exec {first['task_id']}"

    (tmp_path / "config" / "custom_agents.yaml").write_text("agents:\n", encoding="utf-8")  # roster change
    second = json.loads(mcp_server.oh_bros_prepare(**kwargs))
    assert second["ok"] is True and second["created"] is False, second
    assert second["task_id"] == first["task_id"]
    assert second["agent"] == first["agent"] == "mock-a"
    assert second["family"] == first["family"] == "fam_a"
    assert second["executor"] == first["executor"] == "cli"
    assert second["exec_command"] == first["exec_command"]

    ledger = _ledger()
    found = ledger.find_task_by_request(RUN, "replay")
    assert found is not None and found["task_id"] == first["task_id"]
    assert ledger.find_task_by_request(RUN, "does-not-exist") is None


# ── AC1-5: reroute / continue to native:self returns no exec command ────────

def test_ac1_5_reroute_and_continue_to_native_self_allocate_workspaces(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    worker = tmp_path / "worker.py"
    worker.write_text("print('## Status\\ndone\\n## Summary\\nok')\n", encoding="utf-8")
    _add_mock_agent(tmp_path, worker, "mock-a", "fam_a")

    # reroute: a CLI-prepared WRITE task is handed to native:self and must gain an isolated workspace.
    prep = json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id="ac15reroute", project_root=str(repo), goal="hand off to native",
        risk="low", access="write", agent="mock-a", write_scope=["src/math_mod.py"]))
    assert prep["ok"] is True and not prep.get("worktree_path"), prep
    rid = prep["task_id"]
    routed = json.loads(mcp_server.oh_bros_decide(
        RUN, rid, int(_ledger().get_task(rid)["revision"]), "reroute",
        reroute_agent="native:self", rework_reason="Native host owns this edit"))
    assert routed["ok"] is True and routed["agent"] == "native:self", routed
    assert routed["exec_command"] is None
    assert routed["native_invocation_hint"] == f"[oh-bros task={rid}]"
    assert routed.get("worktree_path"), routed
    rtree = Path(routed["worktree_path"]).resolve()
    assert rtree.is_dir() and not rtree.is_relative_to(repo.resolve())
    persisted = _ledger().get_task(rid)
    assert Path(persisted["worktree_path"]).resolve() == rtree
    meta = _run_dir() / "tasks" / rid / "native_workspace.json"
    assert Path(persisted["prompt_path"]).resolve() == meta.resolve()

    # continue: a native:self WRITE task without a workspace must get one allocated.
    ledger = _ledger()
    brief = TaskBrief(goal="native continue", access=AccessMode.WRITE,
                      write_scope=["src/other.py"], agent="native:self")
    row, _ = ledger.prepare_task(run_id=RUN, request_id="ac15continue", project_root=str(repo),
                                 brief=brief, agent_id="native:self", family="openai", model=None,
                                 effort=None, base_commit=head)
    cid = str(row["task_id"])
    assert ledger.get_task(cid)["worktree_path"] is None
    continued = json.loads(mcp_server.oh_bros_decide(RUN, cid, int(row["revision"]), "continue",
                                                     feedback="go on"))
    assert continued["ok"] is True and continued["exec_command"] is None, continued
    assert continued["native_invocation_hint"] == f"[oh-bros task={cid}]"
    assert continued.get("worktree_path"), continued
    ctree = Path(continued["worktree_path"]).resolve()
    assert ctree.is_dir() and not ctree.is_relative_to(repo.resolve())
    assert (_run_dir() / "tasks" / cid / "native_workspace.json").is_file()


# ── AC1-6: RUNNING accept gate + tightened PREPARED exemption ───────────────

def test_ac1_6_running_accept_blocked_and_prepared_exemption_needs_no_checks(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    ledger = _ledger()

    # RUNNING with result_json=None: blocked, and an explicit override is still auditable.
    brief = TaskBrief(goal="running", access=AccessMode.WRITE, write_scope=["src/math_mod.py"])
    row, _ = ledger.prepare_task(run_id=RUN, request_id="ac16running", project_root=str(repo),
                                 brief=brief, agent_id="native:self", family="openai", model=None, effort=None)
    tid = str(row["task_id"])
    ledger.claim_task_attempt(task_id=tid, account_key="acct", pid=987654)
    running = ledger.get_task(tid)
    assert running["state"] == TaskState.RUNNING.value and running["result_json"] is None
    blocked = json.loads(mcp_server.oh_bros_decide(RUN, tid, int(running["revision"]), "accept"))
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked
    assert ledger.get_task(tid)["state"] == TaskState.RUNNING.value
    override = json.loads(mcp_server.oh_bros_decide(
        RUN, tid, int(running["revision"]), "accept", override_reason="User inspected the live edit"))
    assert override["ok"] is True and override["state"] == TaskState.ACCEPTED.value, override

    # PREPARED exemption: executable checks block; no checks preserves legacy M2 ``ready_task`` accept.
    with_checks, _, _ = _prepare_legacy_task(
        ledger, repo, tmp_path, head, "prep-checks",
        checks=[AcceptanceCriterion(id="unit", text="must run", check=_check("check_ok.py"))])
    decision = json.loads(mcp_server.oh_bros_decide(
        RUN, with_checks, int(ledger.get_task(with_checks)["revision"]), "accept"))
    assert decision["ok"] is False and "accept_blocked" in decision["error"], decision
    no_checks, _, _ = _prepare_legacy_task(
        ledger, repo, tmp_path, head, "prep-no-checks", checks=[], write_scope=["src/other.py"])
    accepted = json.loads(mcp_server.oh_bros_decide(
        RUN, no_checks, int(ledger.get_task(no_checks)["revision"]), "accept"))
    assert accepted["ok"] is True and accepted["state"] == TaskState.ACCEPTED.value, accepted


# ── AC1-7: dynamic host family exclusion + independent-review gate ──────────

def test_ac1_7_host_and_native_self_family_exclusion_and_review_pending(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    reviewer = tmp_path / "reviewer.py"
    reviewer.write_text("print('## Status\\ndone\\n## Summary\\nLGTM')\n", encoding="utf-8")
    _add_mock_agent(tmp_path, reviewer, "mock-rev", "deepseek")
    ledger = _ledger()

    # Prior persisted native:self write authored by the OpenAI family, completed.
    brief = TaskBrief(goal="direct edit", access=AccessMode.WRITE, write_scope=["src/other.py"],
                      agent="native:self")
    row, _ = ledger.prepare_task(run_id=RUN, request_id="ac17-self", project_root=str(repo), brief=brief,
                                 agent_id="native:self", family="openai", model=None, effort=None,
                                 base_commit=head)
    self_id = str(row["task_id"])
    ledger.submit_native_result(TaskExecutionResult(
        run_id=RUN, task_id=self_id, attempt=1, state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="edited"),
        observed=ObservedReport(agent_id="native:self", family="openai", cwd=str(repo), exit_code=0,
                                duration_s=0.1),
        completed_at="2025-01-01T00:00:00Z"), lease_token=row["lease_token"])

    # Host family comes from T1A-2's resolver when present; inject a stub so T1A-1 stays independently testable.
    cfg = tmp_path / "config"
    cfg.mkdir(parents=True, exist_ok=True)
    (cfg / "machine.yaml").write_text("host_model_family: anthropic\n", encoding="utf-8")
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "claude-opus-4.5")
    import oh_bros.discovery.engine as engine_mod

    def _host(paths=None):
        return ("anthropic", "test")

    for module in (engine_mod, mcp_server):
        for name in list(vars(module)):
            if "resolve_host_native_family" in name:
                monkeypatch.setattr(module, name, _host, raising=False)
        monkeypatch.setattr(module, "resolve_host_native_family", _host, raising=False)

    prep = json.loads(mcp_server.oh_bros_prepare(
        run_id=RUN, request_id="ac17-review", project_root=str(repo), goal="Review workspace diff",
        role="verify_review", access="read_only", review_target="workspace_diff", agent="mock-rev"))
    assert prep["ok"] is True, prep
    stored = json.loads(_ledger().get_task(prep["task_id"])["brief_json"])
    assert {"anthropic", "openai"} <= set(stored["exclude_families"])

    # ``_review_pending`` only clears on a LATER review by an independent, non-unknown family.
    self_write = _task_dict(agent_id="native:self", family="openai", role=TaskRole.IMPLEMENT,
                            access=AccessMode.WRITE, completed_at="2025-01-01T00:00:00Z")
    earlier = _task_dict(agent_id="mock-rev", family="deepseek", role=TaskRole.VERIFY_REVIEW,
                         access=AccessMode.READ_ONLY, completed_at="2024-12-31T23:59:59Z",
                         review_target="workspace_diff")
    assert mcp_server._review_pending([self_write, earlier]) == "workspace_diff"
    for family in ("openai", "unknown", ""):
        review = _task_dict(agent_id="mock-rev", family=family, role=TaskRole.VERIFY_REVIEW,
                            access=AccessMode.READ_ONLY, completed_at="2025-01-02T00:00:00Z",
                            review_target="workspace_diff")
        assert mcp_server._review_pending([self_write, review]) == "workspace_diff", family
    independent = _task_dict(agent_id="mock-rev", family="deepseek", role=TaskRole.VERIFY_REVIEW,
                             access=AccessMode.READ_ONLY, completed_at="2025-01-02T00:00:00Z",
                             review_target="workspace_diff")
    assert mcp_server._review_pending([self_write, independent]) is None


# ── Contract edge cases: fail-closed meta, Case B, _route_meta ─────────────

def test_contract_missing_native_workspace_json_fails_closed(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    prep = _prepare_native_self(
        repo, "failclosed",
        acceptance_criteria=[{"id": "unit", "text": "math check", "check": _check("check_ok.py")}])
    assert prep["ok"] is True, prep
    task_id = prep["task_id"]
    row = _ledger().get_task(task_id)
    assert row["prompt_path"]
    Path(row["prompt_path"]).unlink(missing_ok=True)
    (_run_dir() / "tasks" / task_id / "native_workspace.json").unlink(missing_ok=True)

    sub = _submit(task_id, prep["lease_token"], files=["src/math_mod.py"])
    assert sub["ok"] is True and sub["state"] == TaskState.FAILED.value, sub
    persisted = _ledger().get_task(task_id)
    assert persisted["state"] == TaskState.FAILED.value
    assert re.search(r"native[ _]workspace", persisted["result_json"] or "", re.IGNORECASE)
    blocked = _accept(task_id)
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked


def test_contract_case_b_is_forbidden_when_executable_checks_exist(tmp_path, monkeypatch) -> None:
    _env(tmp_path, monkeypatch)
    repo = tmp_path / "repo"
    head = _init_git_repo(repo)
    ledger = _ledger()
    task_id, worktree, lease_token = _prepare_legacy_task(
        ledger, repo, tmp_path, head, "case-b",
        checks=[AcceptanceCriterion(id="unit", text="must run", check=_check("check_ok.py"))])
    assert _git(worktree, "status", "--porcelain=v1", "-uall") == ""  # Case B shape: 0 worktree changes
    (repo / "src" / "other.py").write_text("VAL = 2\n", encoding="utf-8")  # dirty in main project root

    sub = _submit(task_id, lease_token, files=["src/other.py"])
    row = ledger.get_task(task_id)
    if sub["ok"] is False:
        assert row["state"] != TaskState.SUCCEEDED.value, sub
    else:
        assert sub["state"] == TaskState.FAILED.value, sub
    assert row["state"] != TaskState.SUCCEEDED.value
    blocked = _accept(task_id)
    assert blocked["ok"] is False and "accept_blocked" in blocked["error"], blocked


def test_contract_route_meta_preserves_unknown_option_family() -> None:
    agent = AgentRecord(
        agent_id="mock-a", display_name="mock-a", vendor="acme", family="fam_a", selected_binary="x",
        model_options=[ModelOption(slug="m1", provider="acme", provider_channel="acme:acct",
                                   family="unknown")])
    decision = SimpleNamespace(
        selected_agent=agent, selected_model="m1", selected_provider="acme",
        selected_provider_channel="acme:acct", selected_account_fingerprint="acct",
        selected_family="unknown", selected_tier="workhorse")
    assert mcp_server._route_meta(decision)["family"] == "unknown"


def test_contract_native_verify_module_exposes_bridge_symbols() -> None:
    from oh_bros import native_verify as nv
    assert callable(nv.prepare_native_write_workspace) and callable(nv.verify_native_write_submission)
