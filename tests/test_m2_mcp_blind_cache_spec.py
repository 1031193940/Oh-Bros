"""M2 Wave 2 Slice 4: H1->H2 review lockstep, carry-diff authors, verify scope, TTL caches."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import mcp_server as mcp
from oh_bros.contracts import AccessMode, AgentRecord, ModelOption, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality import blind_review as blind
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import ProjectContract


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=M2 Spec", "-c", "user.email=spec@example.test", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return result.stdout.strip()


def _init_git(repo: Path) -> str:
    repo.mkdir(exist_ok=True)
    _git(repo, "init")
    _git(repo, "config", "core.autocrlf", "false")
    (repo / "value.txt").write_text("red\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    return _git(repo, "rev-parse", "HEAD")


def _db() -> Ledger:
    return Ledger(resolve_paths().db_path)


def _sql(db_path: Path, statement: str, params: tuple[Any, ...] = ()) -> None:
    with closing(sqlite3.connect(db_path)) as conn, conn:
        conn.execute(statement, params)


def _prepare_row(
    ledger: Ledger,
    run_id: str,
    project_root: Path,
    request_id: str,
    brief: TaskBrief,
    *,
    family: str = "openai",
    agent_id: str = "writer-a",
    base_commit: str | None = None,
) -> dict[str, Any]:
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(project_root),
        brief=brief,
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
        base_commit=base_commit,
    )
    return row


def _seed_integration(
    tmp_path: Path, ledger: Ledger, run_id: str
) -> tuple[Path, str, str]:
    repo = tmp_path / "repo"
    h1 = _init_git(repo)
    ledger.ensure_run(run_id, str(repo), base_commit=h1)
    ledger.set_run_integration_info(run_id, worktree=str(repo))
    row = _prepare_row(
        ledger,
        run_id,
        repo,
        "impl",
        TaskBrief(goal="edit value", access=AccessMode.WRITE, write_scope=["value.txt"]),
        base_commit=h1,
    )
    _sql(
        ledger.db_path,
        "UPDATE tasks SET integrated=1, state='accepted' WHERE task_id=?",
        (str(row["task_id"]),),
    )
    return repo, h1, str(row["task_id"])


def _commit_change(repo: Path, text: str) -> str:
    (repo / "value.txt").write_text(text, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "change")
    return _git(repo, "rev-parse", "HEAD")


def _agent(aid: str, family: str) -> AgentRecord:
    return AgentRecord(
        agent_id=aid,
        display_name=aid,
        vendor=family,
        family=family,
        executor="cli",
        selected_binary=sys.executable,
        health="L3",
        capabilities=["code_read", "code_write"],
        model_options=[
            ModelOption(
                slug=family,
                family=family,
                tier="flagship",
                credential="verified",
                efforts=["high", "xhigh"],
            )
        ],
    )


@pytest.fixture(autouse=True)
def _clean_caches():
    mcp._clear_prepare_caches()
    mcp._invalidate_quick_discovery_cache()
    yield
    mcp._clear_prepare_caches()


@pytest.fixture
def paths():
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


@pytest.fixture
def project(tmp_path, monkeypatch):
    repo = tmp_path / "project"
    _init_git(repo)
    (repo / ".oh-bros.yaml").write_text(
        json.dumps({"hydration": {"mode": "none"}, "verification": {"baseline_required": False}}),
        encoding="utf-8",
    )
    agents = [_agent("writer-a", "openai"), _agent("writer-b", "deepseek")]
    ledger = _db()
    for agent in agents:
        ledger.save_agent_record(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: agents)
    return repo


@pytest.fixture
def strict_agents(monkeypatch):
    agents = [_agent("writer-a", "openai"), _agent("writer-b", "deepseek")]
    ledger = _db()
    for agent in agents:
        ledger.save_agent_record(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    return agents


# ── (a) expected_state_id pins the integration pack to H1 ─────────────────────


def test_expected_state_id_rejects_moved_integration_head(tmp_path, paths):
    ledger = Ledger(tmp_path / "ledger.db")
    repo, h1, _ = _seed_integration(tmp_path, ledger, "m2s4-state")

    built = blind.build_blind_review_pack(
        "m2s4-state",
        target="integration",
        ledger=ledger,
        paths=paths,
        include_context_pack=False,
        expected_state_id=f"git:{h1}",
    )
    assert built.integration_state_id == f"git:{h1}"
    assert "openai" in built.implementer_families

    h2 = _commit_change(repo, "green\n")
    assert h2 != h1
    with pytest.raises(
        ValueError,
        match="Integration state changed before blind review pack generation",
    ):
        blind.build_blind_review_pack(
            "m2s4-state",
            target="integration",
            ledger=ledger,
            paths=paths,
            include_context_pack=False,
            expected_state_id=f"git:{h1}",
        )
    moved = blind.build_blind_review_pack(
        "m2s4-state",
        target="integration",
        ledger=ledger,
        paths=paths,
        include_context_pack=False,
        expected_state_id=f"git:{h2}",
    )
    assert moved.integration_state_id == f"git:{h2}"


# ── (b) prepare pins Gate 4b state and rejects the H1 -> H2 race ──────────────


def _gate(state_id: str) -> dict[str, Any]:
    return {
        "active_failures": [],
        "verification_deferred": False,
        "proof_ok": True,
        "state_id": state_id,
        "effective_checks": ["spec-green"],
    }


def test_prepare_forwards_gate_state_to_blind_pack(tmp_path, monkeypatch, paths):
    del paths
    ledger = _db()
    repo, h1, _ = _seed_integration(tmp_path, ledger, "m2s4-pin")
    captured: dict[str, Any] = {}

    def fake_pack(run_id: str, **kwargs: Any) -> SimpleNamespace:
        del run_id
        captured.update(kwargs)
        pack_path = tmp_path / "blind-pack.md"
        pack_path.write_text("pack", encoding="utf-8")
        return SimpleNamespace(pack_path=pack_path, implementer_families=["openai"])

    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{h1}"))
    monkeypatch.setattr(mcp, "build_blind_review_pack", fake_pack)
    monkeypatch.setattr(mcp, "_quick_discovery_cached", lambda ledger, paths: [])

    reply = json.loads(
        mcp.oh_bros_prepare(
            "m2s4-pin",
            "review",
            str(repo),
            "review integration",
            role="verify_review",
            access="read_only",
            write_scope=[],
            review_target="integration",
        )
    )
    assert captured["target"] == "integration"
    assert captured["expected_state_id"] == f"git:{h1}"
    # Routing is intentionally empty here; the pin is observe-before-route.
    assert reply["ok"] is False


def test_prepare_rejects_integration_state_race(tmp_path, monkeypatch):
    ledger = _db()
    repo, h1, _ = _seed_integration(tmp_path, ledger, "m2s4-race")
    h2 = _commit_change(repo, "green\n")
    monkeypatch.setattr(mcp, "_evaluate_release_gate", lambda *args, **kwargs: _gate(f"git:{h1}"))

    reply = json.loads(
        mcp.oh_bros_prepare(
            "m2s4-race",
            "review",
            str(repo),
            "review integration",
            role="verify_review",
            access="read_only",
            write_scope=[],
            review_target="integration",
        )
    )
    assert reply["ok"] is False
    assert f"expected git:{h1}, got git:{h2}" in reply["error"]


# ── (c) carry_diff reroute retains historical authors for blind review ────────


def test_carry_diff_reroute_excludes_every_historical_author(tmp_path, paths, monkeypatch, strict_agents):
    del paths, monkeypatch
    repo = tmp_path / "repo"
    h1 = _init_git(repo)
    wt = tmp_path / "task-wt"
    _git(repo, "worktree", "add", "-b", "task-a", str(wt), "HEAD")

    ledger = _db()
    run_id = "m2s4-carry"
    ledger.ensure_run(run_id, str(repo), base_commit=h1)
    task = _prepare_row(
        ledger,
        run_id,
        repo,
        "carry",
        TaskBrief(goal="edit value", access=AccessMode.WRITE, write_scope=["value.txt"]),
        base_commit=h1,
    )
    task_id = str(task["task_id"])
    _sql(
        ledger.db_path,
        "UPDATE tasks SET worktree_path=?, base_commit_used=? WHERE task_id=?",
        (str(wt), h1, task_id),
    )
    (wt / "value.txt").write_text("partial\n", encoding="utf-8")

    reply = json.loads(
        mcp.oh_bros_decide(
            run_id,
            task_id,
            int(task["revision"]),
            "reroute",
            handoff_mode="carry_diff",
            rework_reason="quality rework",
        )
    )
    assert reply["ok"] is True, reply
    assert reply["handoff_ref"]

    updated = ledger.get_task(task_id)
    assert updated is not None
    brief = TaskBrief.model_validate_json(updated["brief_json"])
    assert brief.handoff_mode == "carry_diff"
    assert brief.carried_author_families == ["openai"]

    # B salvages the carried bytes: the blind pack must exclude A (openai) and B (deepseek).
    _sql(
        ledger.db_path,
        "UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
        (
            json.dumps(
                {
                    "observed": {
                        "diff_files": ["value.txt"],
                        "family": "deepseek",
                        "author_families": ["deepseek"],
                    }
                }
            ),
            task_id,
        ),
    )
    built = blind.build_blind_review_pack(
        run_id, target=task_id, ledger=ledger, paths=resolve_paths(), include_context_pack=False
    )
    assert "openai" in built.implementer_families
    assert "deepseek" in built.implementer_families


def test_clean_base_reroute_drops_carried_authors(tmp_path, strict_agents):
    del strict_agents
    repo = tmp_path / "repo"
    h1 = _init_git(repo)
    ledger = _db()
    run_id = "m2s4-clean"
    ledger.ensure_run(run_id, str(repo), base_commit=h1)
    task = _prepare_row(
        ledger,
        run_id,
        repo,
        "clean",
        TaskBrief(goal="edit value", access=AccessMode.WRITE, write_scope=["value.txt"]),
        base_commit=h1,
    )
    task_id = str(task["task_id"])
    reply = json.loads(
        mcp.oh_bros_decide(
            run_id,
            task_id,
            int(task["revision"]),
            "reroute",
            handoff_mode="clean_base",
            rework_reason="quality rework",
        )
    )
    assert reply["ok"] is True, reply
    updated = ledger.get_task(task_id)
    assert updated is not None
    assert TaskBrief.model_validate_json(updated["brief_json"]).carried_author_families == []


# ── (d) accept forwards verify_scope and reports verification_level ───────────


def _accept_task(ledger: Ledger, run_id: str, project: Path) -> tuple[str, int]:
    project.mkdir(parents=True, exist_ok=True)
    ledger.ensure_run(run_id, str(project))
    row = _prepare_row(
        ledger,
        run_id,
        project,
        "accept",
        TaskBrief(goal="accept me", access=AccessMode.READ_ONLY),
        agent_id="writer-a",
    )
    _sql(
        ledger.db_path,
        "UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
        (json.dumps({"observed": {}}), str(row["task_id"])),
    )
    return str(row["task_id"]), int(row["revision"])


def _integration_result(level: str | None) -> SimpleNamespace:
    values: dict[str, Any] = {
        "merged_tasks": [],
        "pending_deps_tasks": [],
        "integration_branch": None,
        "conflicts": [],
        "verification_passed": False,
        "verification_detail": "",
        "verification_runs_count": 0,
        "verification_deferred": False,
    }
    if level is not None:
        values["verification_level"] = level
    return SimpleNamespace(**values)


@pytest.mark.parametrize(
    ("given", "forwarded"),
    [("auto", "auto"), ("FULL", "full"), ("Incremental", "incremental")],
)
def test_accept_forwards_verify_scope(given, forwarded, monkeypatch, tmp_path):
    ledger = _db()
    run_id = f"m2s4-scope-{forwarded}"
    task_id, revision = _accept_task(ledger, run_id, tmp_path / "project")
    calls: list[str] = []

    def fake_integrate(
        run_id: str,
        *,
        ledger: Ledger,
        paths: Any,
        defer_verification: bool = False,
        verify_scope: str = "full",
    ) -> SimpleNamespace:
        del run_id, ledger, paths, defer_verification
        calls.append(verify_scope)
        return _integration_result(verify_scope)

    monkeypatch.setattr(mcp, "integrate_accepted_tasks", fake_integrate)
    reply = json.loads(
        mcp.oh_bros_decide(
            run_id,
            task_id,
            revision,
            "accept",
            override_reason="scope forwarding spec",
            verify_scope=given,
        )
    )
    assert reply["ok"] is True, reply
    assert calls == [forwarded]
    assert reply["integration"]["verification_level"] == forwarded


def test_accept_defaults_verification_level_for_legacy_outcome(monkeypatch, tmp_path):
    ledger = _db()
    run_id = "m2s4-scope-legacy"
    task_id, revision = _accept_task(ledger, run_id, tmp_path / "project")

    def fake_integrate(run_id: str, **kwargs: Any) -> SimpleNamespace:
        del run_id, kwargs
        return _integration_result(None)

    monkeypatch.setattr(mcp, "integrate_accepted_tasks", fake_integrate)
    reply = json.loads(
        mcp.oh_bros_decide(
            run_id,
            task_id,
            revision,
            "accept",
            override_reason="legacy outcome spec",
            verify_scope="full",
        )
    )
    assert reply["ok"] is True, reply
    assert reply["integration"]["verification_level"] == "full"


def test_invalid_verify_scope_is_rejected():
    reply = json.loads(
        mcp.oh_bros_decide("m2s4-invalid-scope", "t-missing", 1, "accept", verify_scope="sideways")
    )
    assert reply["ok"] is False
    assert "verify_scope" in reply["error"]


# ── (e) 3s git/contract caches: hits, invalidation, monkeypatch safety ───────


def test_prepare_caches_hit_and_invalidate_immediately(tmp_path, monkeypatch):
    repo = tmp_path / "cache-repo"
    _init_git(repo)
    contract_path = repo / ".oh-bros.yaml"
    contract_path.write_text(
        json.dumps({"hydration": {"mode": "none"}, "verification": {"require_checks": "medium_high"}}),
        encoding="utf-8",
    )
    mcp._clear_prepare_caches()

    git_calls: list[Path] = []
    contract_calls: list[Path] = []
    real_git = mcp.detect_git_repo
    real_contract = mcp.load_project_contract

    def counting_git(root: Path):
        git_calls.append(root)
        return real_git(root)

    def counting_contract(root: Path):
        contract_calls.append(root)
        return real_contract(root)

    monkeypatch.setattr(mcp, "detect_git_repo", counting_git)
    monkeypatch.setattr(mcp, "load_project_contract", counting_contract)

    assert mcp._detect_git_repo_cached(repo) == mcp._detect_git_repo_cached(repo)
    assert len(git_calls) == 1
    first = mcp._load_project_contract_cached(repo)
    second = mcp._load_project_contract_cached(repo)
    assert len(contract_calls) == 1
    assert first.verification.require_checks == second.verification.require_checks == "medium_high"

    # Callers can never mutate the cached object through a returned copy.
    first.version = 999
    first.verification.require_checks = "none"
    assert mcp._load_project_contract_cached(repo).verification.require_checks == "medium_high"
    assert len(contract_calls) == 1

    # Any contract edit invalidates on the next call (bumped mtime avoids coarse FS clocks).
    stat = contract_path.stat()
    contract_path.write_text(
        json.dumps({"hydration": {"mode": "none"}, "verification": {"require_checks": "none"}}),
        encoding="utf-8",
    )
    os.utime(contract_path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
    assert mcp._load_project_contract_cached(repo).verification.require_checks == "none"
    assert len(contract_calls) == 2

    # Any commit invalidates the git cache even inside the 3s TTL.
    _commit_change(repo, "green\n")
    mcp._detect_git_repo_cached(repo)
    assert len(git_calls) == 2

    # A monkeypatched source function must never be shadowed by an older cache entry.
    sentinel_git = (False, None, None)
    sentinel_contract = ProjectContract(version=7)
    monkeypatch.setattr(mcp, "detect_git_repo", lambda root: sentinel_git)
    monkeypatch.setattr(mcp, "load_project_contract", lambda root: sentinel_contract)
    assert mcp._detect_git_repo_cached(repo) == sentinel_git
    assert mcp._load_project_contract_cached(repo).version == 7
    assert len(git_calls) == 2
    assert len(contract_calls) == 2


def test_repeated_prepare_hits_caches_and_decide_clears_them(project, monkeypatch):
    run_id = "m2s4-cache-prepare"
    git_calls: list[Path] = []
    contract_calls: list[Path] = []
    real_git = mcp.detect_git_repo
    real_contract = mcp.load_project_contract

    def counting_git(root: Path):
        git_calls.append(root)
        return real_git(root)

    def counting_contract(root: Path):
        contract_calls.append(root)
        return real_contract(root)

    monkeypatch.setattr(mcp, "detect_git_repo", counting_git)
    monkeypatch.setattr(mcp, "load_project_contract", counting_contract)
    mcp._clear_prepare_caches()

    def prepare(request_id: str) -> dict[str, Any]:
        return json.loads(
            mcp.oh_bros_prepare(
                run_id,
                request_id,
                str(project),
                request_id,
                role="explore",
                risk="low",
                access="read_only",
                agent="writer-a",
            )
        )

    first = prepare("cache-a")
    assert first["ok"] is True, first
    git_after_first = len(git_calls)
    contract_after_first = len(contract_calls)
    assert git_after_first >= 1
    assert contract_after_first == 1

    second = prepare("cache-b")
    assert second["ok"] is True, second
    assert len(git_calls) == git_after_first
    assert len(contract_calls) == contract_after_first

    # `oh_bros_decide` is a mutation boundary: both prepare caches drop immediately.
    denied = json.loads(mcp.oh_bros_decide(run_id, "t-missing", 1, "accept"))
    assert denied["ok"] is False
    assert mcp._git_repo_cache == {}
    assert mcp._contract_cache == {}

    third = prepare("cache-c")
    assert third["ok"] is True, third
    assert len(git_calls) > git_after_first
    assert len(contract_calls) > contract_after_first
