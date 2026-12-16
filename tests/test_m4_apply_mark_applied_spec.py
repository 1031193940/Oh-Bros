"""M4 Wave 1C: ledger-only `oh-bros apply --mark-applied` reconciliation."""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from oh_bros import cli
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator

RUN = "r-mark-applied"
BRANCH = "oh-bros/mark-applied/integration"


@dataclass
class _Env:
    repo: Path
    paths: OhBrosPaths
    ledger: Ledger
    base: str


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


def _init_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Env:
    for key, directory in (("DATA_DIR", "data"), ("CONFIG_DIR", "config"),
                           ("CACHE_DIR", "cache"), ("WORKTREE_ROOT", "worktrees")):
        monkeypatch.setenv(f"OH_BROS_{key}", str(tmp_path / directory))
    monkeypatch.setenv("OH_BROS_DEPTH", "0")
    monkeypatch.setenv("OH_BROS_ALLOW_WORKTREE_HOST", "1")
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.name", "Test User")
    _git(repo, "config", "user.email", "test@local")
    (repo / "src").mkdir()
    (repo / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    base = _git(repo, "rev-parse", "HEAD")
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    ledger.ensure_run(RUN, str(repo), base_commit=base)
    return _Env(repo=repo, paths=paths, ledger=ledger, base=base)


def _make_integration(env: _Env) -> str:
    _git(env.repo, "branch", BRANCH, env.base)
    worktree = env.paths.default_worktree_root / "mark-applied-int"
    worktree.parent.mkdir(parents=True, exist_ok=True)
    _git(env.repo, "worktree", "add", str(worktree), BRANCH)
    (worktree / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(worktree, "add", ".")
    _git(worktree, "commit", "-m", "integrated change")
    tip = _git(worktree, "rev-parse", "HEAD")
    env.ledger.set_run_integration_info(RUN, branch=BRANCH, worktree=str(worktree))
    return tip


def _verified_integration(env: _Env) -> str:
    """Supply current full proof for the taskless (non-strict) reconciliation fixture."""
    tip = _make_integration(env)
    env.ledger.record_integration_verification(
        RUN, integration_state_id=f"git:{tip}", spec_digest=integrator.compute_spec_digest([]), passed=True, checks=[],
    )
    return tip


def _merge_no_ff(env: _Env) -> str:
    _git(env.repo, "merge", "--no-ff", BRANCH, "-m", "merge integration")
    return _git(env.repo, "rev-parse", "HEAD")


def _squash_merge(env: _Env) -> str:
    _git(env.repo, "merge", "--squash", BRANCH)
    _git(env.repo, "commit", "-m", "squash integration")
    return _git(env.repo, "rev-parse", "HEAD")


def _main_state(env: _Env) -> tuple[str, str, str]:
    return (_git(env.repo, "rev-parse", "HEAD"),
            _git(env.repo, "status", "--porcelain=v1", "--untracked-files=all"),
            (env.repo / "src" / "app.py").read_text(encoding="utf-8"))


def _audits(env: _Env, run_id: str) -> list[dict[str, Any]]:
    return [row for row in env.ledger.list_integrations(run_id) if row["status"] == "apply_override"]


def _mark(env: _Env, run_id: str = RUN, **kwargs: Any) -> dict[str, Any]:
    return integrator.apply_run_to_main(run_id, ledger=env.ledger, paths=env.paths,
                                       mark_applied=True, **kwargs)


def test_mark_applied_verifies_ancestor_and_leaves_working_tree_untouched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    head = _merge_no_ff(env)
    before = _main_state(env)

    result = _mark(env)

    assert result["ok"] is True and result["mode"] == "mark_applied"
    assert (result["head_commit"], result["integration_tip"], result["ancestor_verified"]) == (head, tip, True)
    run = env.ledger.get_run(RUN)
    assert run is not None and run["applied_state"] == "applied"
    assert run["rollback_ref"] == f"manual-verified:{head}"
    assert _main_state(env) == before


def test_mark_applied_refuses_unmerged_integration_branch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    head = _git(env.repo, "rev-parse", "HEAD")

    result = _mark(env)

    assert result["ok"] is False and result["error"] == "integration_not_merged_in_head"
    assert (result["head_commit"], result["integration_tip"]) == (head, tip)
    run = env.ledger.get_run(RUN)
    assert run is not None and run["applied_state"] == "unapplied"
    assert _git(env.repo, "rev-parse", "HEAD") == head


def test_mark_applied_squash_merge_requires_and_audits_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    head = _squash_merge(env)

    denied = _mark(env)
    assert denied["error"] == "integration_not_merged_in_head"
    run = env.ledger.get_run(RUN)
    assert run is not None and run["applied_state"] == "unapplied"

    reason = "squash-merged via pull request #42"
    result = _mark(env, override_reason=reason)
    assert result["ok"] is True and result["ancestor_verified"] is False
    assert (result["head_commit"], result["integration_tip"], result["override_reason"]) == (head, tip, reason)
    run = env.ledger.get_run(RUN)
    assert run is not None and run["applied_state"] == "applied"
    assert run["rollback_ref"] == f"manual-override:{head}"
    assert run["apply_override_reason"] == reason
    [audit] = _audits(env, RUN)
    assert f"mark_applied:not_ancestor tip={tip} head={head}" in audit["detail"]


def test_mark_applied_is_idempotent_and_preserves_original_rollback_ref(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    _verified_integration(env)
    _merge_no_ff(env)
    first = _mark(env)
    assert first["ok"] is True and not first.get("already_applied")
    original = env.ledger.get_run(RUN)["rollback_ref"]

    second = _mark(env)

    assert second["ok"] is True and second["already_applied"] is True
    assert env.ledger.get_run(RUN)["rollback_ref"] == original


def test_mark_applied_non_git_requires_and_records_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    project = tmp_path / "snapshot-project"
    project.mkdir()
    snapshot_run = "r-mark-applied-snapshot"
    env.ledger.ensure_run(snapshot_run, str(project))

    missing = _mark(env, snapshot_run)
    assert missing["error"] == "override_reason_required"
    assert env.ledger.get_run(snapshot_run)["applied_state"] == "unapplied"

    result = _mark(env, snapshot_run, override_reason="copied snapshot manually")
    assert result["ok"] is True and result["ancestor_verified"] is False
    assert env.ledger.get_run(snapshot_run)["rollback_ref"] == "manual:non_git"
    [audit] = _audits(env, snapshot_run)
    assert "mark_applied:non_git" in audit["detail"]


def test_cli_apply_mark_applied_parser_and_main(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    parser = cli.build_parser()
    assert parser.parse_args(["apply", RUN, "--mark-applied"]).mark_applied is True
    assert parser.parse_args(["apply", RUN]).mark_applied is False

    env = _init_env(tmp_path, monkeypatch)
    tip = _verified_integration(env)
    head = _merge_no_ff(env)
    rc = cli.main(["apply", RUN, "--mark-applied"])
    output = json.loads(capsys.readouterr().out)

    assert rc == 0 and output["ok"] is True and output["ancestor_verified"] is True
    assert (output["head_commit"], output["integration_tip"]) == (head, tip)
    run = env.ledger.get_run(RUN)
    assert run is not None and run["applied_state"] == "applied"


@pytest.mark.parametrize(
    ("state", "rollback_ref"),
    [
        ("applying", "refs/oh-bros/rollback/live-apply"),
        ("rolling_back", "refs/oh-bros/rollback/live-rollback"),
    ],
)
def test_mark_applied_refuses_in_flight_apply_or_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state: str, rollback_ref: str
) -> None:
    env = _init_env(tmp_path, monkeypatch)
    env.ledger.set_run_applied(RUN, applied_state=state, rollback_ref=rollback_ref)
    before = _main_state(env)

    result = _mark(env, override_reason="must not bypass an in-flight apply/rollback")

    assert result["ok"] is False
    assert result["error"] == "apply_or_rollback_in_progress"
    assert result["applied_state"] == state
    run = env.ledger.get_run(RUN)
    assert run is not None
    assert run["applied_state"] == state
    assert run["rollback_ref"] == rollback_ref
    assert _main_state(env) == before
