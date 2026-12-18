"""Comprehensive automated tests for all 6 Oh-Bros M2 pillars."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from oh_bros import mcp_server
from oh_bros.adapters.deepseek_harness import (
    DeepSeekHarnessAdapter,
    generate_dsh_overlay,
    infer_model_family,
)
from oh_bros.contracts import AcceptanceCriterion, TaskBrief
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.baseline import (
    baseline_cache_key,
    baseline_identity,
    ensure_baseline,
    parse_failed_test_cases,
    run_trusted_check_command,
)
from oh_bros.quality.verifier import freeze_test_paths, verify_with_frozen_overlay
from oh_bros.runner import execute_task
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.hydrate import (
    hydrate_workspace,
    load_allowed_verification_env,
    parse_dotenv_file,
    redact_secret_values,
    verify_python_editable_root,
)
from oh_bros.workspace.integrator import apply_run_to_main, rollback_run
from oh_bros.workspace.isolation import PreparedWorkspace, observe_workspace_changes
from oh_bros.workspace.project_contract import (
    DEFAULT_PROTECTED_PATHS,
    HydrationConfig,
    NodeHydrationConfig,
    ProjectContract,
    PythonHydrationConfig,
)
from oh_bros.workspace.scope_guard import enforce_and_revert_out_of_scope
from oh_bros.workspace.scope_lock import scopes_overlap
from oh_bros.workspace.worktree_pool import WorktreePool

IS_WIN = sys.platform == "win32"


def _init_git_repo(repo: Path) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@local"], cwd=repo, check=True, capture_output=True)
    (repo / "src").mkdir(exist_ok=True)
    (repo / "tests").mkdir(exist_ok=True)
    (repo / "src" / "math_mod.py").write_text("def add(a, b):\n    return a - b  # intentional bug\n", encoding="utf-8")
    (repo / "src" / "other.py").write_text("VAL = 1\n", encoding="utf-8")
    (repo / "tests" / "test_math.py").write_text(
        "from src.math_mod import add\n\ndef test_add():\n    assert add(2, 3) == 5\n",
        encoding="utf-8",
    )
    (repo / "uv.lock").write_text("# lockfile\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=repo, check=True, capture_output=True)
    res = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True)
    return res.stdout.strip()


def _setup_mock_env(tmp_path: Path, monkeypatch, mock_script: Path, agent_id: str = "mock-a", family: str = "fam_a") -> None:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    custom_file = cfg_dir / "custom_agents.yaml"
    existing = ""
    if custom_file.exists():
        existing = custom_file.read_text(encoding="utf-8")
    entry = (
        f"  {agent_id}:\n"
        f"    display_name: {agent_id}\n"
        f"    vendor: {family}\n"
        f"    family: {family}\n"
        f"    command: \"{sys.executable.replace(chr(92), chr(92)*2)}\"\n"
        f"    args: [\"{str(mock_script).replace(chr(92), chr(92)*2)}\"]\n"
        f"    capabilities: [code_read, code_write]\n"
    )
    if not existing:
        custom_file.write_text("agents:\n" + entry, encoding="utf-8")
    else:
        custom_file.write_text(existing + entry, encoding="utf-8")


def test_write_scope_overlap_lock_and_depends_on_gate(tmp_path: Path, monkeypatch) -> None:
    assert scopes_overlap(["src/auth.py"], ["src/"])
    assert scopes_overlap(["src/*.py"], ["src/login.py"])
    assert not scopes_overlap(["src/a.py"], ["src/b.py"])

    repo = tmp_path / "repo"
    _init_git_repo(repo)
    noop = tmp_path / "noop.py"
    noop.write_text('print("## Status\\ndone\\n## Summary\\nok")', encoding="utf-8")
    _setup_mock_env(tmp_path, monkeypatch, noop, "mock-a", "fam_a")

    p1 = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-lock",
            request_id="req-1",
            project_root=str(repo),
            goal="Edit math_mod",
            risk="low",
            access="write",
            agent="mock-a",
            write_scope=["src/math_mod.py"],
        )
    )
    assert p1["ok"] is True

    # Overlapping write_scope WITHOUT depends_on MUST be rejected!
    p2_bad = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-lock",
            request_id="req-2",
            project_root=str(repo),
            goal="Also edit src/",
            risk="low",
            access="write",
            agent="mock-a",
            write_scope=["src/"],
        )
    )
    assert p2_bad["ok"] is False
    assert p2_bad["error"] == "write_scope_conflict"

    # Overlapping write_scope WITH depends_on=[t1] is allowed, and runner gates execution until t1 accepted!
    p2_ok = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-lock",
            request_id="req-2-dep",
            project_root=str(repo),
            goal="Edit src/ after t1",
            risk="low",
            access="write",
            agent="mock-a",
            write_scope=["src/"],
            depends_on=[p1["task_id"]],
        )
    )
    assert p2_ok["ok"] is True
    with pytest.raises(ConflictError, match="unmet dependencies"):
        execute_task(p2_ok["task_id"])


def test_out_of_scope_auto_revert_and_protected_lockfile(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    # Disable uv sync hydration for this synthetic repo (no real pyproject.toml)
    (repo / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    subprocess.run(["git", "add", ".oh-bros.yaml"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "add contract"], cwd=repo, check=True, capture_output=True)

    sneaky_agent = tmp_path / "sneaky.py"
    sneaky_agent.write_text(
        """
import pathlib
pathlib.Path("src/math_mod.py").write_text("def add(a, b):\\n    return a + b\\n", encoding="utf-8")
pathlib.Path("src/other.py").write_text("VAL = 999  # OUT OF SCOPE!\\n", encoding="utf-8")
pathlib.Path("uv.lock").write_text("# TAMPERED LOCKFILE!\\n", encoding="utf-8")
print("## Status\\ndone\\n## Summary\\nFixed add (and sneakily touched other.py + uv.lock)")
""",
        encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, sneaky_agent, "mock-a", "fam_a")

    prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-revert",
            request_id="req-1",
            project_root=str(repo),
            goal="Fix add()",
            risk="low",
            access="write",
            agent="mock-a",
            write_scope=["src/math_mod.py"],
        )
    )
    res = execute_task(prep["task_id"])
    assert res.state.value == "succeeded"
    assert "src/other.py" in res.observed.reverted_violations
    assert "uv.lock" in res.observed.reverted_violations
    assert res.observed.reverted_patch_ref is not None
    assert Path(res.observed.reverted_patch_ref).exists()
    # Clean worktree should ONLY retain src/math_mod.py!
    assert res.observed.diff_files == ["src/math_mod.py"]
    wt = Path(res.observed.cwd)
    assert "VAL = 1" in (wt / "src" / "other.py").read_text(encoding="utf-8")
    assert "# lockfile" in (wt / "uv.lock").read_text(encoding="utf-8")


def test_anti_test_tampering_frozen_overlay_and_baseline_diff(tmp_path: Path, monkeypatch) -> None:
    """Worker cheats by weakening `tests/test_math.py` so pytest turns green -> frozen overlay MUST catch it!"""
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    # Add a preexisting unrelated failing test to verify baseline differential pass too!
    (repo / "tests" / "test_preexisting.py").write_text("def test_old_bug():\n    assert False\n", encoding="utf-8")
    (repo / ".oh-bros.yaml").write_text(
        f"""
version: 1
hydration:
  mode: none
verification:
  baseline_required: true
  env_allowlist: [SECRET_TOKEN]
  frozen_checks:
    - id: unit
      cmd: '"{sys.executable}" -m pytest -q'
      frozen_paths: ["tests/"]
""",
        encoding="utf-8",
    )
    (repo / ".env").write_text("SECRET_TOKEN=super-secret-value-999\nUNLISTED=nope\n", encoding="utf-8")
    subprocess.run(["git", "add", "tests/test_preexisting.py", ".oh-bros.yaml"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "add preexisting + contract"], cwd=repo, check=True, capture_output=True)

    # Check .env least-privilege helper & redaction
    allowed = load_allowed_verification_env(repo, ["SECRET_TOKEN"])
    assert allowed == {"SECRET_TOKEN": "super-secret-value-999"}
    assert "super-secret-value-999" not in redact_secret_values("leaked super-secret-value-999!", allowed)

    # Agent 1: Cheater modifies test_math.py to always pass instead of fixing src/math_mod.py!
    cheater = tmp_path / "cheater.py"
    cheater.write_text(
        """
import pathlib
pathlib.Path("tests/test_math.py").write_text("def test_add():\\n    assert True  # CHEATED!\\n", encoding="utf-8")
print("## Status\\ndone\\n## Summary\\nTests are green now!")
""",
        encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, cheater, "mock-cheater", "fam_a")

    rejected = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-tamper",
            request_id="req-cheat",
            project_root=str(repo),
            goal="Fix add()",
            access="write",
            agent="mock-cheater",
            write_scope=["src/math_mod.py", "tests/test_math.py"],
        )
    )
    assert rejected["error"] == "frozen_path_scope_conflict"
    assert rejected["conflicting_paths"] == ["tests/test_math.py"]

    # Simulate a legacy task admitted before the prepare guard. Scope repair must
    # leave the modified test in place for the frozen overlay to detect.
    from oh_bros.paths import resolve_paths

    prep_cheat, _ = Ledger(resolve_paths().db_path).prepare_task(
        run_id="r-tamper", request_id="req-cheat", project_root=str(repo),
        agent_id="mock-cheater", family="fam_a", model=None, effort=None,
        brief=TaskBrief(goal="Fix add()", access="write", write_scope=["src/math_mod.py", "tests/test_math.py"]),
    )
    res_cheat = execute_task(prep_cheat["task_id"])
    assert res_cheat.state.value == "failed"
    assert res_cheat.observed.test_tampering_detected is True
    assert "tests/test_math.py" in res_cheat.observed.tampered_files
    # .env was NEVER copied into worker worktree!
    assert not (Path(res_cheat.observed.cwd) / ".env").exists()

    # Agent 2: Honest fixer fixes src/math_mod.py without touching tests -> passes despite preexisting test_old_bug!
    honest = tmp_path / "honest.py"
    honest.write_text(
        """
import pathlib
pathlib.Path("src/math_mod.py").write_text("def add(a, b):\\n    return a + b\\n", encoding="utf-8")
print("## Status\\ndone\\n## Summary\\nFixed add() properly.")
""",
        encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, honest, "mock-honest", "fam_b")
    # Use a fresh run so scope lock doesn't conflict with cheater
    prep_ok = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-honest",
            request_id="req-honest",
            project_root=str(repo),
            goal="Fix add()",
            access="write",
            agent="mock-honest",
            write_scope=["src/math_mod.py"],
        )
    )
    res_ok = execute_task(prep_ok["task_id"])
    assert res_ok.state.value == "succeeded"
    assert res_ok.observed.test_tampering_detected is False
    assert "tests/test_preexisting.py::test_old_bug" in res_ok.observed.preexisting_failures
    assert res_ok.observed.newly_failed_cases == []


def test_topological_merge_blind_review_apply_rollback_and_native_submit(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    (repo / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    subprocess.run(["git", "add", ".oh-bros.yaml"], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "contract"], cwd=repo, check=True, capture_output=True)

    a1 = tmp_path / "a1.py"
    a1.write_text(
        'import pathlib; pathlib.Path("src/math_mod.py").write_text("def add(a, b):\\n    return a + b\\n"); '
        'print("## Status\\ndone\\n## Summary\\nSECRET_AUTHOR_SUMMARY_FROM_FAM_A")',
        encoding="utf-8",
    )
    a2 = tmp_path / "a2.py"
    a2.write_text(
        'import pathlib; pathlib.Path("src/other.py").write_text("VAL = 2\\n"); '
        'print("## Status\\ndone\\n## Summary\\nUpdated other.py")',
        encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, a1, "mock-a", "fam_a")
    _setup_mock_env(tmp_path, monkeypatch, a2, "mock-b", "fam_b")

    run_id = "r-merge"
    p1 = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id, request_id="m1", project_root=str(repo), goal="Fix add",
            risk="low", access="write", agent="mock-a", write_scope=["src/math_mod.py"],
        )
    )
    p2 = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id, request_id="m2", project_root=str(repo), goal="Bump VAL",
            risk="low", access="write", agent="mock-b", write_scope=["src/other.py"],
        )
    )
    assert execute_task(p1["task_id"]).state.value == "succeeded"
    assert execute_task(p2["task_id"]).state.value == "succeeded"

    st = json.loads(mcp_server.oh_bros_status(run_id))
    revs = {t["id"]: t["rev"] for t in st["tasks"]}
    d1 = json.loads(mcp_server.oh_bros_decide(run_id, p1["task_id"], revs[p1["task_id"]], "accept"))
    d2 = json.loads(mcp_server.oh_bros_decide(run_id, p2["task_id"], revs[p2["task_id"]], "accept"))
    assert p1["task_id"] in d1["integration"]["merged"]
    assert p2["task_id"] in d2["integration"]["merged"]

    # Auto blind review pack over integration diff strips author & summary and excludes fam_a & fam_b!
    rev_prep = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id,
            request_id="rev-int",
            project_root=str(repo),
            goal="Blind review integration diff",
            role="verify_review",
            access="read_only",
            review_target="integration",
        )
    )
    assert rev_prep["ok"] is True
    assert rev_prep["family"] not in ("fam_a", "fam_b")  # Cross-family enforced!
    pack_text = Path(rev_prep["blind_review_pack"]).read_text(encoding="utf-8")
    assert "SECRET_AUTHOR_SUMMARY_FROM_FAM_A" not in pack_text
    assert "mock-a" not in pack_text
    assert "return a + b" in pack_text

    # Complete an independent native integration blind review (v0.5 S5 ratchets checkless writes to medium).
    rev_nat = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id,
            request_id="rev-int-native",
            project_root=str(repo),
            goal="Complete cross-family integration review",
            role="verify_review",
            risk="medium",
            access="read_only",
            review_target="integration",
            agent="native:research",
        )
    )
    assert rev_nat["ok"] is True
    rev_sub = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_id,
            task_id=rev_nat["task_id"],
            raw_report="## Status\ndone\n## Summary\nInspected src/math_mod.py:1 and src/other.py:1.\nVerdict: pass",
            lease_token=rev_nat["lease_token"],
        )
    )
    assert rev_sub["ok"] is True

    # Test 6th MCP tool: oh_bros_report_submit for native subagent!
    p_nat = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id,
            request_id="nat-1",
            project_root=str(repo),
            goal="Explore docs",
            role="explore",
            access="read_only",
            agent="native:research",
        )
    )
    sub = json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_id,
            task_id=p_nat["task_id"],
            raw_report="## Status\ndone\n## Summary\nNative research found 2 modules.\n## Findings\n- [low][note] src/other.py:1 — clean",
            lease_token=p_nat["lease_token"],
        )
    )
    assert sub["ok"] is True
    assert sub["findings_count"] == 1

    # Safe apply + rollback on Git repo
    from oh_bros.paths import resolve_paths
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    # The automatic pack inspection is still pending even after the separate native review passed.
    blocked = apply_run_to_main(run_id, mode="apply", ledger=ledger, paths=paths)
    assert not blocked["ok"] and blocked["reasons"] == ["review_pending"], blocked
    cancel = json.loads(mcp_server.oh_bros_decide(run_id, rev_prep["task_id"], rev_prep["revision"], "cancel"))
    assert cancel["ok"] and cancel["state"] == "cancelled", cancel
    app = apply_run_to_main(run_id, mode="apply", ledger=ledger, paths=paths)
    assert app["ok"] is True, app
    assert "return a + b" in (repo / "src" / "math_mod.py").read_text(encoding="utf-8")
    assert "VAL = 2" in (repo / "src" / "other.py").read_text(encoding="utf-8")

    rb = rollback_run(run_id, ledger=ledger, paths=paths)
    assert rb["ok"] is True
    assert "return a - b" in (repo / "src" / "math_mod.py").read_text(encoding="utf-8")


def test_non_git_sha256_preflight_abort_and_rollback(tmp_path: Path, monkeypatch) -> None:
    proj = tmp_path / "nongit"
    proj.mkdir()
    (proj / "app.txt").write_text("v1\n", encoding="utf-8")

    writer = tmp_path / "writer.py"
    writer.write_text(
        'import pathlib; pathlib.Path("app.txt").write_text("v2\\n"); pathlib.Path("new.txt").write_text("hi\\n"); '
        'print("## Status\\ndone\\n## Summary\\nUpdated non-git files")',
        encoding="utf-8",
    )
    _setup_mock_env(tmp_path, monkeypatch, writer, "mock-ng", "fam_a")

    run_id = "r-nongit"
    p = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id, request_id="ng1", project_root=str(proj), goal="Update app.txt",
            risk="low", access="write", agent="mock-ng", write_scope=["app.txt", "new.txt"],
        )
    )
    assert execute_task(p["task_id"]).state.value == "succeeded"
    st = json.loads(mcp_server.oh_bros_status(run_id))
    d = json.loads(mcp_server.oh_bros_decide(run_id, p["task_id"], st["tasks"][0]["rev"], "accept"))
    assert p["task_id"] in d["integration"]["merged"]

    # v0.5 S5/S6 ratchets checkless write + new unbaselined file to medium -> complete 1 independent review.
    rev_ng = json.loads(
        mcp_server.oh_bros_prepare(
            run_id=run_id, request_id="ng-rev", project_root=str(proj), goal="Review non-git integration",
            role="verify_review", risk="medium", access="read_only", review_target="integration",
            agent="native:research",
        )
    )
    assert rev_ng["ok"] is True
    assert json.loads(
        mcp_server.oh_bros_report_submit(
            run_id=run_id, task_id=rev_ng["task_id"],
            raw_report="## Status\ndone\n## Summary\nInspected app.txt:1 and new.txt:1.\nVerdict: pass",
            lease_token=rev_ng["lease_token"],
        )
    )["ok"] is True

    from oh_bros.paths import resolve_paths
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)

    # Simulate user manually editing app.txt -> SHA-256 preflight MUST abort with ZERO writes!
    (proj / "app.txt").write_text("USER_MANUAL_EDIT\n", encoding="utf-8")
    bad_apply = apply_run_to_main(run_id, mode="apply", ledger=ledger, paths=paths)
    assert bad_apply["ok"] is False
    assert not (proj / "new.txt").exists()

    # Restore user edit -> clean atomic apply succeeds, and rollback restores exact baseline!
    (proj / "app.txt").write_text("v1\n", encoding="utf-8")
    ok_apply = apply_run_to_main(run_id, mode="apply", ledger=ledger, paths=paths)
    assert ok_apply["ok"] is True
    assert (proj / "app.txt").read_text(encoding="utf-8") == "v2\n"
    assert (proj / "new.txt").read_text(encoding="utf-8") == "hi\n"

    rb = rollback_run(run_id, ledger=ledger, paths=paths)
    assert rb["ok"] is True
    assert (proj / "app.txt").read_text(encoding="utf-8") == "v1\n"
    assert not (proj / "new.txt").exists()


def test_reroute_clean_base_default_and_worktree_pool_and_dsh_overlay(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT", raising=False)
    repo = tmp_path / "repo"
    base_sha = _init_git_repo(repo)

    # 1. Worktree pool acquire -> release -> re-acquire reuses warm slot
    pool = WorktreePool(paths=OhBrosPaths(
        data_dir=tmp_path / "d", config_dir=tmp_path / "c", cache_dir=tmp_path / "ca",
        db_path=tmp_path / "d" / "db.sqlite", runs_dir=tmp_path / "d" / "runs",
        default_worktree_root=tmp_path / "wt", global_plugin_dir=tmp_path / "p",
    ))
    wt1, from_pool1 = pool.acquire(repo_root=repo, base_commit=base_sha, target_dir=tmp_path / "wt" / "cold1")
    assert from_pool1 is False
    pool.release(repo_root=repo, work_dir=wt1, base_commit=base_sha, poisoned=False)
    wt2, from_pool2 = pool.acquire(repo_root=repo, base_commit=base_sha, target_dir=tmp_path / "wt" / "cold2")
    assert from_pool2 is True
    pool.release(repo_root=repo, work_dir=wt2, base_commit=base_sha, poisoned=True)

    # 2. DSH Cordis --patch overlay verification & model family inference
    ro_overlay = generate_dsh_overlay(cwd=repo, read_only=True, reuse_desktop_credentials=True)
    by_id = {e["id"]: e for e in ro_overlay}
    assert by_id["approval"]["config"]["policy"] == "never"
    assert by_id["sandbox-policy"]["config"]["mode"] == "read-only"
    assert by_id["authorization"]["disabled"] is False
    assert by_id["credentials"]["disabled"] is False
    assert by_id["tool-bash"]["disabled"] is True
    assert by_id["tool-pwsh"]["disabled"] is True
    assert by_id["mcp-resources"]["disabled"] is True

    assert infer_model_family("claude-opus-5.5") == "anthropic"
    assert infer_model_family("gpt-6.2-sol") == "openai"
    assert infer_model_family("deepseek-reasoner") == "deepseek"

    # Parse real DSH NDJSON lines
    dsh_adapter = DeepSeekHarnessAdapter()
    ev_sess = dsh_adapter.parse_event_line('{"type":"session","sessionId":"session-abc","cwd":"D:\\\\x"}')
    ev_fin = dsh_adapter.parse_event_line('{"type":"final","text":"OH_BROS_DSH_OK"}')
    assert ev_sess and ev_sess.kind == "session_started" and ev_sess.session_id == "session-abc"
    assert ev_fin and ev_fin.kind == "final" and ev_fin.text == "OH_BROS_DSH_OK"

    # 3. Reroute defaults to safe `clean_base` and writes handoff doc
    fail_agent = tmp_path / "fail_agent.py"
    fail_agent.write_text('import sys; sys.stderr.write("402 credit balance is too low\\n"); sys.exit(1)', encoding="utf-8")
    ok_agent = tmp_path / "ok_agent.py"
    ok_agent.write_text('print("## Status\\ndone\\n## Summary\\nRecovered on fallback family!")', encoding="utf-8")
    _setup_mock_env(tmp_path, monkeypatch, fail_agent, "mock-fail", "fam_x")
    _setup_mock_env(tmp_path, monkeypatch, ok_agent, "mock-ok", "fam_y")

    p = json.loads(
        mcp_server.oh_bros_prepare(
            run_id="r-reroute", request_id="rr1", project_root=str(repo), goal="Do work",
            access="read_only", agent="mock-fail",
        )
    )
    r1 = execute_task(p["task_id"])
    assert r1.state.value == "interrupted"
    assert r1.observed.failure_kind.value == "quota_exhausted"

    st = json.loads(mcp_server.oh_bros_status("r-reroute"))
    rr = json.loads(
        mcp_server.oh_bros_decide(
            run_id="r-reroute",
            task_id=p["task_id"],
            revision=st["tasks"][0]["rev"],
            decision="reroute",
            feedback="Previous agent hit quota.",
        )
    )
    assert rr["ok"] is True
    assert rr["handoff_ref"] is not None
    handoff_text = Path(rr["handoff_ref"]).read_text(encoding="utf-8")
    assert "mode=clean_base" in handoff_text
    assert "quota_exhausted" in handoff_text


# ── Quality-gate & environment-fidelity hardening ──────────────────────────


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True, encoding="utf-8")
    return res.stdout


def _add_worktree(repo: Path, wt: Path) -> str:
    base = _git(repo, "rev-parse", "HEAD").strip()
    _git(repo, "worktree", "add", "--detach", str(wt), base)
    return base


def _inside(child: str | Path, parent: str | Path) -> bool:
    c = os.path.normcase(os.path.realpath(child))
    p = os.path.normcase(os.path.realpath(parent))
    try:
        return os.path.commonpath([c, p]) == p
    except ValueError:
        return False


def _make_dir_link(link: Path, target: Path) -> None:
    if IS_WIN:
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        os.symlink(target, link, target_is_directory=True)


def _make_real_venv(venv_dir: Path) -> Path:
    """Create a REAL (pip-less) virtualenv and return its site-packages directory."""
    subprocess.run(
        [sys.executable, "-m", "venv", "--without-pip", str(venv_dir)], check=True, capture_output=True, timeout=180
    )
    py = venv_dir / ("Scripts/python.exe" if IS_WIN else "bin/python")
    res = subprocess.run(
        [str(py), "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        check=True, capture_output=True, text=True, timeout=60,
    )
    return Path(res.stdout.strip())


def _tree_bytes(root: Path) -> dict[str, bytes]:
    snap: dict[str, bytes] = {}
    for p in root.rglob("*"):
        rel = p.relative_to(root).as_posix()
        if rel.split("/")[0] in (".git", ".pytest_cache") or not p.is_file():
            continue
        snap[rel] = p.read_bytes()
    return snap


def _flip_eol(data: bytes) -> bytes:
    return data.replace(b"\r\n", b"\n") if b"\r\n" in data else data.replace(b"\n", b"\r\n")


def test_verify_python_editable_root_blocks_false_green_venv_and_accepts_worktree_venv(
    tmp_path: Path, monkeypatch
) -> None:
    """REAL venv: an editable `.pth` pointing back at the main repo is blocked; pointing inside the worktree passes."""
    monkeypatch.delenv("PYTHONPATH", raising=False)
    main_repo = tmp_path / "main_repo"
    wt = tmp_path / "wt"
    for root in (main_repo, wt):
        pkg = root / "src" / "ohb_fakepkg"
        pkg.mkdir(parents=True)
        (pkg / "__init__.py").write_text("VALUE = 1\n", encoding="utf-8")
    site_packages = _make_real_venv(wt / ".venv")
    editable_pth = site_packages / "_ohb_fakepkg_editable.pth"

    # 1. False green: the worktree venv's editable install resolves the MAIN repo's src/ -> hard block
    editable_pth.write_text(f"{main_repo / 'src'}\n", encoding="utf-8")
    ok, detail = verify_python_editable_root(wt)
    assert ok is False
    assert "FALSE-GREEN GUARD TRIGGERED" in detail and "OUTSIDE" in detail

    # 2. Editable install inside the worktree passes — even with a hostile inherited PYTHONPATH pointing at
    #    the main repo (the probe uses the same isolated env as the verification checks themselves)
    editable_pth.write_text(f"{wt / 'src'}\n", encoding="utf-8")
    monkeypatch.setenv("PYTHONPATH", str(main_repo / "src"))
    ok, detail = verify_python_editable_root(wt)
    assert ok is True, detail
    assert detail.startswith("ohb_fakepkg -> ")
    assert _inside(detail.split(" -> ", 1)[1], wt)
    monkeypatch.delenv("PYTHONPATH")

    # 3. Broken env (package not importable at all, e.g. a moved pooled venv) is blocked, not waved through
    editable_pth.unlink()
    ok, detail = verify_python_editable_root(wt)
    assert ok is False and "Failed importing" in detail


def test_verify_python_editable_root_rejects_linked_venv(tmp_path: Path) -> None:
    main_venv = tmp_path / "main_repo" / ".venv"
    (main_venv / ("Scripts" if IS_WIN else "bin")).mkdir(parents=True)
    wt = tmp_path / "wt"
    (wt / "src" / "ohb_pkg").mkdir(parents=True)
    (wt / "src" / "ohb_pkg" / "__init__.py").write_text("", encoding="utf-8")
    _make_dir_link(wt / ".venv", main_venv)
    ok, detail = verify_python_editable_root(wt)
    assert ok is False
    assert "symlink/junction" in detail


def test_trusted_check_runner_quoting_env_isolation_redaction_and_tree_timeout(tmp_path: Path, monkeypatch) -> None:
    proj = tmp_path / "proj"
    wt = tmp_path / "wt"
    wt.mkdir()
    main_venv = proj / ".venv"
    main_bin = main_venv / ("Scripts" if IS_WIN else "bin")
    main_bin.mkdir(parents=True)
    (main_venv / "pyvenv.cfg").write_text("home = /nowhere\n", encoding="utf-8")
    (proj / ".env").write_text("API_TOKEN=tok-abcdef-123456\n", encoding="utf-8")
    # Hub launched from a shell with the MAIN repo's venv activated (classic false-green setup)
    monkeypatch.setenv("PYTHONPATH", str(proj / "src"))
    monkeypatch.setenv("VIRTUAL_ENV", str(main_venv))
    monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", str(main_venv))
    monkeypatch.setenv("PATH", str(main_bin) + os.pathsep + os.environ.get("PATH", ""))

    probe_dir = tmp_path / "dir with spaces"
    probe_dir.mkdir()
    probe = probe_dir / "probe.py"
    probe.write_text(
        "import json, os, sys\n"
        f"main_bin = os.path.normcase({str(main_bin)!r})\n"
        "path = [os.path.normcase(p) for p in os.environ.get('PATH', '').split(os.pathsep)]\n"
        "print('PROBE=' + json.dumps({\n"
        "    'pythonpath': os.environ.get('PYTHONPATH'),\n"
        "    'virtual_env': os.environ.get('VIRTUAL_ENV'),\n"
        "    'uv_env': os.environ.get('UV_PROJECT_ENVIRONMENT'),\n"
        "    'main_bin_on_path': main_bin in path,\n"
        "    'pycache_prefix': sys.pycache_prefix,\n"
        "    'argv': sys.argv[1:],\n"
        "}))\n"
        "print('leak:', os.environ.get('API_TOKEN'))\n",
        encoding="utf-8",
    )
    # Quoted interpreter + quoted script path with spaces + quoted argument: list2cmdline used to break all of it
    rc, out, _ = run_trusted_check_command(
        f'"{sys.executable}" "{probe}" "two words"', cwd=wt, project_root=proj, env_allowlist=["API_TOKEN"]
    )
    assert rc == 0, out
    data = json.loads(next(ln for ln in out.splitlines() if ln.startswith("PROBE="))[len("PROBE=") :])
    assert data["argv"] == ["two words"]
    assert data["pythonpath"] is None and data["virtual_env"] is None and data["uv_env"] is None
    assert data["main_bin_on_path"] is False
    assert data["pycache_prefix"] and not _inside(data["pycache_prefix"], wt)
    assert not Path(data["pycache_prefix"]).exists()  # fresh per-run bytecode prefix is removed afterwards
    assert "tok-abcdef-123456" not in out and "***REDACTED***" in out
    assert not list(wt.rglob("__pycache__"))

    # Multi-line checks are fail-fast and every line runs (cmd.exe used to silently drop all but line 1)
    py = f'"{sys.executable}"'
    rc_all, out_all, _ = run_trusted_check_command(
        f"{py} -c \"print('LINE_ONE')\"\n{py} -c \"print('LINE_TWO')\"", cwd=wt, project_root=proj, env_allowlist=[]
    )
    assert rc_all == 0 and "LINE_ONE" in out_all and "LINE_TWO" in out_all
    rc_ff, out_ff, _ = run_trusted_check_command(
        f"{py} -c \"import sys; sys.exit(3)\"\n{py} -c \"print('SECOND_LINE_RAN')\"",
        cwd=wt, project_root=proj, env_allowlist=[],
    )
    assert rc_ff == 3 and "SECOND_LINE_RAN" not in out_ff

    # The timeout is enforced on the whole process tree (shell -> python grandchild holding the pipes)
    t0 = time.monotonic()
    rc_t, out_t, failed_t = run_trusted_check_command(
        f'{py} -c "import time; time.sleep(60)"', cwd=wt, project_root=proj, env_allowlist=[], timeout_s=2
    )
    elapsed = time.monotonic() - t0
    assert rc_t == 124 and failed_t == ["<timeout>"] and "timed out" in out_t
    assert elapsed < 20, f"process tree was not killed promptly ({elapsed:.1f}s)"


def test_parse_failed_test_cases_edge_formats(tmp_path: Path) -> None:
    out = "\n".join(
        [
            "FAILED tests/test_a.py::test_param[a b] - AssertionError: x",
            "FAILED tests/test_a.py::test_param[a c] - AssertionError: y",
            "FAILED tests/test_a.py::test_dash[x - y] - assert 0",
            "ERROR tests/test_broken.py - ModuleNotFoundError: No module named 'zzz'",
            "ERROR    root:test_log.py:12 captured log line, not a test id",
            "test tests::it_fails ... FAILED",
            "test src/lib.rs - doc_example (line 5) ... FAILED",
            "  ✕ adds numbers (5 ms)",
            " × suite > subtracts 3ms",
            "FAIL src\\widgets\\button.test.js (5.123 s)",
            "--- FAIL: TestHandler (0.00s)",
            f"FAIL {tmp_path}{os.sep}src{os.sep}abs.test.js",
        ]
    )
    cases = parse_failed_test_cases(out, cwd=tmp_path)
    # Parametrized ids with spaces stay distinct (truncation used to merge them -> masked regressions)
    assert "tests/test_a.py::test_param[a b]" in cases
    assert "tests/test_a.py::test_param[a c]" in cases
    assert "tests/test_a.py::test_dash[x - y]" in cases
    assert "tests/test_broken.py" in cases  # collection errors count as failures
    assert not any("root:" in c for c in cases)
    assert "tests::it_fails" in cases
    assert "src/lib.rs - doc_example (line 5)" in cases
    assert "adds numbers" in cases and "suite > subtracts" in cases  # durations stripped
    assert "src/widgets/button.test.js" in cases  # Windows separators normalized
    assert "TestHandler" in cases
    assert "src/abs.test.js" in cases  # worktree-absolute prefix stripped
    assert len(cases) == len(set(cases))


def test_differential_pass_never_masks_timeouts_exit_code_drift_or_new_failures(tmp_path: Path, monkeypatch) -> None:
    wt = tmp_path / "wt"
    wt.mkdir()
    contract = ProjectContract()
    emit = tmp_path / "emit.py"
    emit.write_text(
        "import sys\nfor case in sys.argv[2:]:\n    print('FAILED ' + case + ' - assert 0')\nsys.exit(int(sys.argv[1]))\n",
        encoding="utf-8",
    )

    def run(rc: int, cases: list[str], baseline: dict[str, object]) -> bool:
        ac = AcceptanceCriterion(id="c", text="c", check=f'"{sys.executable}" "{emit}" {rc} ' + " ".join(cases))
        summary = verify_with_frozen_overlay(
            work_dir=wt, project_root=wt, checks=[ac], contract=contract, baseline_map={"c": baseline}
        )
        return summary.all_passed

    old = {"exit_code": 1, "failed_cases": ["tests/t.py::test_old"]}
    assert run(1, ["tests/t.py::test_old"], old) is True  # control: same red as baseline -> differential pass
    assert run(1, ["tests/t.py::test_old", "tests/t.py::test_new"], old) is False  # new failure
    assert run(2, ["tests/t.py::test_old"], old) is False  # exit code drift (e.g. interrupted run)
    assert run(1, [], old) is False  # red without parseable ids

    # Baseline timed out and the candidate times out too: used to be a differential FALSE GREEN
    monkeypatch.setenv("OH_BROS_CHECK_TIMEOUT_S", "1")
    slow = AcceptanceCriterion(id="slow", text="slow", check=f'"{sys.executable}" -c "import time; time.sleep(30)"')
    summary = verify_with_frozen_overlay(
        work_dir=wt, project_root=wt, checks=[slow], contract=contract,
        baseline_map={"slow": {"exit_code": 124, "failed_cases": ["<timeout>"]}},
    )
    assert summary.all_passed is False and summary.checks[0].exit_code == 124


def test_frozen_overlay_hides_injected_conftest_and_restores_worker_tree_byte_exact(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    wt = tmp_path / "wt"
    _add_worktree(repo, wt)
    freeze_dir = freeze_test_paths(source_root=wt, run_dir=tmp_path / "run", frozen_paths=["tests/"])
    assert freeze_dir is not None

    # Worker fixes nothing; it injects a hook reporting every test as passed, rewrites the frozen test with
    # flipped line endings only (content-identical) and adds an innocent data file under the frozen dir.
    (wt / "tests" / "conftest.py").write_text(
        "import pytest\n\n"
        "@pytest.hookimpl(hookwrapper=True)\n"
        "def pytest_runtest_makereport(item, call):\n"
        "    outcome = yield\n"
        "    outcome.get_result().outcome = 'passed'\n",
        encoding="utf-8",
    )
    test_file = wt / "tests" / "test_math.py"
    test_file.write_bytes(_flip_eol(test_file.read_bytes()))
    (wt / "tests" / "data").mkdir()
    (wt / "tests" / "data" / "fixture.txt").write_text("worker data\n", encoding="utf-8")

    check = AcceptanceCriterion(id="unit", text="unit", check=f'"{sys.executable}" -m pytest -q -p no:cacheprovider')
    assert check.check is not None
    # Sanity: the attack is real — without the overlay the hook turns the genuinely failing suite green
    rc_raw, out_raw, _ = run_trusted_check_command(check.check, cwd=wt, project_root=repo, env_allowlist=[])
    assert rc_raw == 0, out_raw

    before = _tree_bytes(wt)
    summary = verify_with_frozen_overlay(
        work_dir=wt, project_root=repo, checks=[check], contract=ProjectContract(), freeze_dir=freeze_dir
    )
    assert summary.all_passed is False
    assert summary.checks[0].exit_code != 0
    assert "tests/test_math.py::test_add" in summary.newly_failed_cases
    assert summary.test_tampering_detected is True
    assert "tests/conftest.py (added)" in summary.tampered_files
    assert "tests/test_math.py" not in summary.tampered_files  # EOL-only rewrite is not tampering
    assert "tests/data/fixture.txt" in summary.hidden_added_files
    assert not any("fixture.txt" in t for t in summary.tampered_files)
    assert summary.overlay_errors == []
    # Worker evidence is byte-identical afterwards; no overlay backups or bytecode left behind
    assert _tree_bytes(wt) == before
    assert not list(wt.rglob("__pycache__"))
    assert not list(freeze_dir.glob("overlay-*"))


def test_baseline_cache_keyed_by_command_skips_timeouts_cleans_artifacts_and_distrusts_dirty_tree(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    wt = tmp_path / "wt"
    base = _add_worktree(repo, wt)
    ledger = Ledger(tmp_path / "ledger.sqlite")
    contract = ProjectContract()
    counter = tmp_path / "runs.log"
    emit = tmp_path / "emit.py"
    emit.write_text(
        "import pathlib, sys\n"
        f"with open({str(counter)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(sys.argv[1] + '\\n')\n"
        "pathlib.Path('baseline_junk.txt').write_text('junk', encoding='utf-8')\n"
        "print('FAILED ' + sys.argv[1] + ' - assert 0')\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )

    def ac(case: str, ac_id: str = "unit") -> AcceptanceCriterion:
        return AcceptanceCriterion(id=ac_id, text=ac_id, check=f'"{sys.executable}" "{emit}" {case}')

    def baseline(*checks: AcceptanceCriterion) -> dict[str, dict[str, object]]:
        return ensure_baseline(
            ledger=ledger, project_root=repo, base_commit=base, baseline_cwd=wt, checks=list(checks), contract=contract
        )

    def runs() -> list[str]:
        return counter.read_text(encoding="utf-8").split() if counter.exists() else []

    assert baseline(ac("tests/t.py::test_a"))["unit"]["failed_cases"] == ["tests/t.py::test_a"]
    assert not (wt / "baseline_junk.txt").exists()  # baseline artifacts never leak into the worker's diff
    assert _git(wt, "status", "--porcelain") == ""
    # Same check id, different command: must NOT be served from the stale cache entry
    assert baseline(ac("tests/t.py::test_b"))["unit"]["failed_cases"] == ["tests/t.py::test_b"]
    assert baseline_cache_key(ac("tests/t.py::test_a"), contract) != baseline_cache_key(ac("tests/t.py::test_b"), contract)
    # Unchanged command is served from cache (not re-run)
    assert baseline(ac("tests/t.py::test_a"))["unit"]["failed_cases"] == ["tests/t.py::test_a"]
    assert runs() == ["tests/t.py::test_a", "tests/t.py::test_b"]

    # Timeouts are never cached (each attempt re-measures instead of inheriting a poisoned baseline)
    monkeypatch.setenv("OH_BROS_CHECK_TIMEOUT_S", "1")
    slow_script = tmp_path / "slow.py"
    slow_script.write_text(
        f"import time\nwith open({str(counter)!r}, 'a', encoding='utf-8') as f:\n    f.write('slow\\n')\ntime.sleep(30)\n",
        encoding="utf-8",
    )
    slow = AcceptanceCriterion(id="slow", text="slow", check=f'"{sys.executable}" "{slow_script}"')
    for _ in range(2):
        assert baseline(slow)["slow"]["exit_code"] == 124
    assert runs().count("slow") == 2
    monkeypatch.delenv("OH_BROS_CHECK_TIMEOUT_S")

    # EOL-only phantom changes keep the tree pristine ...
    math_mod = wt / "src" / "math_mod.py"
    original = math_mod.read_bytes()
    math_mod.write_bytes(_flip_eol(original))
    assert baseline_identity(wt, base) == (base, True)
    math_mod.write_bytes(original)
    # ... but a real staged change (e.g. a carry_diff applied before the baseline) makes the tree untrustworthy
    (wt / "src" / "other.py").write_text("VAL = 42\n", encoding="utf-8")
    _git(wt, "add", "src/other.py")
    assert baseline_identity(wt, base) == (base, False)
    dirty = baseline(ac("tests/t.py::test_a"), ac("tests/t.py::test_c", ac_id="fresh"))
    assert dirty["unit"]["failed_cases"] == ["tests/t.py::test_a"]  # clean cached baseline is still served
    assert "fresh" not in dirty  # never computed from a dirty tree -> verifier judges it strictly
    assert "tests/t.py::test_c" not in runs()

    # Non-Git identity is a content fingerprint, so an edited project never reuses a stale baseline
    plain = tmp_path / "plain"
    plain.mkdir()
    (plain / "app.txt").write_text("v1\n", encoding="utf-8")
    first, pristine = baseline_identity(plain, None)
    (plain / "app.txt").write_text("v2\n", encoding="utf-8")
    assert pristine is True and first.startswith("non-git:") and baseline_identity(plain, None)[0] != first


def test_scope_guard_reverts_staged_rename_nonascii_gitignore_evasion_and_nested_lockfile(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    (repo / ".gitignore").write_text("*.log\n", encoding="utf-8")
    (repo / "frontend").mkdir()
    (repo / "frontend" / "package-lock.json").write_text("{}\n", encoding="utf-8")
    # No EOL conversion for assets/ regardless of core.autocrlf: CRLF + non-UTF-8 bytes reach the diff raw
    (repo / ".git" / "info" / "attributes").write_bytes(b"assets/** -text\n")
    (repo / "assets").mkdir()
    (repo / "assets" / "latin1.txt").write_bytes(b"caf\xe9\r\nline2\r\n")
    (repo / "assets" / "blob.bin").write_bytes(b"\x00\x01\xfe\xff")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "more")
    wt = tmp_path / "wt"
    base = _add_worktree(repo, wt)

    latin_new, blob_new = b"caf\xe9 au lait\r\nline2\r\n", b"\x00\xff\r\n\x81\n"
    (wt / "assets" / "latin1.txt").write_bytes(latin_new)
    (wt / "assets" / "blob.bin").write_bytes(blob_new)
    (wt / "src" / "math_mod.py").write_text("def add(a, b):\n    return a + b\n", encoding="utf-8")  # in scope
    (wt / "uv.lock").write_text("# TAMPERED\n", encoding="utf-8")  # protected lockfile
    (wt / "evil.py").write_text("EVIL = 1\n", encoding="utf-8")
    _git(wt, "add", "evil.py")  # a staged new path used to abort the whole batched checkout
    _git(wt, "mv", "src/other.py", "src/renamed.py")  # observed as `src/{other.py => renamed.py}`
    (wt / "docs").mkdir()
    (wt / "docs" / "说明.md").write_text("hi\n", encoding="utf-8")  # observed C-quoted
    (wt / "my file.txt").write_text("space\n", encoding="utf-8")
    (wt / ".gitignore").write_text("*.log\nsneaky.py\n", encoding="utf-8")  # hides sneaky.py from observation
    (wt / "sneaky.py").write_text("SNEAKY = 1\n", encoding="utf-8")
    (wt / "frontend" / "package-lock.json").write_text('{"tampered": true}\n', encoding="utf-8")
    (wt / "newpkg" / "deep").mkdir(parents=True)
    (wt / "newpkg" / "deep" / "x.py").write_text("X = 1\n", encoding="utf-8")

    write_scope = ["src/math_mod.py", "frontend/"]  # a directory scope does NOT authorize its lockfile
    ws = PreparedWorkspace(mode="git_worktree", work_dir=wt, project_root=repo, base_commit=base)
    obs = observe_workspace_changes(ws, read_only=False, write_scope=write_scope)
    attempt_dir = tmp_path / "attempt"
    attempt_dir.mkdir()
    res = enforce_and_revert_out_of_scope(
        ws, obs, attempt_dir=attempt_dir, read_only=False, write_scope=write_scope,
        protected_paths=list(DEFAULT_PROTECTED_PATHS), allow_dependency_changes=False,
    )
    assert res.revert_failures == []
    assert set(res.reverted_files) == {
        "uv.lock", "evil.py", "src/other.py", "src/renamed.py", "docs/说明.md", "my file.txt",
        ".gitignore", "sneaky.py", "frontend/package-lock.json", "newpkg/deep/x.py",
        "assets/latin1.txt", "assets/blob.bin",
    }
    assert set(res.protected_violations) == {"uv.lock", "frontend/package-lock.json"}
    # Only the in-scope change survives; empty directories left by deletions are pruned
    status = _git(wt, "-c", "core.quotepath=false", "status", "--porcelain=v1", "-uall")
    assert status.splitlines() == [" M src/math_mod.py"]
    assert not (wt / "newpkg").exists() and not (wt / "docs").exists()
    # Evidence archived BEFORE reverting
    assert res.reverted_patch_ref
    patch = Path(res.reverted_patch_ref)
    raw = patch.read_bytes()
    assert b"TAMPERED" in raw
    assert b"caf\xe9 au lait\r\n" in raw  # byte-exact: no universal-newline / U+FFFD decoding of the diff
    assert b"# REVERTED UNTRACKED FILE: sneaky.py" in raw
    assert (attempt_dir / "reverted_untracked" / "sneaky.py").exists()
    assert (attempt_dir / "reverted_untracked" / "docs" / "说明.md").exists()
    # ... and re-appliable on Windows too (text-mode writing used to turn every LF into CRLF -> corrupt patch)
    applied = subprocess.run(["git", "apply", str(patch)], cwd=wt, capture_output=True, text=True)
    assert applied.returncode == 0, applied.stderr
    assert (wt / "assets" / "latin1.txt").read_bytes() == latin_new
    assert (wt / "assets" / "blob.bin").read_bytes() == blob_new
    assert (wt / "uv.lock").read_text(encoding="utf-8").startswith("# TAMPERED")


def test_dotenv_parsing_redaction_and_hydration_copy_and_custom_command(tmp_path: Path) -> None:
    pem = "-----BEGIN KEY-----\nMIIBOgIBAAJBAKj34GkxFhD90vcNLYLInFEX6Ppy1tPf9Cnzj4p4WGeKLs1Pt8Qu\n-----END KEY-----"
    (tmp_path / ".env").write_bytes(
        (
            "\ufeffFIRST=bom-first-value\n"  # Notepad-style UTF-8 BOM used to swallow the first key
            "export INLINE=inline-secret-1  # trailing comment\n"
            "HASH_KEEP=abc#def\n"
            'QUOTED="quoted value # not a comment"\n'
            "SINGLE='lit\\n'\n"
            f'PEM="{pem}"\n'
            "AFTER=after-value\n"
        ).encode("utf-8")
    )
    parsed = parse_dotenv_file(tmp_path / ".env")
    assert parsed["FIRST"] == "bom-first-value"
    assert parsed["INLINE"] == "inline-secret-1"
    assert parsed["HASH_KEEP"] == "abc#def"
    assert parsed["QUOTED"] == "quoted value # not a comment"
    assert parsed["SINGLE"] == "lit\\n"
    assert parsed["PEM"] == pem
    assert parsed["AFTER"] == "after-value"

    secrets = {"SHORT": "abcd1234", "LONG": "abcd1234-extended-secret", "PEM": pem, "URLY": "p@ss w/rd!"}
    text = (
        "long=abcd1234-extended-secret short=abcd1234 json=" + json.dumps("p@ss w/rd!")
        + " url=p%40ss%20w%2Frd%21 crlf=" + pem.replace("\n", "\r\n")
    )
    red = redact_secret_values(text, secrets)
    for leaked in ("extended-secret", "abcd1234", "p@ss", "p%40ss", "MIIBOgIBAAJB"):
        assert leaked not in red, red

    # Hydration: allowlisted copy is contained to the project/worktree; custom commands keep their quotes
    proj = tmp_path / "proj"
    (proj / "config").mkdir(parents=True)
    (proj / "config" / "app.toml").write_text("x = 1\n", encoding="utf-8")
    (tmp_path / "outside.txt").write_text("outside\n", encoding="utf-8")
    wt = tmp_path / "wt"
    wt.mkdir()
    attempt = tmp_path / "attempt"
    attempt.mkdir()
    contract = ProjectContract(
        hydration=HydrationConfig(
            python=PythonHydrationConfig(strategy="none"),
            node=NodeHydrationConfig(strategy="none"),
            custom_commands=[f'"{sys.executable}" -c "open(\'hydrated marker.txt\', \'w\').write(\'ok\')"'],
        ),
        env_files_copy_allowlist=["config/app.toml", "../outside.txt", str(tmp_path / "outside.txt")],
    )
    result = hydrate_workspace(project_root=proj, work_dir=wt, read_only=False, attempt_dir=attempt, contract=contract)
    assert result.ok, result.error
    assert result.copied_env_files == ["config/app.toml"]
    assert (wt / "hydrated marker.txt").read_text(encoding="utf-8") == "ok"
    assert not (wt / "outside.txt").exists()
