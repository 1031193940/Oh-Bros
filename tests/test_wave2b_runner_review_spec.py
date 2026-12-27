"""Wave 2B T2-3 executable contracts (AC2-3.1 through AC2-3.4).

New production symbols are resolved lazily (`getattr`) so `--collect-only` stays clean while the
baseline fails RED. Hermetic: tmp roots from conftest, mock CLI workers, no live model traffic.
"""

from __future__ import annotations

import inspect
import json
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from oh_bros import runner
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    FailureKind,
    ModeProbeResult,
    RiskLevel,
    TaskBrief,
    TaskRole,
    TaskState,
)
from oh_bros.discovery import engine as discovery
from oh_bros.paths import resolve_paths
from oh_bros.quality import blind_review, verifier
from oh_bros.quality.blind_review import build_blind_review_pack, compute_spec_digest
from oh_bros.quality.handoff import build_reroute_handoff
from oh_bros.routing import circuit_breaker
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, mode_breaker_key
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import project_contract as project
from test_windows_sandbox_policy import _RecordedWorker, _agent

RUN = "r-wave2b"
HEX64 = re.compile(r"[0-9a-f]{64}")


# ── Hermetic fixtures ───────────────────────────────────────────────────────


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", *args], cwd=repo, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return done.stdout.strip()


def _project(tmp_path: Path, *, git: bool = False, config: dict | None = None) -> Path:
    project_root = tmp_path / "project"
    (project_root / "src").mkdir(parents=True)
    (project_root / "tests").mkdir()
    (project_root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (project_root / "tests" / "test_app.py").write_text("def test_ok():\n    assert True\n", encoding="utf-8")
    merged = {"version": 1, "hydration": {"mode": "none"}}
    merged.update(config or {})
    (project_root / ".oh-bros.yaml").write_text(yaml.safe_dump(merged), encoding="utf-8")
    if git:
        for args in (("init",), ("config", "user.name", "Spec"), ("config", "user.email", "spec@example.invalid"),
                     ("config", "core.autocrlf", "false")):
            _git(project_root, *args)
        _git(project_root, "add", "--force", ".")
        _git(project_root, "commit", "-m", "fixture")
    return project_root


def _prepare(project_root: Path, brief: TaskBrief, request_id: str, *, agent=None):
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    agent = agent or _agent("codex")
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id=request_id, project_root=str(project_root), brief=brief,
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    return paths, ledger, str(row["task_id"])


def _set_result(ledger: Ledger, task_id: str, observed: dict) -> None:
    conn = sqlite3.connect(str(ledger.db_path))
    try:
        conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps({"observed": observed}), task_id))
        conn.commit()
    finally:
        conn.close()


def _write_diff(root: Path, rel: str, data: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(data, encoding="utf-8")
    return path


class _RecordingWatchdog:
    in_tool_call = False
    calls: list[dict] = []

    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs

    def check(self):
        return False, ""

    def mark_event(self, **kwargs) -> None:
        type(self).calls.append(kwargs)


class _IdleWatchdog(_RecordingWatchdog):
    in_tool_call = True

    def check(self):
        return True, "idle_timeout"


# ── AC2-3.1: runner read-only checks, shadowing, wiring, timeout semantics ──


def test_runner_skips_project_frozen_checks_and_path_gates_on_read_only(tmp_path, monkeypatch) -> None:
    fail_cmd = f'"{sys.executable}" fail_check.py'
    project_root = _project(tmp_path, config={"verification": {
        "frozen_checks": [{"id": "frozen-unit", "cmd": fail_cmd, "frozen_paths": ["tests/"]}],
        "path_gates": [{"id": "gate-lint", "cmd": fail_cmd, "paths": ["src/**"]}],
    }})
    (project_root / "fail_check.py").write_text("raise SystemExit(1)\n", encoding="utf-8")
    brief = TaskBrief(
        goal="Explore the code", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY, write_scope=["src/**"],
    )
    paths, _, task_id = _prepare(project_root, brief, "read-only")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([
        {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nlooked"}},
        {"type": "turn.completed"},
    ]))
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert result.observed.checks == []


def test_merge_effective_checks_rejects_same_id_brief_shadowing() -> None:
    merge = getattr(verifier, "merge_effective_checks")
    contract = project.ProjectContract.model_validate({
        "verification": {"frozen_checks": [{"id": "unit", "cmd": "unit", "frozen_paths": ["tests"]}]},
    })
    brief = [AcceptanceCriterion(id="unit", text="manual check only")]
    with pytest.raises(ValueError, match=r"^project_check_id_conflict: unit$"):
        merge(brief, contract, scope_paths=["src/app.py"])


def test_runner_and_native_verify_wire_contract_metadata() -> None:
    from oh_bros import native_verify

    assert runner.merge_effective_checks is native_verify.merge_effective_checks
    for caller in (runner._run_claimed_attempt, native_verify._native_checks_and_frozen):
        source = inspect.getsource(caller)
        assert "merge_effective_checks(" in source
        assert "allow_frozen_path_updates=brief.allow_frozen_path_updates" in source
    runner_source = inspect.getsource(runner)
    for token in (
        "allowed_reparse_targets", "BLIND_REVIEW_MAX_DIFF_CHARS",
        "compute_workspace_diff_sha256", "compute_diff_budget_stats", "budget_violations",
        "diff_budget_exceeded", "integration_state_id", "spec_digest",
    ):
        assert token in runner_source, f"runner.py must wire {token}"
    native_source = inspect.getsource(native_verify)
    for token in (
        "_native_checks_and_frozen(", "allowed_reparse_targets", "compute_workspace_diff_sha256", "compute_diff_budget_stats",
        "budget_violations", "diff_budget_exceeded",
    ):
        assert token in native_source, f"native_verify.py must wire {token}"


def test_runner_forwards_watchdog_call_id(tmp_path, monkeypatch) -> None:
    _RecordingWatchdog.calls = []
    monkeypatch.setattr(runner, "ActivityWatchdog", _RecordingWatchdog)
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Inspect", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY)
    paths, _, task_id = _prepare(project_root, brief, "call-id")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([
        {"type": "item.started", "item": {"type": "command_execution", "id": "call-9"}},
        {"type": "item.completed", "item": {"type": "agent_message", "text": "done"}},
        {"type": "turn.completed"},
    ]))
    runner.execute_task(task_id, paths=paths)
    assert any(call.get("call_id") == "call-9" for call in _RecordingWatchdog.calls)


def test_idle_timeout_is_preserved_for_the_mode_breaker(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(runner, "ActivityWatchdog", _IdleWatchdog)
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Hang", access=AccessMode.WRITE, write_scope=["src/app.py"])
    paths, ledger, task_id = _prepare(project_root, brief, "idle")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([], waiting=True))
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.INTERRUPTED
    assert result.observed.failure_kind == FailureKind.IDLE_TIMEOUT
    breaker = CircuitBreakerManager(Ledger(paths.db_path)).evaluate(mode_breaker_key("codex", "1.2.3", "write"))
    assert breaker.failure_kind == FailureKind.IDLE_TIMEOUT


def test_raw_ndjson_invoke_on_timeout_is_not_tool_degraded(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(runner, "ActivityWatchdog", _IdleWatchdog)
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Hang", access=AccessMode.WRITE, write_scope=["src/app.py"])
    paths, _, task_id = _prepare(project_root, brief, "raw-invoke")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker(
        [{"type": "other", "text": '<invoke name="tool">'}], waiting=True,
    ))
    result = runner.execute_task(task_id, paths=paths)
    assert result.observed.failure_kind == FailureKind.IDLE_TIMEOUT
    assert result.observed.tool_degraded is False


# ── AC2-3.2: usage capture, post-revert diff budget, review binding ──────────


@pytest.mark.parametrize("payload", [
    {"type": "turn.completed", "usage": {"input_tokens": 11, "output_tokens": 7, "cost_usd": 0.25}},
    {"type": "result", "usage": {"input_tokens": 11, "output_tokens": 7}, "total_cost_usd": 0.25},
    {"type": "turn_end", "usage": {"input_tokens": 11, "output_tokens": 7, "cost_usd": 0.25}},
])
def test_runner_captures_tokens_and_cost_from_raw(payload, tmp_path, monkeypatch) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Usage", role=TaskRole.EXPLORE, access=AccessMode.READ_ONLY)
    paths, _, task_id = _prepare(project_root, brief, f"usage-{payload['type']}")
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: _RecordedWorker([payload]))
    observed = runner.execute_task(task_id, paths=paths).observed
    assert (observed.input_tokens, observed.output_tokens) == (11, 7)
    assert observed.cost_usd == pytest.approx(0.25)


@pytest.mark.parametrize("git", [False, True])
def test_runner_enforces_post_revert_diff_budget(git, tmp_path, monkeypatch) -> None:
    project_root = _project(tmp_path, git=git)
    head = _git(project_root, "rev-parse", "HEAD") if git else None
    brief = TaskBrief(
        goal="Oversized change", access=AccessMode.WRITE,
        write_scope=["src/app.py", "src/other.py", "tests/test_app.py"],
        max_changed_lines=2, max_changed_files=1,
    )
    paths, _, task_id = _prepare(project_root, brief, f"budget-{git}")
    frozen_calls: list[dict] = []
    original_freeze = runner.freeze_test_paths

    def record_freeze(**kwargs):
        frozen_calls.append(kwargs)
        return original_freeze(**kwargs)

    monkeypatch.setattr(runner, "freeze_test_paths", record_freeze)

    def spawn(argv, **kwargs):
        work = Path(kwargs["cwd"])
        (work / "src" / "app.py").write_text("A\nB\n", encoding="utf-8")
        (work / "src" / "other.py").write_text("C\n", encoding="utf-8")
        (work / "tests" / "test_app.py").write_text("D\nE\nF\nG\n", encoding="utf-8")
        return _RecordedWorker([
            {"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n## Summary\nbig"}},
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(task_id, paths=paths)
    assert frozen_calls and frozen_calls[0].get("base_commit") == head
    assert result.state == TaskState.FAILED
    assert result.observed.budget_violations
    assert "diff_budget_exceeded" in result.observed.failure_signature
    assert HEX64.fullmatch(result.observed.diff_sha256)


def test_runner_injects_blind_review_pack_and_binds_review_evidence(tmp_path, monkeypatch) -> None:
    project_root = _project(tmp_path, git=True)
    _write_diff(project_root, "src/app.py", "VALUE = 1\n" + "+padding line\n" * 2000 + "+KEEP_MARKER\n")
    brief = TaskBrief(
        goal="Review workspace", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
        review_target="workspace_diff",
    )
    paths, _, task_id = _prepare(project_root, brief, "review-pack")
    prompts: list[str] = []

    def spawn(argv, **kwargs):
        prompts.append(kwargs["stdin_bytes"].decode("utf-8", errors="replace"))
        return _RecordedWorker([
            {
                "type": "item.completed",
                "item": {
                    "type": "agent_message",
                    "text": "## Status\ndone\n## Summary\nInspected src/app.py:1.\nVerdict: pass",
                },
            },
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    observed = runner.execute_task(task_id, paths=paths).observed
    assert prompts and len(prompts[0]) > 24_000 and "KEEP_MARKER" in prompts[0]
    assert observed.review_verdict == "pass"
    assert observed.review_target == "workspace_diff"
    assert len(observed.spec_digest) == 12
    assert HEX64.fullmatch(observed.diff_sha256)
    assert observed.integration_state_id is None or isinstance(observed.integration_state_id, str)


# ── AC2-3.3: blind review 64 KB, metadata, secrets, review_paths, snapshots ─


def test_blind_review_pack_uses_64kb_and_reports_metadata(tmp_path) -> None:
    assert getattr(blind_review, "BLIND_REVIEW_MAX_DIFF_CHARS") == 64_000
    project_root = _project(tmp_path)
    brief = TaskBrief(
        goal="Big diff", access=AccessMode.WRITE, write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="keeps marker", check="check")],
    )
    paths, ledger, task_id = _prepare(project_root, brief, "big-pack")
    artifact = _write_diff(
        tmp_path,
        "diff.patch",
        "diff --git a/src/app.py b/src/app.py\n--- a/src/app.py\n+++ b/src/app.py\n"
        + "+padding line\n" * 2000 + "+KEEP_MARKER_LINE\n" + "+tail line\n" * 4000,
    )
    _set_result(ledger, task_id, {"diff_files": ["src/app.py"], "diff_artifact_ref": str(artifact)})
    pack = build_blind_review_pack(RUN, target=task_id, ledger=ledger, paths=paths)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert "KEEP_MARKER_LINE" in text and len(text) > 40_000
    assert pack.truncated is True and isinstance(pack.omitted_files, list)
    assert pack.spec_digest == compute_spec_digest([brief])
    assert HEX64.fullmatch(pack.diff_sha256)


def test_blind_review_strips_secrets_on_tracked_and_untracked_files(tmp_path) -> None:
    project_root = _project(tmp_path, git=True)
    _write_diff(project_root, ".env", "TRACKED=tracked-secret-value\n")
    _write_diff(project_root, "src/app.py", "VALUE = 2\n")
    _git(project_root, "add", "--force", ".env", "src/app.py")
    _git(project_root, "commit", "-m", "tracked")
    _write_diff(project_root, ".env", "TRACKED=tracked-secret-value\nROTATED=rotated-secret\n")
    _write_diff(project_root, "private.key", "UNTRACKED=untracked-secret-value\n")
    brief = TaskBrief(goal="Review live diff", access=AccessMode.WRITE, write_scope=["src/**"])
    paths, ledger, _ = _prepare(project_root, brief, "secrets")
    text = build_blind_review_pack(RUN, target="workspace_diff", ledger=ledger, paths=paths).pack_path.read_text(
        encoding="utf-8",
    )
    for secret in ("tracked-secret-value", "rotated-secret", "untracked-secret-value", "private.key", ".env"):
        assert secret not in text, secret


def test_blind_review_applies_review_paths(tmp_path) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Review src", access=AccessMode.WRITE, review_paths=["src/**"])
    paths, ledger, task_id = _prepare(project_root, brief, "review-paths")
    artifact = _write_diff(
        tmp_path, "task.patch",
        "diff --git a/src/app.py b/src/app.py\n--- a/src/app.py\n+++ b/src/app.py\n+SRC_CONTENT\n"
        "diff --git a/docs/guide.md b/docs/guide.md\n--- a/docs/guide.md\n+++ b/docs/guide.md\n+DOC_CONTENT\n",
    )
    _set_result(ledger, task_id, {"diff_files": ["src/app.py", "docs/guide.md"], "diff_artifact_ref": str(artifact)})
    pack = build_blind_review_pack(RUN, target=task_id, ledger=ledger, paths=paths)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert "SRC_CONTENT" in text and "DOC_CONTENT" not in text
    assert pack.diff_files_count == 1


def test_blind_review_diffs_non_git_integration_snapshot(tmp_path) -> None:
    project_root = _project(tmp_path)
    brief = TaskBrief(goal="Integration snapshot", access=AccessMode.WRITE)
    paths, ledger, _ = _prepare(project_root, brief, "snapshot")
    integration = tmp_path / "integration"
    _write_diff(integration, "src/app.py", "NEW_SNAPSHOT_LINE\n")
    _write_diff(paths.runs_dir / RUN / "baseline_snapshot", "src/app.py", "OLD_SNAPSHOT_LINE\n")
    conn = sqlite3.connect(str(ledger.db_path))
    try:
        conn.execute("UPDATE runs SET integration_worktree=? WHERE run_id=?", (str(integration), RUN))
        conn.commit()
    finally:
        conn.close()
    pack = build_blind_review_pack(RUN, target="integration", ledger=ledger, paths=paths)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert "+NEW_SNAPSHOT_LINE" in text and pack.diff_files_count >= 1


# ── AC2-3.4: breaker, engine health, router independence, non-Git handoff ───


def test_non_json_lines_keeps_bracketed_error_text() -> None:
    kept = getattr(circuit_breaker, "_non_json_lines")('[ERROR] Invalid API key\n{"a":1}\n[1,2]\n')
    assert kept == "[ERROR] Invalid API key"


class _NullAdapter:
    agent_id = "probe"

    def parse_event_line(self, line):
        return None


def test_engine_exit_zero_with_benign_stderr_warning_stays_healthy(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(
        discovery, "spawn_managed_process",
        lambda *args, **kwargs: _RecordedWorker([], stderr="warn: issue 401 skipped\n"),
    )
    engine = discovery.DiscoveryEngine(Ledger(resolve_paths().db_path))
    result = engine._exec_probe(
        argv=[sys.executable, "-c", "pass"], cwd=tmp_path, stdin_bytes=b"", timeout_s=5.0, env={},
        adapter=_NullAdapter(), mode="write", sandbox_mode="native", nonce="n",
        shell_probe=False, read_probe=False,
    )
    assert (result.llm_passed, result.passed, result.reason) == (True, True, "ok")
    assert "call_id=event.call_id" in inspect.getsource(discovery)


def _router() -> Router:
    paths = resolve_paths()
    return Router(Ledger(paths.db_path), paths=paths)


def test_router_rejects_shell_broken_agent_when_shell_required() -> None:
    probe = ModeProbeResult(mode="write", passed=True, llm_passed=True, shell_passed=False)
    decision = _router().route(
        TaskBrief(
            goal="Needs a shell", role=TaskRole.IMPLEMENT, access=AccessMode.WRITE, risk=RiskLevel.LOW,
            requires_shell=True, agent="shell-agent",
        ),
        [_agent("shell-agent", write_probe=probe)],
    )
    assert decision.selected_agent is None
    assert any("shell" in reason.lower() for reason in decision.filtered_out.values())


def test_router_marks_review_independence_degraded_under_override() -> None:
    base_reviewer = _agent("reviewer")
    reviewer = base_reviewer.model_copy(
        update={
            "family": "openai",
            "model_options": [opt.model_copy(update={"family": "openai"}) for opt in base_reviewer.model_options],
        }
    )
    forced = TaskBrief(
        goal="Review despite missing family", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
        risk=RiskLevel.LOW, tier="workhorse", exclude_families=["openai"], safety_override_reason="cross-family unavailable",
        agent="reviewer",
    )
    ordinary = forced.model_copy(update={"safety_override_reason": None, "override_reason": "cross-family unavailable"})
    assert _router().route(ordinary, [reviewer]).selected_agent is None
    decision = _router().route(forced, [reviewer])
    assert decision.selected_agent is not None
    assert decision.review_independence == "degraded"

    base_indep = _agent("reviewer-2")
    independent = base_indep.model_copy(
        update={
            "family": "deepseek",
            "model_options": [opt.model_copy(update={"family": "deepseek"}) for opt in base_indep.model_options],
        }
    )
    clean = forced.model_copy(update={"agent": "reviewer-2", "safety_override_reason": None})
    clean_decision = _router().route(clean, [independent])
    assert clean_decision.selected_agent is not None
    assert clean_decision.review_independence == "independent"


def test_handoff_carry_diff_on_non_git_is_graceful(tmp_path) -> None:
    paths = resolve_paths()
    work = tmp_path / "work"
    work.mkdir()
    task_row = {
        "task_id": "t-1", "attempt": 1, "brief_json": TaskBrief(goal="non-git").model_dump_json(),
        "result_json": json.dumps({"observed": {"failure_kind": "idle_timeout"}}),
        "worktree_path": str(work),
    }
    handoff = build_reroute_handoff(
        run_id=RUN, task_row=task_row, feedback="retry", handoff_mode="carry_diff",
        base_commit=None, paths=paths,
    )
    assert handoff.handoff_doc_path.is_file()
    assert "carry_diff" in handoff.handoff_summary
    assert handoff.carry_patch_path is None or Path(handoff.carry_patch_path).is_file()
