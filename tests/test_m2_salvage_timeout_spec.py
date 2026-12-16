"""M2 Wave 2 Slice 2 spec: safe ``salvage_on_timeout`` plus author-family attribution.

The runner may host-salvage a timed-out write attempt only when the workspace diff is
non-empty, entirely in scope, free of revert/reparse/budget/tampering failures and the
frozen-overlay checks may still be executed.  A live SelfCheckPortal overlay always
fails closed, and a sticky portal tampering verdict outranks timeout/interrupt states.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros import bench, runner
from oh_bros.contracts import (
    AcceptanceCriterion,
    AgentRecord,
    DecisionKind,
    FailureKind,
    ModelOption,
    ModelTier,
    TaskBrief,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality.selfcheck_portal import SELFCHECK_REQUEST_NAME
from oh_bros.quality.verifier import VerificationSummary
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace import integrator

RUN_ID = "m2s2"


def _put(root: Path, rel: str, text: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "XDG_CACHE_HOME",
        "TMP", "TEMP", "TMPDIR", "UV_CACHE_DIR",
    ):
        monkeypatch.setenv(key, str(tmp_path))
    for key in (
        "OH_BROS_DEPTH", "OH_BROS_SUBAGENT", "PLUGIN_DATA", "OH_BROS_HOST_MODEL",
        "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_COUNT",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, sub in (
        ("DATA_DIR", "data"),
        ("CONFIG_DIR", "config"),
        ("CACHE_DIR", "cache"),
        ("WORKTREE_ROOT", "trees"),
    ):
        monkeypatch.setenv("OH_BROS_" + key, str(tmp_path / sub))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.setenv("UV_OFFLINE", "1")
    monkeypatch.setenv("PIP_NO_INDEX", "1")
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))


def _criterion(cid: str = "unit", cmd: str | None = None, mode: str = "must_pass") -> AcceptanceCriterion:
    return AcceptanceCriterion(  # type: ignore[arg-type]
        id=cid,
        text=cid,
        check=cmd or f'"{sys.executable}" tests/check.py',
        mode=mode,
    )


@pytest.fixture
def lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    from oh_bros import mcp_server

    repo = tmp_path / "repo"
    head = bench._init_git_repo(
        repo,
        {
            ".oh-bros.yaml": "hydration:\n  mode: none\n",
            "core.py": "answer = 17\n",
            "tests/check.py": (
                "from pathlib import Path\n"
                "text = Path('core.py').read_text(encoding='utf-8')\n"
                "assert '42' in text, text\n"
                "print('OK')\n"
            ),
        },
    )
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    agent = bench._seed_agent(db, "codex")
    agent.capabilities.append("resume")
    db.save_agent_record(agent)
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda *a, **kw: [agent])
    return SimpleNamespace(repo=repo, head=head, paths=paths, db=db, server=mcp_server, codex_agent=agent)


def _prepare_task(lab: SimpleNamespace, name: str, agent: str = "codex", **fields: Any) -> str:
    row, _ = lab.db.prepare_task(
        run_id=RUN_ID,
        request_id=name,
        project_root=str(lab.repo),
        brief=TaskBrief(goal=name, **fields),
        agent_id=agent,
        family=agent,
        model="flagship-model",
        effort="high",
        provider_channel=f"{agent}:default",
    )
    return str(row["task_id"])


@pytest.fixture
def stub_worker(lab: SimpleNamespace, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    adapter = runner.get_adapter("codex", paths=lab.paths)
    turns: list[tuple[str, str, Path]] = []
    scripts: dict[str, str] = {}
    report = "## Status\ndone\n## Summary\nstub done\n## Findings\n- none\n## Open Questions\n- none"

    def invocation(*, brief: TaskBrief, cwd: Path, attempt_dir: Path, prompt_text: str, **kw: Any) -> Any:
        turns.append((brief.goal, prompt_text, attempt_dir))
        script = (
            "from pathlib import Path\nimport json, sys, time\n"
            f"attempt = Path({str(attempt_dir)!r})\n"
            "print('{\"type\":\"thread.started\",\"thread_id\":\"m2-session\"}', flush=True)\n"
            + scripts.get(brief.goal, "")
            + f"\n(attempt / 'fixture-report').write_text({report!r}, encoding='utf-8')\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script],
            env=os.environ.copy(),
            cwd=cwd,
            stdin_bytes=b"",
            last_message_file=attempt_dir / "fixture-report",
        )

    monkeypatch.setattr(type(adapter), "build_invocation", lambda self, **kw: invocation(**kw))
    return SimpleNamespace(turns=turns, scripts=scripts)


def _arm_timeout(
    monkeypatch: pytest.MonkeyPatch, marker: Path, *, max_wait_s: float = 8.0, reason: str = "timeout"
) -> None:
    """Make the watchdog fire as soon as the worker signals, with a hard safety deadline."""
    # The safety window belongs to the worker. Worktree setup and the pre-spawn
    # baseline can consume it before the worker gets to write its marker.
    started: float | None = None

    def _check(self: Any) -> tuple[bool, str]:
        nonlocal started
        now = time.monotonic()
        if started is None:
            started = now
        if marker.exists() or now - started >= max_wait_s:
            return True, reason
        return False, ""

    monkeypatch.setattr(runner.ActivityWatchdog, "check", _check)


def _attempt_dir(lab: SimpleNamespace, task_id: str) -> Path:
    return lab.paths.runs_dir / RUN_ID / "tasks" / task_id / "a1"


def _write_core_script(value: int, marker: Path) -> str:
    return (
        f"Path('core.py').write_text('answer = {value}\\n', encoding='utf-8')\n"
        f"Path({str(marker)!r}).touch()\n"
        "time.sleep(20)\n"
    )


def _salvage_write_task(lab: SimpleNamespace, name: str, **fields: Any) -> str:
    fields.setdefault("access", "write")
    fields.setdefault("write_scope", ["core.py", "tests/check.py"])
    fields.setdefault("acceptance_criteria", [_criterion()])
    fields.setdefault("timeout_s", 30)
    return _prepare_task(lab, name, **fields)


# ── (a) clean in-scope diff + green Hub checks -> NEEDS_DECISION / salvaged / ACCEPT ──


@pytest.mark.parametrize(
    ("reason", "expected_kind"),
    [("timeout", FailureKind.TIMEOUT), ("idle_timeout", FailureKind.IDLE_TIMEOUT)],
)
def test_timed_out_clean_diff_green_checks_is_salvaged_and_acceptable(
    lab: SimpleNamespace,
    stub_worker: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    reason: str,
    expected_kind: FailureKind,
) -> None:
    tid = _salvage_write_task(lab, f"salvage-green-{reason}")
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker, reason=reason)
    stub_worker.scripts[f"salvage-green-{reason}"] = _write_core_script(42, marker)

    res = runner.execute_task(tid, paths=lab.paths)

    assert res.state == TaskState.NEEDS_DECISION
    assert res.observed.salvaged_from_timeout is True
    assert res.observed.failure_kind == expected_kind
    assert not any(b.key.startswith(("liveness:", "mode:")) for b in lab.db.list_breakers())
    assert res.observed.diff_files == ["core.py"]
    assert res.observed.checks and all(c.passed for c in res.observed.checks)
    assert res.observed.diff_artifact_ref
    assert Path(res.observed.diff_artifact_ref).is_file()
    assert "answer = 42" in Path(res.observed.diff_artifact_ref).read_text(encoding="utf-8")

    fresh = lab.db.get_task(tid)
    assert fresh is not None
    accepted = lab.db.record_decision(
        run_id=RUN_ID,
        task_id=tid,
        expected_revision=int(fresh["revision"]),
        decision=DecisionKind.ACCEPT,
    )
    assert accepted["state"] == TaskState.ACCEPTED.value


# ── (b) clean diff + failing Hub checks -> NEEDS_DECISION, accept blocked, diff kept ──


def test_timed_out_clean_diff_failing_checks_stays_salvaged_but_accept_blocked(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _salvage_write_task(lab, "salvage-red")
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker)
    stub_worker.scripts["salvage-red"] = _write_core_script(41, marker)

    res = runner.execute_task(tid, paths=lab.paths)

    assert res.state == TaskState.NEEDS_DECISION
    assert res.observed.salvaged_from_timeout is True
    assert res.observed.failure_kind == FailureKind.TIMEOUT
    assert res.observed.checks and any(not c.passed for c in res.observed.checks)
    assert res.observed.diff_artifact_ref
    artifact = Path(res.observed.diff_artifact_ref).read_text(encoding="utf-8")
    assert "answer = 41" in artifact

    fresh = lab.db.get_task(tid)
    assert fresh is not None
    with pytest.raises(ConflictError, match="failed_checks"):
        lab.db.record_decision(
            run_id=RUN_ID,
            task_id=tid,
            expected_revision=int(fresh["revision"]),
            decision=DecisionKind.ACCEPT,
        )


# ── (c) sticky portal tampering on a timeout -> FAILED, never salvageable ──


def test_timed_out_portal_tampering_is_sticky_failed(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _salvage_write_task(lab, "salvage-tamper")
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker)
    stub_worker.scripts["salvage-tamper"] = (
        f"(attempt / {SELFCHECK_REQUEST_NAME!r}).touch()\n"
        "time.sleep(0.2)\n"
        + _write_core_script(42, marker)
    )

    calls = {"n": 0}

    def fake_poll(self: Any, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        calls["n"] += 1
        return {
            "seq": 1,
            "all_passed": True,
            "test_tampering_detected": True,
            "tampered_files": ["tests/check.py"],
        }

    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", fake_poll)

    res = runner.execute_task(tid, paths=lab.paths)

    assert calls["n"] >= 1
    assert res.state == TaskState.FAILED
    assert res.observed.test_tampering_detected is True
    assert "tests/check.py" in res.observed.tampered_files
    assert res.observed.salvaged_from_timeout is False
    assert res.observed.failure_kind == FailureKind.TIMEOUT


# ── (d) in-flight SelfCheckPortal join: finish -> salvage, still alive -> fail closed ──


def test_timed_out_portal_finishing_within_join_window_is_salvaged(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _salvage_write_task(lab, "portal-finishes")
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker)
    stub_worker.scripts["portal-finishes"] = (
        f"(attempt / {SELFCHECK_REQUEST_NAME!r}).touch()\n"
        "time.sleep(0.15)\n"
        + _write_core_script(42, marker)
    )

    started = threading.Event()
    release = threading.Event()

    def fake_poll(self: Any, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        started.set()
        release.wait(timeout=10.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    def _release_later() -> None:
        if started.wait(timeout=5.0):
            # Let the watchdog fire and the runner enter its salvage join first.
            time.sleep(0.5)
            release.set()

    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", fake_poll)
    releaser = threading.Thread(target=_release_later, daemon=True)
    releaser.start()
    try:
        res = runner.execute_task(tid, paths=lab.paths)
    finally:
        release.set()
        releaser.join(timeout=2.0)

    assert started.is_set()
    assert res.state == TaskState.NEEDS_DECISION
    assert res.observed.salvaged_from_timeout is True
    assert res.observed.failure_kind == FailureKind.TIMEOUT


def test_timed_out_portal_still_alive_after_join_fails_closed(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    tid = _salvage_write_task(lab, "portal-stuck")
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker)
    stub_worker.scripts["portal-stuck"] = (
        f"(attempt / {SELFCHECK_REQUEST_NAME!r}).touch()\n"
        "time.sleep(0.1)\n"
        + _write_core_script(42, marker)
    )

    started = threading.Event()
    release = threading.Event()

    def fake_poll(self: Any, **kw: Any) -> dict[str, Any] | None:
        req = self.attempt_dir / SELFCHECK_REQUEST_NAME
        if not req.exists():
            return None
        req.unlink(missing_ok=True)
        started.set()
        release.wait(timeout=20.0)
        return {"seq": 1, "all_passed": True, "test_tampering_detected": False, "tampered_files": []}

    monkeypatch.setattr(runner.SelfCheckPortal, "poll_and_run", fake_poll)
    try:
        t0 = time.monotonic()
        res = runner.execute_task(tid, paths=lab.paths)
        elapsed = time.monotonic() - t0
    finally:
        release.set()

    assert started.is_set()
    assert elapsed >= 3.0
    assert res.state == TaskState.INTERRUPTED
    assert res.observed.failure_kind == FailureKind.TIMEOUT
    assert res.observed.salvaged_from_timeout is False
    assert res.observed.author_families == ["codex"]


# ── (e) every unsafe/empty timeout remains INTERRUPTED / not salvaged ──


@pytest.mark.parametrize("case", ["empty_diff", "out_of_scope", "salvage_disabled", "tool_budget"])
def test_timed_out_unsafe_cases_are_never_salvaged(
    lab: SimpleNamespace,
    stub_worker: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    fields: dict[str, Any] = {}
    if case == "salvage_disabled":
        fields["salvage_on_timeout"] = False
    if case == "tool_budget":
        fields["max_tool_calls"] = 2
        fields["tool_budget_mode"] = "strict"
    tid = _salvage_write_task(lab, f"unsafe-{case}", **fields)
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"

    if case == "empty_diff":
        stub_worker.scripts[f"unsafe-{case}"] = f"Path({str(marker)!r}).touch()\ntime.sleep(20)\n"
    elif case == "out_of_scope":
        stub_worker.scripts[f"unsafe-{case}"] = (
            "Path('evil.py').write_text('malicious = True\\n', encoding='utf-8')\n"
            f"Path({str(marker)!r}).touch()\n"
            "time.sleep(20)\n"
        )
    elif case == "tool_budget":
        # Two native tool-start events burn the configured budget before the watchdog deadline.
        stub_worker.scripts[f"unsafe-{case}"] = (
            "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
            "print('{\"type\":\"item.started\",\"item\":{\"type\":\"command_execution\",\"id\":\"c1\"}}', flush=True)\n"
            "print('{\"type\":\"item.started\",\"item\":{\"type\":\"command_execution\",\"id\":\"c2\"}}', flush=True)\n"
            "time.sleep(20)\n"
        )
    else:
        stub_worker.scripts[f"unsafe-{case}"] = _write_core_script(42, marker)

    _arm_timeout(monkeypatch, marker, max_wait_s=10.0)

    res = runner.execute_task(tid, paths=lab.paths)

    assert res.state == TaskState.INTERRUPTED
    assert res.observed.salvaged_from_timeout is False
    if case == "out_of_scope":
        assert "evil.py" in res.observed.scope_violations
    if case == "tool_budget":
        assert res.observed.failure_kind == FailureKind.TIMEOUT
        assert res.observed.checks == []


def test_timeout_salvage_gate_rejects_tool_budget_flag() -> None:
    base: dict[str, Any] = {
        "is_read_only": False,
        "salvage_on_timeout": True,
        "failure_kind": FailureKind.TIMEOUT,
        "tool_budget_aborted": False,
        "sandbox_fast_fail": False,
        "sandbox_aborted": False,
        "touched": ["core.py"],
        "portal_tampered": False,
        "observed_scope_violations": [],
        "revert_failures": [],
        "budget_violations": [],
        "reparse_violations": [],
        "head_moved": False,
    }
    assert runner._timeout_salvage_eligible(**base) is True
    for field, value in (
        ("is_read_only", True),
        ("salvage_on_timeout", False),
        ("failure_kind", FailureKind.NONE),
        ("tool_budget_aborted", True),
        ("sandbox_fast_fail", True),
        ("sandbox_aborted", True),
        ("touched", []),
        ("portal_tampered", True),
        ("observed_scope_violations", ["evil.py"]),
        ("revert_failures", ["evil.py"]),
        ("budget_violations", ["max_changed_files"]),
        ("reparse_violations", ["core.py"]),
        ("head_moved", True),
    ):
        assert runner._timeout_salvage_eligible(**{**base, field: value}) is False, field


# ── (f) overlay integrity errors fail closed on salvage and accept ──


@pytest.mark.parametrize("field", ["overlay_errors", "unrestored_artifacts"])
def test_timed_out_overlay_integrity_error_is_never_salvaged(
    lab: SimpleNamespace,
    stub_worker: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    field: str,
) -> None:
    name = f"salvage-{field}"
    tid = _salvage_write_task(lab, name)
    marker = _attempt_dir(lab, tid) / "TIMEOUT_NOW"
    _arm_timeout(monkeypatch, marker)
    stub_worker.scripts[name] = _write_core_script(42, marker)

    def fake_verify(**kwargs: Any) -> VerificationSummary:
        checks = [
            VerificationCheckResult(
                id=ac.id, cmd=ac.check or "", exit_code=0, passed=True, mode="must_pass"
            )
            for ac in kwargs["checks"]
        ]
        summary = VerificationSummary(checks=checks)
        setattr(summary, field, [f"{field}-failure"])
        return summary

    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)

    res = runner.execute_task(tid, paths=lab.paths)

    assert res.state == TaskState.FAILED
    assert res.observed.salvaged_from_timeout is False
    assert res.observed.failure_kind == FailureKind.TIMEOUT
    assert getattr(res.observed, field) == [f"{field}-failure"]
    assert res.observed.failure_detail


@pytest.mark.parametrize("field", ["overlay_errors", "unrestored_artifacts"])
def test_accept_gate_refuses_overlay_integrity_errors(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, field: str
) -> None:
    name = f"accept-{field}"
    tid = _prepare_task(
        lab,
        name,
        access="write",
        write_scope=["core.py", "tests/check.py"],
        acceptance_criteria=[_criterion()],
        timeout_s=30,
    )
    stub_worker.scripts[name] = "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"

    res = runner.execute_task(tid, paths=lab.paths)
    assert res.state == TaskState.SUCCEEDED
    assert getattr(res.observed, field) == []

    # Persist an otherwise-green result that carries an overlay integrity error: accept must refuse.
    corrupt = res.model_copy(
        update={"observed": res.observed.model_copy(update={field: [f"{field}-failure"]})}
    )
    # A completed attempt is fenced. Inject corruption directly into the stored evidence.
    assert lab.db.commit_attempt_result(result=corrupt) is False
    with lab.db._tx(immediate=True) as db:
        db.execute("UPDATE tasks SET result_json = ? WHERE task_id = ?", (corrupt.model_dump_json(), tid))
    fresh = lab.db.get_task(tid)
    assert fresh is not None
    with pytest.raises(ConflictError, match=field):
        lab.db.record_decision(
            run_id=RUN_ID,
            task_id=tid,
            expected_revision=int(fresh["revision"]),
            decision=DecisionKind.ACCEPT,
        )


# ── (g) author-family union persists across a carry_diff attempt ──


def _seed_deepseek_agent(db: Ledger) -> AgentRecord:
    rec = bench._seed_agent(db, "deepseek")
    rec = rec.model_copy(
        update={
            "adapter": "codex",
            "family": "deepseek",
            "model_options": [
                ModelOption(
                    slug="flagship-model",
                    provider="deepseek",
                    provider_channel="deepseek:default",
                    family="deepseek",
                    tier=ModelTier.FLAGSHIP,
                    efforts=["high", "xhigh"],
                )
            ],
        }
    )
    db.save_agent_record(rec)
    return rec


def test_carry_diff_author_families_are_unioned_and_persisted(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    deepseek = _seed_deepseek_agent(lab.db)
    monkeypatch.setattr(lab.server.DiscoveryEngine, "discover", lambda *a, **kw: [deepseek])
    tid = _prepare_task(
        lab,
        "carry-families",
        agent="deepseek",
        access="write",
        write_scope=["core.py", "tests/check.py"],
        acceptance_criteria=[_criterion()],
        handoff_mode="carry_diff",
        carried_author_families=["OpenAI"],
        timeout_s=30,
    )
    stub_worker.scripts["carry-families"] = (
        "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
    )

    res = runner.execute_task(tid, paths=lab.paths)

    assert res.state == TaskState.SUCCEEDED
    assert res.observed.author_families == ["deepseek", "openai"]
    fresh = lab.db.get_task(tid)
    assert fresh is not None
    assert json.loads(str(fresh["author_families_json"])) == ["deepseek", "openai"]


# ── (h) queued integration review must re-prove an advanced state before rebuilding ──


def _pin_integration_pack(lab: SimpleNamespace, state_id: str) -> Path:
    return _put(
        lab.paths.runs_dir / RUN_ID / "reviews", f"blind-{state_id.replace(':', '-')}.md",
        f"# Blind Review\nreview_target: integration\nintegration_state_id: {state_id}\n\n(empty diff)\n",
    )


def test_queued_integration_review_rechecks_advanced_state(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    pinned, h2_pack = _pin_integration_pack(lab, "git:h1"), _pin_integration_pack(lab, "git:h2")

    def review(name: str) -> str:
        return _prepare_task(
            lab, name, role="verify_review", review_target="integration",
            upstream_refs=[str(pinned)], files=["core.py"],
        )

    monkeypatch.setattr(runner, "_live_review_target_state", lambda **_: ("git:h2", ""))
    gate: dict[str, Any] = {
        "active_failures": ["incremental-only proof"], "verification_deferred": False,
        "proof_ok": False, "state_id": "git:h2",
    }
    monkeypatch.setattr(integrator, "_evaluate_release_gate", lambda *_: gate)
    failed = runner.execute_task(review("queued-review-fail"), paths=lab.paths)
    assert failed.state == TaskState.FAILED
    assert failed.observed.failure_kind == FailureKind.CANCELLED
    assert "lacks full verification proof" in failed.observed.failure_detail
    assert stub_worker.turns == []

    gate.update(active_failures=[], proof_ok=True)
    captured: dict[str, Any] = {}

    def fake_build(_run_id: str, **kwargs: Any) -> Any:
        captured.update(kwargs)
        return SimpleNamespace(pack_path=h2_pack)

    monkeypatch.setattr(runner, "build_blind_review_pack", fake_build)
    rebuilt = runner.execute_task(review("queued-review-rebuild"), paths=lab.paths)
    assert rebuilt.state == TaskState.SUCCEEDED, rebuilt.observed.failure_detail
    assert captured.get("expected_state_id") == "git:h2"
    assert captured.get("target") == "integration"
    assert len(stub_worker.turns) == 1


# ── (i) clean_base reroute must not resurrect authors from stale result_json ──


def _seed_beta_agent(db: Ledger) -> AgentRecord:
    rec = bench._seed_agent(db, "beta").model_copy(update={
        "adapter": "codex", "family": "beta",
        "model_options": [ModelOption(
            slug="flagship-model", provider="beta", provider_channel="beta:default",
            family="beta", tier=ModelTier.FLAGSHIP, efforts=["high", "xhigh"],
        )],
    })
    db.save_agent_record(rec)
    return rec


@pytest.mark.parametrize(
    ("handoff_mode", "expected"),
    [("clean_base", ["beta"]), ("carry_diff", ["beta", "codex"])],
)
def test_reroute_author_families_ignores_stale_result_json(
    lab: SimpleNamespace, stub_worker: SimpleNamespace, handoff_mode: str, expected: list[str]
) -> None:
    _seed_beta_agent(lab.db)
    name = f"reroute-authors-{handoff_mode}"
    fields: dict[str, Any] = {
        "access": "write", "write_scope": ["core.py", "tests/check.py"],
        "acceptance_criteria": [_criterion()], "timeout_s": 30,
    }
    tid = _prepare_task(lab, name, agent="codex", **fields)
    stub_worker.scripts[name] = "Path('core.py').write_text('answer = 42\\n', encoding='utf-8')\n"
    first = runner.execute_task(tid, paths=lab.paths)
    assert first.state == TaskState.SUCCEEDED, first.observed.failure_detail
    assert first.observed.author_families == ["codex"]

    fresh = lab.db.get_task(tid)
    assert fresh is not None
    lab.db.record_decision(
        run_id=RUN_ID, task_id=tid, expected_revision=int(fresh["revision"]),
        decision=DecisionKind.REROUTE,
        new_brief=TaskBrief(goal=name, handoff_mode=handoff_mode, **fields),
        new_agent_id="beta", new_family="beta",
    )
    # The prior result_json still names `codex`; only carry_diff may reuse it.
    stub_worker.scripts[name] = (
        "Path('core.py').write_text('answer = 42\\n# rerouted\\n', encoding='utf-8')\n"
    )
    second = runner.execute_task(tid, paths=lab.paths)
    assert second.state == TaskState.SUCCEEDED, second.observed.failure_detail
    assert second.observed.author_families == expected
