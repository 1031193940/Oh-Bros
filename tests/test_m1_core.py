"""Unit & chaos tests for SQLite fencing leases, 6-class failure classifier, 3-state circuit breakers,
ordered fallback routing, and lenient Markdown report parsing.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BreakerState,
    ClaimedReport,
    CredentialFingerprint,
    DecisionKind,
    ExecutorKind,
    FailureKind,
    HealthLevel,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.report_parser import detect_tool_degraded, parse_claimed_report, render_worker_prompt
from oh_bros.routing.circuit_breaker import (
    CircuitBreakerManager,
    account_breaker_key,
    classify_failure,
    mode_breaker_key,
)
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import ConflictError, LeaseUnavailableError, Ledger


def _make_paths(tmp_path: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )


def test_idempotent_prepare_and_fencing_token_cas(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.sqlite")
    # M2 write_scope locks: concurrent write tasks in one run must declare disjoint scopes
    # (an empty scope means "*" and would collide with every other write task).
    brief = TaskBrief(role=TaskRole.IMPLEMENT, goal="Add retry logic", access=AccessMode.WRITE, write_scope=["a.py"])

    row1, created1 = ledger.prepare_task(
        run_id="run-1",
        request_id="req-abc",
        project_root=str(tmp_path),
        brief=brief,
        agent_id="claude-code",
        family="anthropic",
        model="claude-opus-5-5",
        effort="high",
    )
    assert created1 is True

    # Replay with exact same request_id + brief returns original task without creating duplicate!
    row2, created2 = ledger.prepare_task(
        run_id="run-1",
        request_id="req-abc",
        project_root=str(tmp_path),
        brief=brief,
        agent_id="claude-code",
        family="anthropic",
        model="claude-opus-5-5",
        effort="high",
    )
    assert created2 is False
    assert row2["task_id"] == row1["task_id"]

    # Replay with same request_id but DIFFERENT brief raises ConflictError (idempotency, not a scope clash:
    # ScopeConflictError subclasses ConflictError, so pin the message to keep this assertion honest)!
    other_brief = TaskBrief(role=TaskRole.IMPLEMENT, goal="Different goal", access=AccessMode.WRITE, write_scope=["b.py"])
    with pytest.raises(ConflictError, match="Idempotency conflict"):
        ledger.prepare_task(
            run_id="run-1",
            request_id="req-abc",
            project_root=str(tmp_path),
            brief=other_brief,
            agent_id="claude-code",
            family="anthropic",
            model="claude-opus-5-5",
            effort="high",
        )

    # Concurrency lease limit & Fencing Token check
    att1, slot1 = ledger.claim_task_attempt(
        task_id=row1["task_id"],
        account_key="anthropic:default",
        pid=os.getpid(),
        max_per_account=1,
    )
    assert att1 == 1

    # Second task on same account blocked while lease is active
    row_b, _ = ledger.prepare_task(
        run_id="run-1",
        request_id="req-def",
        project_root=str(tmp_path),
        brief=other_brief,
        agent_id="claude-code",
        family="anthropic",
        model="claude-opus-5-5",
        effort="high",
    )
    with pytest.raises(LeaseUnavailableError):
        ledger.claim_task_attempt(
            task_id=row_b["task_id"],
            account_key="anthropic:default",
            pid=os.getpid(),
            max_per_account=1,
        )

    # Commit stale attempt (attempt=99) is fenced out and rejected!
    stale = TaskExecutionResult(
        run_id="run-1",
        task_id=row1["task_id"],
        attempt=99,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="stale"),
        observed=ObservedReport(
            agent_id="claude-code",
            family="anthropic",
            cwd=str(tmp_path),
            exit_code=0,
            duration_s=1.0,
        ),
    )
    assert ledger.commit_attempt_result(result=stale) is False

    # Matching fencing token commits cleanly and releases slot
    valid = stale.model_copy(update={"attempt": att1, "digest": "ok"})
    assert ledger.commit_attempt_result(result=valid, slot_id=slot1) is True

    # Now second task can claim the freed slot
    att_b, slot_b = ledger.claim_task_attempt(
        task_id=row_b["task_id"],
        account_key="anthropic:default",
        pid=os.getpid(),
        max_per_account=1,
    )
    assert att_b == 1
    ledger.release_lease(slot_b)

    # Decision revision CAS rejects wrong revision
    fresh_row = ledger.get_task(row1["task_id"])
    assert fresh_row is not None
    with pytest.raises(ConflictError):
        ledger.record_decision(
            run_id="run-1",
            task_id=row1["task_id"],
            expected_revision=fresh_row["revision"] - 1,
            decision=DecisionKind.ACCEPT,
        )
    accepted = ledger.record_decision(
        run_id="run-1",
        task_id=row1["task_id"],
        expected_revision=fresh_row["revision"],
        decision=DecisionKind.ACCEPT,
    )
    assert accepted["state"] == TaskState.ACCEPTED.value


def test_six_class_failure_classifier_and_3_state_circuit_breaker(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "cb.sqlite")
    cb = CircuitBreakerManager(ledger)

    # 1. Classification accuracy
    k_auth, _ = classify_failure(exit_code=1, stdout_text="", stderr_text="HTTP 401 Unauthorized: token expired")
    assert k_auth == FailureKind.AUTH_EXPIRED

    k_quota, _ = classify_failure(exit_code=1, stdout_text="Error: credit balance is too low (402)", stderr_text="")
    assert k_quota == FailureKind.QUOTA_EXHAUSTED

    k_rate, _ = classify_failure(exit_code=1, stdout_text="", stderr_text="429 Too Many Requests. Retry-After: 45s")
    assert k_rate == FailureKind.RATE_LIMITED

    k_deg, _ = classify_failure(exit_code=0, stdout_text='<invoke name="Glob">', stderr_text="", tool_degraded=True)
    assert k_deg == FailureKind.TOOL_DEGRADED

    # 2. AUTH_EXPIRED stays OPEN until credential metadata fingerprint changes -> HALF_OPEN!
    key_auth = account_breaker_key("anthropic", "default")
    fp1 = CredentialFingerprint(paths=["~/.claude/.credentials.json"], digest="aaa111")
    fp2 = CredentialFingerprint(paths=["~/.claude/.credentials.json"], digest="bbb222")

    rec = cb.record_failure(
        key=key_auth,
        failure_kind=FailureKind.AUTH_EXPIRED,
        reason="401 unauthorized",
        remediation="Run claude login",
        cred_fingerprint=fp1,
    )
    assert rec.state == BreakerState.OPEN
    assert cb.evaluate(key_auth, current_cred_fingerprint=fp1).state == BreakerState.OPEN
    # User logs in -> file mtime/size changes -> fingerprint changes -> auto HALF_OPEN!
    recovered = cb.evaluate(key_auth, current_cred_fingerprint=fp2)
    assert recovered.state == BreakerState.HALF_OPEN
    # Subsequent success -> CLOSED!
    assert cb.record_success(key_auth).state == BreakerState.CLOSED

    # 3. QUOTA_EXHAUSTED parses reset_at & transitions OPEN -> HALF_OPEN when cooldown expires
    key_quota = account_breaker_key("openai", "default")
    past_iso = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    qrec = cb.record_failure(
        key=key_quota,
        failure_kind=FailureKind.QUOTA_EXHAUSTED,
        reason="Usage limit reached. Try again in 60s",
    )
    assert qrec.state == BreakerState.OPEN
    assert qrec.cooldown_until is not None
    # Force cooldown into the past to verify auto HALF_OPEN transition
    qrec.cooldown_until = past_iso
    ledger.save_breaker(qrec)
    assert cb.evaluate(key_quota).state == BreakerState.HALF_OPEN


def test_ordered_fallback_routing_and_cross_family_exclusion(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ledger = Ledger(paths.db_path)
    cb = CircuitBreakerManager(ledger)
    router = Router(ledger, paths=paths)

    claude = AgentRecord(
        agent_id="claude-code",
        display_name="Claude Code",
        vendor="anthropic",
        family="anthropic",
        executor=ExecutorKind.CLI,
        capabilities=["code_read", "code_write"],
        selected_binary="/bin/claude",
        version="2.1.335",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="claude-opus-5-5",
        efforts=["low", "medium", "high", "xhigh"],
    )
    codex = AgentRecord(
        agent_id="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        executor=ExecutorKind.CLI,
        capabilities=["code_read", "code_write"],
        selected_binary="/bin/codex",
        version="0.173.0",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="gpt-6.2-astra",
        efforts=["low", "medium", "high", "xhigh"],
    )
    native_research = AgentRecord(
        agent_id="native:research",
        display_name="Research",
        vendor="google",
        family="google",
        executor=ExecutorKind.NATIVE,
        capabilities=["code_read"],
        selected_binary="native",
        version="host-builtin",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="gemini-4-neon",
    )
    roster = [claude, codex, native_research]

    # Review excluding anthropic MUST pick codex (openai family)
    review_brief = TaskBrief(
        role=TaskRole.VERIFY_REVIEW,
        goal="Blind review diff",
        access=AccessMode.READ_ONLY,
        exclude_families=["anthropic"],
    )
    dec = router.route(review_brief, roster)
    assert dec.selected_agent is not None
    assert dec.selected_agent.agent_id == "codex"

    # Trip codex quota breaker -> automatically falls back to native:research!
    cb.record_failure(
        key=account_breaker_key("openai", "default"),
        failure_kind=FailureKind.QUOTA_EXHAUSTED,
        reason="Quota exceeded",
    )
    dec2 = router.route(review_brief, roster)
    assert dec2.selected_agent is not None
    assert dec2.selected_agent.agent_id == "native:research"

    # Reset codex breaker, trip ONLY codex read_only sandbox -> MUST NOT escalate to write sandbox!
    # Falls back to next healthy read-only candidate (native:research), while codex stays eligible for write tasks.
    cb.reset("openai")
    cb.record_failure(
        key=mode_breaker_key("codex", "0.173.0", "read_only"),
        failure_kind=FailureKind.SANDBOX_BROKEN,
        reason="Windows read-only hang",
    )
    dec3 = router.route(review_brief, roster)
    assert dec3.selected_agent is not None
    assert dec3.selected_agent.agent_id == "native:research"

    write_brief = TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal="Implement helper",
        access=AccessMode.WRITE,
        exclude_families=["anthropic"],
    )
    dec4 = router.route(write_brief, roster)
    assert dec4.selected_agent is not None
    assert dec4.selected_agent.agent_id == "codex"


def test_lenient_markdown_parser_and_tool_degraded_detector() -> None:
    md = """
## Status
needs_decision

## Summary
中文摘要：发现认证中间件存在竞态条件。

## Findings
- [high][bug] src/auth.py:42 — 并发刷新 token 未加锁导致 401
- [medium][perf] src/cache.py:12 — 热路径重复反序列化

## Open Questions
- 是否允许在刷新期间短暂返回 503？
"""
    rep = parse_claimed_report(md)
    assert rep.status == "needs_decision"
    assert "竞态条件" in rep.summary
    assert len(rep.findings) == 2
    assert rep.findings[0].severity == "high"
    assert rep.findings[0].location == "src/auth.py:42"
    assert len(rep.open_questions) == 1

    assert detect_tool_degraded('\n<invoke name="Glob">\n</invoke>') is True
    assert detect_tool_degraded("## Status\ndone") is False

    prompt = render_worker_prompt(
        TaskBrief(role=TaskRole.EXPLORE, goal="分析中文路径与架构"),
        task_id="t-0123456789",
        attempt=1,
        workspace_dir="/tmp/wt",
    )
    assert "OH-BROS WORKER DIRECTIVE" in prompt
    assert "分析中文路径与架构" in prompt
