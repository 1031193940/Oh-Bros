"""Wave 2B token optimizations: ContextPack outlines, resume deltas, blind-pack freshness, budgets."""

from __future__ import annotations

import inspect
import json
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import runner
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import AccessMode, FailureKind, TaskBrief, TaskRole
from oh_bros.paths import OhBrosPaths
from oh_bros.quality.handoff import build_reroute_handoff
from oh_bros.workspace.context_pack import build_context_pack
from oh_bros.workspace.project_contract import ProjectContract

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


# ── ContextPack defaults, compact outlines, and caller opt-in ───────────────


def _write_context_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    small_lines = [f"SMALL_{idx} = {idx}" for idx in range(119)] + ["SMALL_TAIL = 120"]
    big_lines = [
        "def big_symbol(price: int) -> int:",
        '    """Return a price."""',
        *[f"BIG_PAD_{idx} = {idx}" for idx in range(197)],
        "BIG_TAIL = 'must-not-be-inlined'",
    ]
    (repo / "small.py").write_text("\n".join(small_lines) + "\n", encoding="utf-8")
    (repo / "big.py").write_text("\n".join(big_lines) + "\n", encoding="utf-8")
    (repo / "use.py").write_text("from big import big_symbol\nVALUE = big_symbol(812)\n", encoding="utf-8")
    (repo / "long.txt").write_text("\n".join("L" * 100 for _ in range(120)) + "\n", encoding="utf-8")
    return repo


def _build(repo: Path, **overrides: Any) -> Any:
    args: dict[str, Any] = {
        "work_dir": repo,
        "project_root": repo,
        "base_commit": None,
        "brief": TaskBrief(goal="inspect", files=["small.py", "big.py", "long.txt"]),
        "contract": ProjectContract(),
    }
    args.update(overrides)
    return build_context_pack(**args)


def test_context_pack_defaults_outline_large_files_and_callers_are_opt_in(tmp_path: Path) -> None:
    repo = _write_context_repo(tmp_path)
    params = inspect.signature(build_context_pack).parameters
    assert params["max_chars"].default == 20_000
    assert params["max_lines_per_file"].default == 120
    assert params["include_callers"].default is False

    pack = _build(repo)
    assert pack.symbol_callers == []
    assert "SMALL_TAIL = 120" in pack.rendered_markdown  # exactly 120 lines renders in full
    assert "`200 lines`" in pack.rendered_markdown
    assert "def big_symbol(price: int) -> int" in pack.rendered_markdown
    assert "BIG_TAIL" not in pack.rendered_markdown
    assert pack.truncated is True
    assert pack.char_count == len(pack.rendered_markdown) <= 20_000
    assert len(pack.rendered_markdown) < 20_000

    limited = _build(repo, max_chars=500)
    assert limited.truncated and limited.char_count == len(limited.rendered_markdown) <= 500

    with_callers = _build(repo, include_callers=True)
    assert any(c["file"] == "use.py" and c["symbol"] == "big_symbol" for c in with_callers.symbol_callers)
    assert with_callers.pack_id != pack.pack_id

    cache_dir = tmp_path / "packs"
    cold = _build(repo, cache_dir=cache_dir)
    warm = _build(repo, cache_dir=cache_dir)
    caller_variant = _build(repo, cache_dir=cache_dir, include_callers=True)
    assert warm.cache_hit and warm.pack_id == cold.pack_id
    assert not caller_variant.cache_hit and caller_variant.pack_id != cold.pack_id


def test_handoff_effective_mode_never_instructs_clean_base_for_carry_diff(tmp_path: Path) -> None:
    paths = OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "ledger.db",
        runs_dir=tmp_path / "runs",
        default_worktree_root=tmp_path / "trees",
        global_plugin_dir=tmp_path / "plugins",
    )
    row = {"task_id": "t-handoff", "attempt": 1}
    carry = build_reroute_handoff(
        run_id="r-handoff",
        task_row=row,
        feedback="continue",
        handoff_mode="clean_base",
        effective_handoff_mode="carry_diff",
        paths=paths,
        unique_token="carry",
    )
    carry_text = carry.handoff_doc_path.read_text(encoding="utf-8")
    assert "mode=carry_diff" in carry_text
    assert "Clean baseline" not in carry_text
    assert "Carry-diff mode requested" in carry_text
    assert "mode=carry_diff" in carry.handoff_summary

    clean = build_reroute_handoff(
        run_id="r-handoff",
        task_row=row,
        feedback="retry",
        handoff_mode="clean_base",
        paths=paths,
        unique_token="clean",
    )
    clean_text = clean.handoff_doc_path.read_text(encoding="utf-8")
    assert "mode=clean_base" in clean_text
    assert "Clean baseline" in clean_text


def test_precomputed_carry_patch_is_authoritative_and_never_reexported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.workspace import integrator

    paths = SimpleNamespace(runs_dir=tmp_path / "runs")
    patch = tmp_path / "precomputed-carry.patch"
    verified = b"diff --git a/src/app.py b/src/app.py\n+verified\n"
    patch.write_bytes(verified)
    (tmp_path / "worktree").mkdir()
    row = {
        "task_id": "t-precomputed", "attempt": 1, "worktree_path": str(tmp_path / "worktree"),
        "base_commit_used": "a" * 40,
        "brief_json": TaskBrief(goal="carry", access=AccessMode.WRITE, write_scope=["src/"]).model_dump_json(),
    }
    monkeypatch.setattr(
        integrator, "export_task_patch_git",
        lambda *_a, **_kw: pytest.fail("precomputed carry patch must never be re-exported"),
    )
    kwargs = dict(
        run_id="r-precomputed", task_row=row, feedback="continue", handoff_mode="carry_diff",
        paths=paths, precomputed_carry_patch_path=patch,
    )
    first = build_reroute_handoff(**kwargs, unique_token="pre")
    assert first.carry_patch_path == str(patch) and patch.read_bytes() == verified
    text = first.handoff_doc_path.read_text(encoding="utf-8")
    assert "Partial Patch Pre-Applied" in text and "no carry patch is attached" not in text

    row["worktree_path"] = str(tmp_path / "already-cleaned-worktree")
    second = build_reroute_handoff(**kwargs, unique_token="gone")
    assert second.carry_patch_path == str(patch) and patch.read_bytes() == verified
    assert "Partial Patch Pre-Applied" in second.handoff_doc_path.read_text(encoding="utf-8")


# ── Runner helper contracts ─────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        (TaskRole.VERIFY_REVIEW, 35),
        (TaskRole.EXPLORE, 45),
        (TaskRole.DESIGN, 45),
        (TaskRole.IMPLEMENT, 75),
    ],
)
def test_effective_max_tool_calls_precedence(role: TaskRole, expected: int) -> None:
    brief = TaskBrief(goal="budget", role=role)
    assert runner._effective_max_tool_calls(brief, environ={}) == expected
    explicit = brief.model_copy(update={"max_tool_calls": 7})
    assert runner._effective_max_tool_calls(explicit, environ={"OH_BROS_MAX_TOOL_CALLS": "9"}) == 7
    assert runner._effective_max_tool_calls(brief, environ={"OH_BROS_MAX_TOOL_CALLS": "9"}) == 9
    assert runner._effective_max_tool_calls(brief, environ={"OH_BROS_MAX_TOOL_CALLS": "0"}) == 0
    assert runner._effective_max_tool_calls(brief, environ={"OH_BROS_MAX_TOOL_CALLS": "-1"}) == expected


def test_resume_delta_prompt_is_compact_and_scope_only() -> None:
    brief = TaskBrief(
        goal="Fix the parser regression",
        access=AccessMode.WRITE,
        write_scope=["src/parser.py", "tests/test_parser.py"],
    )
    prompt = runner._render_resume_delta_prompt(
        brief, feedback="Apply the failing parser test fix.", task_id="t-resume", attempt=2
    )
    assert len(prompt) <= 4096
    assert "Fix the parser regression" in prompt
    assert "src/parser.py" in prompt and "tests/test_parser.py" in prompt
    assert "Apply the failing parser test fix." in prompt
    assert "full brief/pack is already in the resumed session transcript" in prompt
    assert "Pre-Hydrated Workspace Context" not in prompt


def test_resume_feedback_resolution_prefers_kwarg_then_brief_then_ledger() -> None:
    brief = TaskBrief(
        goal="Fix the parser regression",
        extra_instructions="note\n\n[Feedback]\nfirst pass\n\n[Feedback]\nuse the latest brief feedback",
    )
    ledger = SimpleNamespace(list_decisions=lambda *_a, **_kw: [
        {"decision": "reroute", "feedback": "not a continue"},
        {"decision": "continue", "feedback": "ledger feedback"},
    ])
    resolve = runner._resolve_resume_feedback
    assert resolve(feedback="explicit", brief=brief, ledger=ledger, run_id="r", task_id="t") == "explicit"
    assert resolve(feedback="", brief=brief, ledger=ledger, run_id="r", task_id="t") == "use the latest brief feedback"
    blank = brief.model_copy(update={"extra_instructions": ""})
    assert resolve(feedback="", brief=blank, ledger=ledger, run_id="r", task_id="t") == "ledger feedback"


def test_resume_delta_delivers_feedback_stored_in_brief(lab: Any, worker: Any) -> None:
    tid = phase1.task(
        lab, "resume-brief-feedback", files=["core.py"], session_mode="resume",
        resume_session_id="sid-brief-feedback",
        extra_instructions="Earlier note\n\n[Feedback]\nApply the orchestrator feedback.",
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert "Apply the orchestrator feedback." in worker.turns[-1][1]


def test_parse_event_line_normalizes_list_and_none() -> None:
    first = NormalizedEvent(kind="message", text="one")
    second = NormalizedEvent(kind="final", text="two")
    assert runner._normalize_parsed_events(None) == []
    assert runner._normalize_parsed_events(first) == [first]
    assert runner._normalize_parsed_events([first, None, second]) == [first, second]


def test_dsh_round_usage_takes_max_of_step_sum_and_final() -> None:
    events = [
        NormalizedEvent(
            kind="other",
            raw={"type": "status", "phase": "step_end"},
            input_tokens=5,
            cached_input_tokens=2,
            output_tokens=3,
            reasoning_output_tokens=1,
            cost_usd=0.1,
        ),
        NormalizedEvent(
            kind="other",
            raw={"type": "status", "phase": "step_end"},
            input_tokens=5,
            cached_input_tokens=2,
            output_tokens=3,
            reasoning_output_tokens=1,
            cost_usd=0.1,
        ),
        NormalizedEvent(
            kind="final",
            raw={"type": "final"},
            input_tokens=18,
            cached_input_tokens=7,
            output_tokens=9,
            reasoning_output_tokens=4,
            cost_usd=0.5,
        ),
    ]
    assert runner._extract_round_usage(events, adapter_kind="deepseek-harness") == (
        18,
        7,
        9,
        4,
        0.5,
    )


def test_claude_round_usage_dedups_result_after_any_assistant_usage() -> None:
    usage = {"input_tokens": 100, "cached_input_tokens": 20, "output_tokens": 50}
    assistant = NormalizedEvent(
        kind="other", raw={"type": "assistant"},
        input_tokens=10, cached_input_tokens=2, output_tokens=3, reasoning_output_tokens=1,
    )
    result = NormalizedEvent(
        kind="final", raw={"type": "result", "usage": usage},
        input_tokens=100, cached_input_tokens=20, output_tokens=50,
    )
    # Neither the result's normalized fields nor its raw usage may be added on top.
    assert runner._extract_round_usage([assistant, result], adapter_kind="claude-code") == (10, 2, 3, 1, None)
    # A silent round falls back to the result aggregate exactly once, including raw-only frames.
    assert runner._extract_round_usage([result], adapter_kind="claude-code") == (100, 20, 50, None, None)
    raw_only = [NormalizedEvent(kind="final", raw={"type": "result", "usage": usage})]
    assert runner._extract_round_usage(raw_only, adapter_kind="claude-code") == (100, 20, 50, None, None)


def _io_state(tmp_path: Path) -> runner._RoundIOState:
    return runner._RoundIOState(
        mp=SimpleNamespace(),
        adapter=SimpleNamespace(),
        watchdog=SimpleNamespace(),
        tracker=SimpleNamespace(),
        events_file=tmp_path / "events.ndjson",
        stderr_file=tmp_path / "stderr.log",
        append_logs=False,
        sandbox_mode="native",
    )


def test_sandbox_health_three_strikes_only_with_zero_successes(tmp_path: Path) -> None:
    state = _io_state(tmp_path)
    failed = NormalizedEvent(kind="tool_end", text="SetNamedSecurityInfoW failed", exit_code=1)
    assert runner._observe_tool_health(state, failed) is True
    assert runner._observe_tool_health(state, failed) is True
    assert state.sandbox_abort is False
    assert runner._observe_tool_health(state, failed) is True
    assert state.sandbox_abort is True
    assert state.last_sandbox_signature == "win32_acl_write_dac"

    recovered = _io_state(tmp_path)
    runner._observe_tool_health(recovered, NormalizedEvent(kind="tool_end", exit_code=0))
    for _ in range(3):
        runner._observe_tool_health(recovered, failed)
    assert recovered.successful_tool_calls == 1
    assert recovered.sandbox_abort is False


def test_blind_pack_selection_scans_reverse_and_requires_live_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "phase1"
    reviews = run_dir / "reviews"
    reviews.mkdir(parents=True)

    def write_pack(name: str, state: str, spec: str) -> Path:
        path = reviews / name
        path.write_text(
            f"# Blind Review\nreview_target: integration\nintegration_state_id: {state}\n"
            f"spec_digest: {spec}\ndiff_sha256: abc\n\n(empty diff)\n",
            encoding="utf-8",
        )
        return path

    old = write_pack("blind-old.md", "state-1", "spec-1")
    newest = write_pack("blind-new.md", "state-2", "spec-2")
    brief = TaskBrief(goal="review", role=TaskRole.VERIFY_REVIEW, review_target="integration")
    paths = SimpleNamespace(runs_dir=run_dir.parent)
    monkeypatch.setattr(runner, "_live_review_target_state", lambda **_kw: ("state-2", "spec-2"))
    selected, meta = runner._select_blind_review_pack(
        [old, newest], run_id="phase1", run_dir=run_dir, brief=brief, ledger=SimpleNamespace(), paths=paths
    )
    assert selected == newest and meta["spec_digest"] == "spec-2"

    stale_newest = write_pack("blind-stale.md", "state-1", "spec-9")
    monkeypatch.setattr(runner, "_live_review_target_state", lambda **_kw: ("state-1", "spec-1"))
    selected, _ = runner._select_blind_review_pack(
        [old, stale_newest], run_id="phase1", run_dir=run_dir, brief=brief, ledger=SimpleNamespace(), paths=paths
    )
    assert selected == old

    monkeypatch.setattr(runner, "_live_review_target_state", lambda **_kw: ("new-state", "new-spec"))
    assert runner._select_blind_review_pack(
        [old, newest], run_id="phase1", run_dir=run_dir, brief=brief, ledger=SimpleNamespace(), paths=paths
    ) == (None, {})


def test_blind_pack_selection_rebuilds_workspace_diff_and_checks_task_diff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_dir = tmp_path / "runs" / "phase1"
    reviews = run_dir / "reviews"
    reviews.mkdir(parents=True)

    def write_pack(name: str, target: str, spec: str, diff_sha: str) -> Path:
        path = reviews / name
        path.write_text(
            f"# Blind Review\nreview_target: {target}\nintegration_state_id: \n"
            f"spec_digest: {spec}\ndiff_sha256: {diff_sha}\n\n(empty diff)\n",
            encoding="utf-8",
        )
        return path

    paths, ledger = SimpleNamespace(runs_dir=run_dir.parent), SimpleNamespace()
    select = runner._select_blind_review_pack
    monkeypatch.setattr(runner, "_live_review_target_state", lambda **_kw: ("", "spec-live"))
    workspace_brief = TaskBrief(goal="review", role=TaskRole.VERIFY_REVIEW, review_target="workspace_diff")
    workspace_pack = write_pack("blind-workspace.md", "workspace_diff", "spec-live", "diff-live")
    stale_workspace_pack = write_pack("blind-workspace-stale.md", "workspace_diff", "spec-old", "diff-old")
    # Pinned workspace_diff packs with matching spec_digest are preserved so replay detects live drift;
    # stale spec_digest packs are skipped/rebuilt.
    assert select([stale_workspace_pack, workspace_pack], run_id="phase1", run_dir=run_dir,
                  brief=workspace_brief, ledger=ledger, paths=paths)[0] == workspace_pack
    assert select([stale_workspace_pack], run_id="phase1", run_dir=run_dir, brief=workspace_brief,
                  ledger=ledger, paths=paths) == (None, {})

    task_brief = TaskBrief(goal="review", role=TaskRole.VERIFY_REVIEW, review_target="t-target")
    task_pack = reviews / "blind-task.md"
    task_pack.write_text(
        "# Blind Review\nreview_target: t-target\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-current\n"
        "truncated: false\ntarget_diff_files: [\"src/a.py\"]\np0_p1_omitted_files: []\n",
        encoding="utf-8",
    )
    target_write_brief = TaskBrief(goal="edit", access="write", write_scope=["src/a.py"])
    # Executed task targets (any non-None result_json, including blank/corrupt) always rebuild;
    # only an existing unexecuted row (`result_json is None`) preserves a caller-pinned pack.
    unexecuted_ledger = SimpleNamespace(
        list_tasks=lambda _run_id: [{
            "task_id": "t-target",
            "brief_json": target_write_brief.model_dump_json(),
            "result_json": None,
        }]
    )
    assert select([task_pack], run_id="phase1", run_dir=run_dir, brief=task_brief,
                  ledger=unexecuted_ledger, paths=paths)[0] == task_pack
    for bad_or_executed in (
        SimpleNamespace(list_tasks=lambda _run_id: [{
            "task_id": "t-target",
            "brief_json": target_write_brief.model_dump_json(),
            "result_json": json.dumps({"observed": {"diff_files": ["src/a.py"], "checks": [{"id": "c1", "passed": False, "exit_code": 1}]}}),
        }]),
        SimpleNamespace(list_tasks=lambda _run_id: [{
            "task_id": "t-target",
            "brief_json": target_write_brief.model_dump_json(),
            "result_json": " ",
        }]),
        SimpleNamespace(list_tasks=lambda _run_id: [{"task_id": "t-target"}]),
        SimpleNamespace(list_tasks=lambda _run_id: []),
    ):
        assert select([task_pack], run_id="phase1", run_dir=run_dir, brief=task_brief,
                      ledger=bad_or_executed, paths=paths) == (None, {})

    # Legacy or malformed truncated packs missing valid P0/P1 JSON string-list headers must never be reused.
    legacy_trunc = reviews / "blind-legacy-trunc.md"
    legacy_trunc.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: true\nomitted_files: [\"src/a.py\"]\n",
        encoding="utf-8",
    )
    missing_p0_only = reviews / "blind-missing-p0.md"
    missing_p0_only.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: true\n"
        "target_diff_files: [\"src/a.py\"]\n",
        encoding="utf-8",
    )
    missing_targets_only = reviews / "blind-missing-targets.md"
    missing_targets_only.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: true\n"
        "p0_p1_omitted_files: [\"src/a.py\"]\n",
        encoding="utf-8",
    )
    conflicting_trunc = reviews / "blind-conflicting-trunc.md"
    conflicting_trunc.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: false\ndiff_truncated: true\n",
        encoding="utf-8",
    )
    malformed_p0_json = reviews / "blind-malformed-p0.md"
    malformed_p0_json.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: true\n"
        "target_diff_files: [\"src/a.py\"]\np0_p1_omitted_files: {not-valid-json\n",
        encoding="utf-8",
    )
    for bad_pack in (legacy_trunc, missing_p0_only, missing_targets_only, conflicting_trunc, malformed_p0_json):
        assert select([bad_pack], run_id="phase1", run_dir=run_dir, brief=workspace_brief,
                      ledger=ledger, paths=paths) == (None, {})
    assert runner._is_review_pack_truncated({"truncated": "false", "diff_truncated": "true"}) is True
    assert runner._is_review_pack_truncated({"truncated": "true", "diff_truncated": "false"}) is True
    assert runner._is_review_pack_truncated({"truncated": "false", "diff_truncated": "false"}) is False
    modern_trunc = reviews / "blind-modern-trunc.md"
    modern_trunc.write_text(
        "# Blind Review\nreview_target: workspace_diff\nintegration_state_id: \n"
        "spec_digest: spec-live\ndiff_sha256: diff-live\ntruncated: true\n"
        "target_diff_files: [\"src/a.py\"]\np0_p1_omitted_files: [\"src/a.py\"]\n",
        encoding="utf-8",
    )
    assert select([legacy_trunc, missing_p0_only, missing_targets_only, conflicting_trunc, malformed_p0_json, modern_trunc],
                  run_id="phase1", run_dir=run_dir, brief=workspace_brief,
                  ledger=ledger, paths=paths)[0] == modern_trunc

    # Ledger failure during initial _live_review_target_state lookup must also fail closed.
    monkeypatch.undo()
    failing_ledger = SimpleNamespace(
        get_run=lambda _run_id: {},
        list_tasks=lambda _run_id: (_ for _ in ()).throw(RuntimeError("db locked")),
    )
    assert select([task_pack], run_id="phase1", run_dir=run_dir, brief=task_brief,
                  ledger=failing_ledger, paths=paths) == (None, {})


def test_task_target_review_rebuilds_when_check_outcome_changes_with_same_patch(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Even when a target task's retry has the exact same patch, a changed check outcome (PASS -> FAIL)
    # must reach the reviewer via a freshly rebuilt blind pack (never reusing the earlier PASS pack).
    from oh_bros.quality.blind_review import build_blind_review_pack

    target_id = phase1.task(lab, "target-impl", access="write", write_scope=["core.py"])
    diff_path = lab.paths.runs_dir / "phase1" / "tasks" / target_id / "a1" / "diff.patch"
    diff_path.parent.mkdir(parents=True, exist_ok=True)
    diff_path.write_text(
        "diff --git a/core.py b/core.py\n--- a/core.py\n+++ b/core.py\n@@ -1 +1 @@\n-answer = 17\n+answer = 18\n",
        encoding="utf-8",
    )

    def set_target_checks(passed: bool, rc: int) -> None:
        obs = {
            "diff_files": ["core.py"],
            "untracked_files": [],
            "diff_artifact_ref": str(diff_path),
            "checks": [{"id": "unit", "passed": passed, "exit_code": rc}],
        }
        import sqlite3
        from contextlib import closing

        with closing(sqlite3.connect(lab.db.db_path)) as conn, conn:
            conn.execute(
                "UPDATE tasks SET result_json = ? WHERE task_id = ?",
                (json.dumps({"observed": obs}), target_id),
            )

    set_target_checks(True, 0)
    pass_pack = build_blind_review_pack("phase1", target=target_id, ledger=lab.db, paths=lab.paths).pack_path
    assert "unit=PASS(rc=0)" in pass_pack.read_text(encoding="utf-8")

    # Retry produces the exact same patch, but the check now FAILS.
    set_target_checks(False, 1)
    review_id = phase1.task(
        lab,
        "review-after-retry",
        role="verify_review",
        review_target=target_id,
        upstream_refs=[str(pass_pack)],
    )
    monkeypatch.setattr(
        lab.runner,
        "evaluate_review_evidence",
        lambda *_a, **_kw: SimpleNamespace(effective_verdict="pass", coverage_ok=True, uncovered_diff_files=[]),
    )
    result = lab.runner.execute_task(review_id, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    assert "unit=FAIL(rc=1)" in prompt and "unit=PASS(rc=0)" not in prompt


def test_resumed_verify_review_always_inlines_blind_pack_and_ledger_feedback(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A resumed verify_review must never suppress the blind review pack via use_resume_delta,
    # AND must still forward feedback stored on the ledger's continue decision.
    from oh_bros.contracts import DecisionKind

    (lab.repo / "core.py").write_text("answer = 99\n", encoding="utf-8")
    tid = phase1.task(
        lab,
        "resume-review-fresh-pack",
        role="verify_review",
        review_target="workspace_diff",
        files=["core.py"],
        session_mode="resume",
        resume_session_id="sid-review",
    )
    row = lab.db.get_task(tid)
    lab.db.record_decision(
        run_id="phase1",
        task_id=tid,
        expected_revision=row["revision"],
        decision=DecisionKind.CONTINUE,
        feedback="Ledger continue feedback: check boundary conditions.",
    )
    monkeypatch.setattr(
        lab.runner,
        "evaluate_review_evidence",
        lambda *_a, **_kw: SimpleNamespace(effective_verdict="pass", coverage_ok=True, uncovered_diff_files=[]),
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    assert "Blind Review Pack" in prompt and "+answer = 99" in prompt
    assert "Ledger continue feedback: check boundary conditions." in prompt
    assert "Resume Delta" not in prompt


# ── Runner integration behavior ─────────────────────────────────────────────


def test_resume_delta_skips_full_context_pack(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        lab.runner, "build_context_pack", lambda **_kw: pytest.fail("resume must not rebuild a full ContextPack")
    )
    tid = phase1.task(
        lab,
        "resume-delta",
        files=["core.py"],
        session_mode="resume",
        resume_session_id="sid-delta",
    )
    result = lab.runner.execute_task(tid, paths=lab.paths, feedback="Apply only the parser fix.")
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    assert len(prompt) <= 4096
    assert "Resume Delta" in prompt and "full brief/pack is already in the resumed session transcript" in prompt
    assert "Apply only the parser fix." in prompt
    assert "## Pre-Hydrated Workspace Context (Host-Verified)" not in prompt


def test_verify_review_inlines_only_the_blind_pack(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    extras = lab.paths.runs_dir / "phase1" / "extras"
    extras.mkdir(parents=True, exist_ok=True)
    extra_a = extras / "ref-a.txt"
    extra_b = extras / "ref-b.txt"
    extra_a.write_text("EXTRA_REF_A_MARKER\n", encoding="utf-8")
    extra_b.write_text("EXTRA_REF_B_MARKER\n", encoding="utf-8")
    seen: dict[str, Any] = {}

    def fake_review(
        text: str,
        *,
        diff_truncated: bool = False,
        tool_use_count: int = 0,
        supports_tool_events: bool = False,
        **_extra: Any,
    ) -> SimpleNamespace:
        seen.update(
            text=text,
            diff_truncated=diff_truncated,
            tool_use_count=tool_use_count,
            supports_tool_events=supports_tool_events,
        )
        return SimpleNamespace(effective_verdict="approve", coverage_ok=True, uncovered_diff_files=[])

    monkeypatch.setattr(lab.runner, "evaluate_review_evidence", fake_review)
    tid = phase1.task(
        lab,
        "review-isolation",
        role="verify_review",
        review_target="workspace_diff",
        files=["core.py"],
        upstream_refs=[str(extra_a), str(extra_b)],
    )
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    prompt = worker.turns[-1][1]
    assert "Blind Review Pack" in prompt
    assert "EXTRA_REF_A_MARKER" not in prompt and "EXTRA_REF_B_MARKER" not in prompt
    assert seen["supports_tool_events"] is True


def test_token_usage_is_accumulated_and_persisted(lab: Any, worker: Any) -> None:
    import sqlite3

    usage = {
        "type": "turn.completed",
        "usage": {
            "input_tokens": 100,
            "cached_input_tokens": 40,
            "output_tokens": 25,
            "reasoning_output_tokens": 10,
            "cost_usd": 0.125,
        },
        "total_cost_usd": 0.125,
    }
    worker.scripts["token-telemetry"] = f"print({json.dumps(json.dumps(usage))}, flush=True)\n"
    tid = phase1.task(lab, "token-telemetry", role="explore", files=["core.py"])
    result = lab.runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    observed = result.observed
    assert (observed.input_tokens, observed.cached_input_tokens) == (100, 40)
    assert (observed.output_tokens, observed.reasoning_output_tokens) == (25, 10)
    assert observed.cost_usd == pytest.approx(0.125)
    with sqlite3.connect(lab.paths.db_path) as conn:
        row = conn.execute(
            "SELECT input_tokens, cached_input_tokens, output_tokens, reasoning_output_tokens "
            "FROM telemetry WHERE task_id = ?",
            (tid,),
        ).fetchone()
    assert row == (100, 40, 25, 10)


def test_crash_report_preserves_collected_tokens(
    lab: Any, worker: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    usage = {
        "type": "turn.completed",
        "usage": {
            "input_tokens": 77,
            "cached_input_tokens": 21,
            "output_tokens": 13,
            "reasoning_output_tokens": 5,
            "cost_usd": 0.05,
        },
        "total_cost_usd": 0.05,
    }
    worker.scripts["token-crash"] = f"print({json.dumps(json.dumps(usage))}, flush=True)\n"

    def boom(**_kw: Any) -> Any:
        raise RuntimeError("post-token crash")

    monkeypatch.setattr(lab.runner, "evaluate_runtime_ratchet", boom)
    tid = phase1.task(lab, "token-crash", access="write", write_scope=["core.py"], files=["core.py"])
    with pytest.raises(RuntimeError, match="post-token crash"):
        lab.runner.execute_task(tid, paths=lab.paths)
    row = lab.db.get_task(tid)
    assert row is not None and row["result_json"]
    observed = json.loads(row["result_json"])["observed"]
    assert (observed["input_tokens"], observed["cached_input_tokens"]) == (77, 21)
    assert (observed["output_tokens"], observed["reasoning_output_tokens"]) == (13, 5)
    assert observed["cost_usd"] == pytest.approx(0.05)


def test_tool_call_budget_aborts_before_wall_timeout(
    lab: Any, worker: Any
) -> None:
    lines = []
    for index in range(4):
        payload = {
            "type": "item.started",
            "item": {"type": "command_execution", "id": f"call-{index}"},
        }
        lines.append(f"print({json.dumps(json.dumps(payload))}, flush=True)")
        lines.append("time.sleep(0.02)")
    worker.scripts["budget-guard"] = "\n".join(lines) + "\ntime.sleep(30)\n"
    tid = phase1.task(
        lab,
        "budget-guard",
        role="explore",
        files=["core.py"],
        max_tool_calls=2,
        timeout_s=60,
    )
    started = time.monotonic()
    result = lab.runner.execute_task(tid, paths=lab.paths)
    elapsed = time.monotonic() - started
    assert result.state.value == "interrupted"
    assert result.observed.failure_kind == FailureKind.TIMEOUT
    assert result.observed.failure_detail.startswith("tool_call_budget_exceeded:")
    assert result.observed.tool_use_count >= 2
    assert elapsed < 20.0
    # A caller-configured budget must never permanently open a mode breaker.
    assert not any(
        str(breaker.get("key", "")).startswith("mode:") for breaker in lab.db.list_breakers()
    )


def test_post_exit_tool_budget_reconciliation_only_honors_the_live_guard() -> None:
    reconcile = runner._post_exit_tool_budget_abort
    assert reconcile(live_guard_aborted=False, exit_code=0, completed_turn=True,
                     tool_use_count=9, max_tool_calls=2) is False
    assert reconcile(live_guard_aborted=False, exit_code=1, completed_turn=False,
                     tool_use_count=9, max_tool_calls=2) is False
    assert reconcile(live_guard_aborted=True, exit_code=137, completed_turn=False,
                     tool_use_count=2, max_tool_calls=2) is True


def test_sandbox_three_strikes_aborts_before_wall_timeout(
    lab: Any, worker: Any
) -> None:
    lines = []
    for index in range(3):
        payload = {
            "type": "item.completed",
            "item": {
                "type": "command_execution",
                "id": f"broken-{index}",
                "exit_code": 1,
                "aggregated_output": "SetNamedSecurityInfoW failed",
            },
        }
        lines.append(f"print({json.dumps(json.dumps(payload))}, flush=True)")
        lines.append("time.sleep(0.02)")
    worker.scripts["sandbox-strikes"] = "\n".join(lines) + "\ntime.sleep(30)\n"
    tid = phase1.task(lab, "sandbox-strikes", role="explore", files=["core.py"], timeout_s=60)
    started = time.monotonic()
    result = lab.runner.execute_task(tid, paths=lab.paths)
    elapsed = time.monotonic() - started
    assert result.state.value == "failed"
    assert result.observed.failure_kind == FailureKind.SANDBOX_BROKEN
    assert result.observed.failure_detail.startswith("windows_sandbox:")
    assert "3 consecutive sandbox tool failures" in result.observed.failure_detail
    assert elapsed < 20.0
