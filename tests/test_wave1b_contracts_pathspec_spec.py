"""Frozen cross-family specification tests for Wave 1B task T1B-1.

Covers `docs/dev/v0.3-wave1b-contracts.md` T1B-1 (AC1B-1.1 .. AC1B-1.4):
- AC1B-1.1: Additive defaults on `TaskBrief` and `ObservedReport` plus legacy v0.2.0 JSON round-trip.
- AC1B-1.2: Trailing-slash preservation for dot-directories (`conf.d/`, `v1.0/`), file-like vs directory
  authorization, symmetric overlap, and `Ledger.prepare_task` scope-lease enforcement in both orders.
- AC1B-1.3: Leaf-only matching for file-like globs, exact glob-vs-glob NFA product intersection,
  zero-false-negatives invariant against `path_matches_pattern`, and bounded NFA state cap.
- AC1B-1.4: Unified `scope_lock.path_matches_any` (with optional `basename_fallback`), delegation from
  `scope_guard._matches_any` / `_matches_protected`, and nested `_is_env_managed` detection.

Brand-new production symbols (`path_matches_any`) are resolved lazily inside tests via `getattr` so
`pytest --collect-only` exits 0 cleanly on the pre-implementation baseline.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

from oh_bros.contracts import AccessMode, ObservedReport, TaskBrief, TaskRole
from oh_bros.storage.sqlite_ledger import Ledger, ScopeConflictError
from oh_bros.workspace import scope_guard, scope_lock
from oh_bros.workspace.scope_lock import (
    normalize_pattern,
    path_matches_pattern,
    patterns_overlap,
    scopes_overlap,
)


def _prepare_write_task(
    ledger: Ledger,
    *,
    run_id: str,
    request_id: str,
    project_root: Path,
    write_scope: list[str],
) -> dict[str, object]:
    brief = TaskBrief(
        role=TaskRole.IMPLEMENT,
        goal=f"Write task {request_id}",
        access=AccessMode.WRITE,
        write_scope=write_scope,
    )
    row, created = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(project_root),
        brief=brief,
        agent_id="codex",
        family="openai",
        model="gpt-5.4",
        effort="high",
    )
    assert created is True
    return row


# ─────────────────────────────────────────────────────────────────────────────
# AC1B-1.1: Core contracts additive defaults & legacy v0.2.0 JSON compatibility
# ─────────────────────────────────────────────────────────────────────────────


def test_ac1b_1_1_task_brief_defaults() -> None:
    brief = TaskBrief(goal="x")
    assert brief.tool_idle_timeout_s == 300
    assert brief.task_profile is None
    assert brief.requires_shell is None
    assert brief.competing_group is None
    assert brief.review_paths == []

    # Default factory must create distinct list instances across TaskBrief objects.
    other = TaskBrief(goal="y")
    brief.review_paths.append("src/app.py")
    assert other.review_paths == []


def test_ac1b_1_1_observed_report_defaults() -> None:
    report = ObservedReport(
        agent_id="codex",
        family="openai",
        cwd="/tmp/wt",
        exit_code=0,
        duration_s=1.25,
    )
    assert report.input_tokens is None
    assert report.output_tokens is None
    assert report.cost_usd is None
    assert report.review_independence == "independent"


def test_ac1b_1_1_new_contract_fields_round_trip() -> None:
    brief = TaskBrief(
        goal="implement feature",
        task_profile="backend-heavy",
        requires_shell=True,
        competing_group="t1b-2",
        review_paths=["src/oh_bros/contracts.py", "src/oh_bros/workspace/scope_lock.py"],
        tool_idle_timeout_s=450,
    )
    brief_rt = TaskBrief.model_validate_json(brief.model_dump_json())
    assert brief_rt.task_profile == "backend-heavy"
    assert brief_rt.requires_shell is True
    assert brief_rt.competing_group == "t1b-2"
    assert brief_rt.review_paths == [
        "src/oh_bros/contracts.py",
        "src/oh_bros/workspace/scope_lock.py",
    ]
    assert brief_rt.tool_idle_timeout_s == 450

    report = ObservedReport(
        agent_id="codex",
        family="openai",
        cwd="/tmp/wt",
        exit_code=0,
        duration_s=2.5,
        input_tokens=1234,
        output_tokens=567,
        cost_usd=0.042,
        review_independence="degraded",
    )
    report_rt = ObservedReport.model_validate_json(report.model_dump_json())
    assert report_rt.input_tokens == 1234
    assert report_rt.output_tokens == 567
    assert report_rt.cost_usd == pytest.approx(0.042)
    assert report_rt.review_independence == "degraded"


def test_ac1b_1_1_legacy_v0_2_0_task_brief_json_round_trip() -> None:
    # Legacy v0.2.0 payload lacking Wave 1B fields and specifying legacy tool_idle_timeout_s=90.
    legacy_with_explicit_timeout = json.dumps(
        {
            "role": "implement",
            "risk": "medium",
            "goal": "legacy task",
            "access": "write",
            "write_scope": ["src/app.py"],
            "tool_idle_timeout_s": 90,
            "frozen_paths": ["tests/"],
        }
    )
    parsed_explicit = TaskBrief.model_validate_json(legacy_with_explicit_timeout)
    assert parsed_explicit.goal == "legacy task"
    assert parsed_explicit.tool_idle_timeout_s == 90
    assert parsed_explicit.task_profile is None
    assert parsed_explicit.requires_shell is None
    assert parsed_explicit.competing_group is None
    assert parsed_explicit.review_paths == []

    re_parsed_explicit = TaskBrief.model_validate_json(parsed_explicit.model_dump_json())
    assert re_parsed_explicit == parsed_explicit

    # Legacy minimal v0.2.0 payload omitting tool_idle_timeout_s picks up the new default 300.
    legacy_minimal = json.dumps({"goal": "minimal legacy task"})
    parsed_minimal = TaskBrief.model_validate_json(legacy_minimal)
    assert parsed_minimal.goal == "minimal legacy task"
    assert parsed_minimal.tool_idle_timeout_s == 300
    assert parsed_minimal.task_profile is None
    assert parsed_minimal.requires_shell is None
    assert parsed_minimal.competing_group is None
    assert parsed_minimal.review_paths == []

    re_parsed_minimal = TaskBrief.model_validate_json(parsed_minimal.model_dump_json())
    assert re_parsed_minimal == parsed_minimal


def test_ac1b_1_1_legacy_v0_2_0_observed_report_json_round_trip() -> None:
    # Legacy v0.2.0 ObservedReport JSON without input_tokens, output_tokens, cost_usd, review_independence.
    legacy_report_json = json.dumps(
        {
            "agent_id": "claude-code",
            "family": "anthropic",
            "model": "claude-opus-5.5",
            "cwd": "/tmp/worktree",
            "exit_code": 0,
            "duration_s": 4.2,
            "failure_kind": "none",
            "diff_files": ["src/app.py"],
            "sandbox_mode_used": "native",
        }
    )
    parsed = ObservedReport.model_validate_json(legacy_report_json)
    assert parsed.agent_id == "claude-code"
    assert parsed.family == "anthropic"
    assert parsed.diff_files == ["src/app.py"]
    assert parsed.input_tokens is None
    assert parsed.output_tokens is None
    assert parsed.cost_usd is None
    assert parsed.review_independence == "independent"

    re_parsed = ObservedReport.model_validate_json(parsed.model_dump_json())
    assert re_parsed == parsed


# ─────────────────────────────────────────────────────────────────────────────
# AC1B-1.2: Trailing-slash preservation, file-vs-dir semantics & Ledger leases
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("conf.d/", "conf.d/"),
        ("v1.0/", "v1.0/"),
        ("./src/", "src"),
        ("docs/", "docs"),
        ("./conf.d/", "conf.d/"),
        (".\\conf.d\\", "conf.d/"),
        ("conf.d///", "conf.d/"),
        ("nested/v1.0/", "nested/v1.0/"),
        ("conf.d", "conf.d"),
        ("README.md", "README.md"),
        ("/", "*"),
        ("", "*"),
    ],
)
def test_ac1b_1_2_normalize_pattern_preserves_dot_dir_trailing_slash(raw: str, expected: str) -> None:
    assert normalize_pattern(raw) == expected


@pytest.mark.parametrize(
    ("rel_path", "pattern", "expected"),
    [
        ("conf.d/x.conf", "conf.d/", True),
        ("conf.d/sub/x.conf", "conf.d/", True),
        ("conf.d", "conf.d/", True),
        ("conf.d_other/x.conf", "conf.d/", False),
        ("conf.d/x.conf", "conf.d", False),
        ("v1.0/app.py", "v1.0/", True),
        ("v1.0/sub/app.py", "v1.0/", True),
        ("README.md/x.py", "README.md", False),
        ("README.md", "README.md", True),
        ("src/app.py/nested.py", "src/app.py", False),
        ("src/app.py", "src/app.py", True),
    ],
)
def test_ac1b_1_2_path_matches_pattern_file_like_vs_dot_dir(
    rel_path: str, pattern: str, expected: bool
) -> None:
    assert path_matches_pattern(rel_path, pattern) is expected


@pytest.mark.parametrize(
    ("pat_a", "pat_b", "expected"),
    [
        ("conf.d/", "conf.d/x.conf", True),
        ("conf.d/", "conf.d/sub/x.conf", True),
        ("v1.0/", "v1.0/*.py", True),
        ("conf.d/", "*.conf", True),
        ("v1.0/", "*.py", True),
        ("conf.d/", "other.d/", False),
        ("v1.0/", "v2.0/*.py", False),
        ("*.py", "README.md", False),
        ("README.md", "README.md/x.py", False),
        ("src/app.py", "src/app.py/child.py", False),
    ],
)
def test_ac1b_1_2_patterns_overlap_dot_dirs_and_file_like_symmetric(
    pat_a: str, pat_b: str, expected: bool
) -> None:
    assert patterns_overlap(pat_a, pat_b) is expected
    assert patterns_overlap(pat_b, pat_a) is expected


@pytest.mark.parametrize(
    ("first_scope", "second_scope"),
    [
        (["conf.d/"], ["*.conf"]),
        (["*.conf"], ["conf.d/"]),
        (["conf.d/"], ["conf.d/x.conf"]),
        (["conf.d/x.conf"], ["conf.d/"]),
        (["v1.0/"], ["v1.0/*.py"]),
        (["v1.0/*.py"], ["v1.0/"]),
    ],
)
def test_ac1b_1_2_ledger_prepare_task_rejects_dot_dir_overlaps_in_both_orders(
    tmp_path: Path, first_scope: list[str], second_scope: list[str]
) -> None:
    ledger = Ledger(tmp_path / "scope_leases.sqlite")
    _prepare_write_task(
        ledger,
        run_id="run-dotdir",
        request_id="req-1",
        project_root=tmp_path,
        write_scope=first_scope,
    )
    with pytest.raises(ScopeConflictError) as exc_info:
        _prepare_write_task(
            ledger,
            run_id="run-dotdir",
            request_id="req-2",
            project_root=tmp_path,
            write_scope=second_scope,
        )
    assert exc_info.value.conflicts


@pytest.mark.parametrize(
    ("first_scope", "second_scope"),
    [
        (["*.py"], ["README.md"]),
        (["README.md"], ["*.py"]),
        (["src/auth_*.py"], ["src/billing_*.py"]),
        (["src/billing_*.py"], ["src/auth_*.py"]),
    ],
)
def test_ac1b_1_2_ledger_prepare_task_admits_disjoint_parallel_writers_control(
    tmp_path: Path, first_scope: list[str], second_scope: list[str]
) -> None:
    ledger = Ledger(tmp_path / "scope_disjoint.sqlite")
    row1 = _prepare_write_task(
        ledger,
        run_id="run-disjoint",
        request_id="req-1",
        project_root=tmp_path,
        write_scope=first_scope,
    )
    row2 = _prepare_write_task(
        ledger,
        run_id="run-disjoint",
        request_id="req-2",
        project_root=tmp_path,
        write_scope=second_scope,
    )
    assert row1["task_id"] != row2["task_id"]


# ─────────────────────────────────────────────────────────────────────────────
# AC1B-1.3: File-like glob authorization, exact glob NFA overlap & bounded cap
# ─────────────────────────────────────────────────────────────────────────────


def test_ac1b_1_3_file_like_glob_authorizes_leaf_not_descendants() -> None:
    assert path_matches_pattern("src/auth_a.py/auth_b.ts", "src/auth_*.py") is False
    assert path_matches_pattern("src/auth_a.py", "src/auth_*.py") is True
    assert path_matches_pattern("src/a.py", "*.py") is True
    assert path_matches_pattern("src/a.py/other.ts", "*.py") is False


@pytest.mark.parametrize(
    ("pat_a", "pat_b", "expected"),
    [
        ("src/auth_*.py", "src/billing_*.py", False),
        ("src/auth_*.py", "src/auth_*.ts", False),
        ("src/auth_*.py", "src/auth_a.py/*.ts", False),
        ("src/auth_*.py/", "src/auth_a.py/*.ts", True),
        ("src/auth_*.py", "src/*_v2.py", True),
        ("src/a*", "src/ab/*.py", True),
        ("src/a?", "src/ab/*.py", True),
        ("tests/**/test_*.py", "tests/test_a.py", True),
        ("tests/**/test_*.py", "tests/unit/test_a.py", True),
        ("tests/**/test_*.py", "tests/helper.py", False),
        ("src/*.py", "src/*.ts", False),
    ],
)
def test_ac1b_1_3_glob_overlap_exactness_symmetric(
    pat_a: str, pat_b: str, expected: bool
) -> None:
    assert patterns_overlap(pat_a, pat_b) is expected
    assert patterns_overlap(pat_b, pat_a) is expected


@pytest.mark.parametrize(
    ("pat_a", "pat_b", "witness"),
    [
        ("conf.d/", "conf.d/x.conf", "conf.d/x.conf"),
        ("conf.d/", "*.conf", "conf.d/x.conf"),
        ("v1.0/", "v1.0/*.py", "v1.0/app.py"),
        ("v1.0/", "v1.0/**/test_*.py", "v1.0/test_a.py"),
        ("v1.0/", "v1.0/**/test_*.py", "v1.0/unit/test_a.py"),
        ("src/auth_*.py", "src/*_v2.py", "src/auth_login_v2.py"),
        ("src/a*", "src/ab/*.py", "src/ab/x.py"),
        ("src/a?", "src/ab/*.py", "src/ab/x.py"),
        ("src/auth_*.py/", "src/auth_a.py/*.ts", "src/auth_a.py/sub.ts"),
        ("tests/**/test_*.py", "tests/test_a.py", "tests/test_a.py"),
        ("tests/**/test_*.py", "tests/unit/test_a.py", "tests/unit/test_a.py"),
        ("tests/**/test_*.py", "tests/unit", "tests/unit/test_a.py"),
        ("tests/**/test_*.py", "**/test_a.py", "tests/test_a.py"),
        ("src/auth_[ab].py", "src/auth_[bc].py", "src/auth_b.py"),
        ("pkg/v1.*", "pkg/v1.0/mod.py", "pkg/v1.0/mod.py"),
        ("pkg/v1.*/", "pkg/v1.0/mod.py", "pkg/v1.0/mod.py"),
        ("a/**/b/**/c.py", "a/b/c.py", "a/b/c.py"),
        ("a/**/b/**/c.py", "a/x/b/y/z/c.py", "a/x/b/y/z/c.py"),
        ("a/**/b", "a/b/*.py", "a/b/file.py"),
        ("a/**/b", "a/x/b/*.py", "a/x/b/file.py"),
        ("src/sub/", "*.py", "src/sub/mod.py"),
        ("*.py", "*_test.py", "src/foo_test.py"),
        ("src/?_foo.py", "src/a_*.py", "src/a_foo.py"),
    ],
)
def test_ac1b_1_3_zero_false_negatives_witness_matrix(
    pat_a: str, pat_b: str, witness: str
) -> None:
    assert path_matches_pattern(witness, pat_a) is True, (witness, pat_a)
    assert path_matches_pattern(witness, pat_b) is True, (witness, pat_b)
    assert patterns_overlap(pat_a, pat_b) is True, (pat_a, pat_b, witness)
    assert patterns_overlap(pat_b, pat_a) is True, (pat_b, pat_a, witness)
    assert scopes_overlap([pat_a], [pat_b]), (pat_a, pat_b)
    assert scopes_overlap([pat_b], [pat_a]), (pat_b, pat_a)


def test_ac1b_1_3_nfa_state_cap_completes_quickly_and_fails_closed() -> None:
    # 80 `*a` segments produce > 4096 reachable product states (81 * 81 = 6561) before the suffix,
    # neither pattern fnmatch-matches the other literally, and a concrete witness exists.
    pat_a = "src/" + "*a" * 80 + "*_x_*.py"
    pat_b = "src/" + "*a" * 80 + "*_y_*.py"
    witness = "src/" + "a" * 80 + "_x__y_.py"
    assert path_matches_pattern(witness, pat_a) is True
    assert path_matches_pattern(witness, pat_b) is True

    start_ab = time.monotonic()
    overlap_ab = patterns_overlap(pat_a, pat_b)
    elapsed_ab = time.monotonic() - start_ab

    start_ba = time.monotonic()
    overlap_ba = patterns_overlap(pat_b, pat_a)
    elapsed_ba = time.monotonic() - start_ba

    assert overlap_ab is True
    assert overlap_ba is True
    assert elapsed_ab < 1.0, f"NFA intersection (a, b) took {elapsed_ab:.3f}s (expected < 1.0s)"
    assert elapsed_ba < 1.0, f"NFA intersection (b, a) took {elapsed_ba:.3f}s (expected < 1.0s)"

    # Disjoint pathological multi-wildcard pair must also terminate quickly without hanging.
    pat_c = "src/" + "*a" * 80 + ".py"
    pat_d = "src/" + "*a" * 80 + ".ts"
    start_disjoint = time.monotonic()
    res_disjoint = patterns_overlap(pat_c, pat_d)
    elapsed_disjoint = time.monotonic() - start_disjoint
    assert isinstance(res_disjoint, bool)
    assert elapsed_disjoint < 1.0, f"Pathological glob check took {elapsed_disjoint:.3f}s"


# ─────────────────────────────────────────────────────────────────────────────
# AC1B-1.4: Unified path_matches_any & scope_guard delegation / env-managed dirs
# ─────────────────────────────────────────────────────────────────────────────


def test_ac1b_1_4_scope_lock_path_matches_any() -> None:
    path_matches_any = getattr(scope_lock, "path_matches_any", None)
    assert callable(path_matches_any), "scope_lock.path_matches_any must be defined"

    # Middle `**/` zero-or-more directory levels.
    assert path_matches_any("tests/test_a.py", ["tests/**/test_*.py"]) is True
    assert path_matches_any("tests/unit/sub/test_a.py", ["tests/**/test_*.py"]) is True
    assert path_matches_any("tests/unit/sub/helper.py", ["tests/**/test_*.py"]) is False

    # `basename_fallback` semantics (default False).
    assert path_matches_any("frontend/package-lock.json", ["package-lock.json"]) is False
    assert (
        path_matches_any(
            "frontend/package-lock.json", ["package-lock.json"], basename_fallback=False
        )
        is False
    )
    assert (
        path_matches_any(
            "frontend/package-lock.json", ["package-lock.json"], basename_fallback=True
        )
        is True
    )
    assert (
        path_matches_any(
            "packages/package-lock.json",
            ["packages/**/package-lock.json"],
            basename_fallback=True,
        )
        is True
    )
    assert (
        path_matches_any(
            "packages/a/b/package-lock.json",
            ["packages/**/package-lock.json"],
            basename_fallback=True,
        )
        is True
    )
    # Patterns containing `/` do NOT trigger basename fallback at unrelated directories.
    assert (
        path_matches_any(
            "other/package-lock.json",
            ["frontend/package-lock.json"],
            basename_fallback=True,
        )
        is False
    )
    # File-like pattern still does not match subdirectories even with basename_fallback=True.
    assert path_matches_any("README.md/x.py", ["README.md"], basename_fallback=False) is False
    assert (
        path_matches_any("sub/README.md/x.py", ["README.md"], basename_fallback=True) is False
    )
    # Backslashes and empty pattern list.
    assert (
        path_matches_any(
            "frontend\\package-lock.json", ["package-lock.json"], basename_fallback=True
        )
        is True
    )
    assert path_matches_any("src/app.py", []) is False

    if os.name == "nt":
        assert (
            path_matches_any(
                "frontend/Package-Lock.JSON", ["package-lock.json"], basename_fallback=True
            )
            is True
        )


def test_ac1b_1_4_scope_guard_matches_any_and_protected() -> None:
    # `_matches_any` delegates to `path_matches_any(..., basename_fallback=False)`.
    assert scope_guard._matches_any("tests/test_a.py", ["tests/**/test_*.py"]) is True
    assert scope_guard._matches_any("tests/unit/sub/test_a.py", ["tests/**/test_*.py"]) is True
    assert scope_guard._matches_any("tests/unit/sub/helper.py", ["tests/**/test_*.py"]) is False
    assert scope_guard._matches_any("frontend/package-lock.json", ["package-lock.json"]) is False
    assert scope_guard._matches_any("README.md/x.py", ["README.md"]) is False

    # `_matches_protected` delegates to `path_matches_any(..., basename_fallback=True)`.
    assert (
        scope_guard._matches_protected(
            "packages/package-lock.json", ["packages/**/package-lock.json"]
        )
        is True
    )
    assert (
        scope_guard._matches_protected(
            "packages/sub/deep/package-lock.json", ["packages/**/package-lock.json"]
        )
        is True
    )
    assert (
        scope_guard._matches_protected("frontend/package-lock.json", ["package-lock.json"])
        is True
    )
    assert scope_guard._matches_protected("a/b/c/uv.lock", ["uv.lock"]) is True
    assert (
        scope_guard._matches_protected(
            "other/package-lock.json", ["packages/**/package-lock.json"]
        )
        is False
    )
    assert (
        scope_guard._matches_protected(
            "src/app.py", ["package-lock.json", "packages/**/package-lock.json"]
        )
        is False
    )


@pytest.mark.parametrize(
    ("rel_path", "expected"),
    [
        ("frontend/node_modules/pkg/index.js", True),
        ("sub/.venv/lib/x.py", True),
        ("crates/.oh-bros-cargo-target/debug/a", True),
        ("a/b/node_modules/foo/bar.js", True),
        (".venv/bin/python", True),
        ("node_modules/pkg/index.js", True),
        (".oh-bros-cargo-target/debug/app", True),
        ("src/app.py", False),
        ("frontend/my_node_modules/index.js", False),
        ("sub/.venv_backup/lib/x.py", False),
        ("crates/my-.oh-bros-cargo-target/debug/a", False),
    ],
)
def test_ac1b_1_4_scope_guard_is_env_managed(rel_path: str, expected: bool) -> None:
    assert scope_guard._is_env_managed(rel_path) is expected


def test_ac1b_1_4_scope_guard_policy_uses_nested_env_and_globstar_protected() -> None:
    policy = scope_guard._Policy(
        read_only=False,
        write_scope=["packages/", "frontend/src/"],
        protected_paths=["packages/**/package-lock.json", "uv.lock"],
        allow_dependency_changes=False,
    )
    # Untracked nested env-managed file is ignored (never reverted, not a protected violation).
    assert policy.judge("frontend/node_modules/pkg/index.js", tracked=False) == (False, False)
    assert policy.judge("sub/.venv/lib/x.py", tracked=False) == (False, False)
    assert policy.judge("crates/.oh-bros-cargo-target/debug/a", tracked=False) == (False, False)

    # Tracked nested env-managed file outside write_scope is still reverted.
    assert policy.judge("frontend/node_modules/pkg/index.js", tracked=True) == (True, False)

    # Protected path matching middle `**/` inside directory write_scope is flagged & reverted.
    assert policy.judge("packages/package-lock.json", tracked=True) == (True, True)
    assert policy.judge("packages/sub/package-lock.json", tracked=True) == (True, True)
    # Slash-less protected path at any depth is flagged & reverted.
    assert policy.judge("frontend/src/uv.lock", tracked=True) == (True, True)
