"""P0-3 spec: blind-review coverage metadata, coverage-enforced evidence, and host read receipts."""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
from contextlib import closing, suppress
from pathlib import Path

import pytest

from oh_bros.contracts import AccessMode, ParsedFinding, RiskLevel, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths

RUN = "p0-review-coverage"
HAS_GIT = shutil.which("git") is not None


@pytest.fixture
def paths():
    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


def _ledger():
    from oh_bros.storage.sqlite_ledger import Ledger

    return Ledger(resolve_paths().db_path)


def _section(name: str, marker: str) -> str:
    return (
        f"diff --git a/{name} b/{name}\n"
        f"--- a/{name}\n"
        f"+++ b/{name}\n"
        f"@@ -0,0 +1 @@\n"
        f"+{marker}\n"
    )


def _task_with_diff(
    tmp_path: Path,
    names: list[str],
    markers: list[str],
    *,
    run_id: str = RUN,
    request_id: str = "coverage-pack",
) -> tuple[object, str]:
    ledger = _ledger()
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(tmp_path),
        brief=TaskBrief(goal="Inspect the change", access=AccessMode.READ_ONLY),
        agent_id="codex",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    patch_file = tmp_path / "coverage.patch"
    patch_file.write_text(
        "".join(_section(name, marker) for name, marker in zip(names, markers, strict=True)),
        encoding="utf-8",
    )
    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET result_json=? WHERE task_id=?",
            (
                json.dumps({"observed": {"diff_files": names, "diff_artifact_ref": str(patch_file)}}),
                task_id,
            ),
        )
    return ledger, task_id


def _native_review_task(
    tmp_path: Path,
    *,
    run_id: str = RUN,
    request_id: str = "native-review",
    state: str = "prepared",
    attempt: int = 0,
) -> str:
    ledger = _ledger()
    ledger.ensure_run(run_id, str(tmp_path))
    row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(tmp_path),
        brief=TaskBrief(
            goal="Review the workspace diff",
            role="verify_review",
            access=AccessMode.READ_ONLY,
            review_target="workspace_diff",
        ),
        agent_id="native:reviewer",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET state=?, attempt=? WHERE task_id=?", (state, attempt, task_id))
    return task_id


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    return result.stdout


def _make_directory_link(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        pass
    if os.name == "nt":
        result = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(link), str(target)],
            capture_output=True,
            text=True,
        )
        if result.returncode == 0:
            return
    pytest.skip("directory symlinks/junctions are not available on this host")


# ── Blind-review pack coverage metadata ────────────────────────────────────────


def test_pack_exposes_target_files_and_p0_p1_omitted_metadata(tmp_path, paths, monkeypatch):
    from oh_bros.quality import blind_review as blind

    names = ["docs/guide.md", "src/app.py", "src/hooks_cmd.py", "tests/test_app.py"]
    ledger, task_id = _task_with_diff(tmp_path, names, ["docs", "app", "hooks", "tests"])
    monkeypatch.setattr(blind, "_MAX_DIFF_CHARS", 0)
    built = blind.build_blind_review_pack(
        RUN, target=task_id, ledger=ledger, paths=paths, include_context_pack=False
    )

    expected_targets = sorted(names)
    expected_omitted = ["src/app.py", "src/hooks_cmd.py"]
    assert built.target_diff_files == expected_targets
    assert built.p0_p1_omitted_files == expected_omitted
    assert built.omitted_files == expected_targets
    assert built.truncated is True

    metadata = blind.parse_blind_review_pack_metadata(built.pack_path)
    assert json.loads(metadata["target_diff_files"]) == expected_targets
    assert json.loads(metadata["p0_p1_omitted_files"]) == expected_omitted

    lines = built.pack_path.read_text(encoding="utf-8").splitlines()
    omitted_index = next(index for index, line in enumerate(lines) if line.startswith("omitted_files: "))
    assert lines[omitted_index + 1] == f"target_diff_files: {json.dumps(expected_targets)}"
    assert lines[omitted_index + 2] == f"p0_p1_omitted_files: {json.dumps(expected_omitted)}"


def test_pack_without_truncation_reports_empty_p0_p1_omitted(tmp_path, paths):
    from oh_bros.quality import blind_review as blind

    names = ["src/app.py", "tests/test_app.py"]
    ledger, task_id = _task_with_diff(tmp_path, names, ["app", "tests"])
    built = blind.build_blind_review_pack(
        RUN, target=task_id, ledger=ledger, paths=paths, include_context_pack=False
    )

    assert built.target_diff_files == sorted(names)
    assert built.p0_p1_omitted_files == []
    assert built.omitted_files == []
    assert built.truncated is False
    metadata = blind.parse_blind_review_pack_metadata(built.pack_path)
    assert json.loads(metadata["p0_p1_omitted_files"]) == []


def test_suggest_review_shards_prioritizes_p0_p1_omitted_files():
    from oh_bros.quality.blind_review import suggest_review_shards

    changed = ["docs/guide.md", "src/app.py", "src/hooks_cmd.py", "tests/test_app.py", "zzz.txt"]
    omitted = ["src/hooks_cmd.py", "tests/test_app.py"]
    shards = suggest_review_shards(changed, omitted, max_files_per_shard=2)

    assert shards[0] == ["src/hooks_cmd.py"]
    flattened = [name for shard in shards for name in shard]
    assert sorted(flattened) == sorted(changed)
    assert len(flattened) == len(set(flattened)) == len(changed)
    assert all(0 < len(shard) <= 2 for shard in shards)
    assert suggest_review_shards(changed, omitted, max_files_per_shard=2) == shards
    assert all(len(shard) == 1 for shard in suggest_review_shards(changed, max_files_per_shard=0))


# ── Spec digest / patch hash binding ──────────────────────────────────────────


def test_spec_digest_binds_ac_kind_without_breaking_legacy_digests():
    from oh_bros.contracts import AcceptanceCriterion
    from oh_bros.quality.blind_review import compute_spec_digest

    fields = {"id": "AC-1", "text": "value is capped", "check": "pytest -q", "mode": "must_pass"}
    omitted_kind = TaskBrief(goal="g", acceptance_criteria=[AcceptanceCriterion(**fields)])
    explicit_none = TaskBrief(goal="g", acceptance_criteria=[AcceptanceCriterion(**fields, kind=None)])
    static = TaskBrief(goal="g", acceptance_criteria=[AcceptanceCriterion(**fields, kind="static")])
    behavioral = TaskBrief(goal="g", acceptance_criteria=[AcceptanceCriterion(**fields, kind="behavioral")])

    legacy = compute_spec_digest([omitted_kind])
    assert compute_spec_digest([explicit_none]) == legacy
    assert compute_spec_digest([static]) != legacy
    assert compute_spec_digest([behavioral]) != legacy
    assert compute_spec_digest([static]) != compute_spec_digest([behavioral])


def test_compute_patch_diff_sha256_matches_blind_review_pack(tmp_path, paths):
    from oh_bros.quality import blind_review as blind

    names = ["src/app.py", "docs/guide.md"]
    run_id = "p0-review-patch-hash"
    ledger, task_id = _task_with_diff(
        tmp_path, names, ["app-change", "docs-change"], run_id=run_id, request_id="patch-hash"
    )
    built = blind.build_blind_review_pack(
        run_id, target=task_id, ledger=ledger, paths=paths, include_context_pack=False
    )
    patch_text = (tmp_path / "coverage.patch").read_text(encoding="utf-8")

    expected = blind.compute_patch_diff_sha256(patch_text, names)
    assert built.diff_sha256 == expected
    assert len(expected) == 64


@pytest.mark.skipif(not HAS_GIT, reason="git is required")
def test_untracked_binary_content_changes_diff_sha256(tmp_path, paths):
    from oh_bros.quality import blind_review as blind

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    (repo / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    run_id = "p0-review-binary-hash"
    ledger = _ledger()
    ledger.ensure_run(run_id, str(repo))
    asset = repo / "asset.bin"

    asset.write_bytes(b"\x00A")
    first = blind.build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    first_live = blind.compute_live_workspace_diff_sha256(repo, run_dir=paths.runs_dir / run_id)

    asset.write_bytes(b"\x00B")
    second = blind.build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    second_live = blind.compute_live_workspace_diff_sha256(repo, run_dir=paths.runs_dir / run_id)

    assert "sha256=" in first.pack_path.read_text(encoding="utf-8")
    assert first.diff_sha256 != second.diff_sha256
    assert first_live == first.diff_sha256
    assert second_live == second.diff_sha256


def test_compute_live_workspace_diff_sha256_matches_snapshot_pack(tmp_path, paths):
    from oh_bros.quality import blind_review as blind

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "app.py").write_text("value = 2\n", encoding="utf-8")
    run_id = "p0-review-snapshot-hash"
    ledger = _ledger()
    ledger.ensure_run(run_id, str(workspace))
    baseline = paths.runs_dir / run_id / "baseline_snapshot"
    baseline.mkdir(parents=True)
    (baseline / "app.py").write_text("value = 1\n", encoding="utf-8")

    built = blind.build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    live = blind.compute_live_workspace_diff_sha256(workspace, run_dir=paths.runs_dir / run_id)

    assert live == built.diff_sha256


# ── Coverage-enforced review evidence ─────────────────────────────────────────


def test_pass_citing_unrelated_paths_is_downgraded():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected never_changed.py:12 and README.md:3.",
        diff_truncated=False,
        target_diff_files=["src/oh_bros/foo.py"],
    )

    assert result.effective_verdict == "unverified"
    assert result.evidence_ok is False
    assert result.coverage_ok is False
    assert result.uncovered_diff_files == ["src/oh_bros/foo.py"]
    assert "pass verdict cites no file from target_diff_files" in result.reasons


def test_pass_citing_actual_target_file_passes():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/oh_bros/foo.py:42; invariant still holds.",
        diff_truncated=False,
        target_diff_files=["docs/guide.md", "src/oh_bros/foo.py"],
    )

    assert result.effective_verdict == "pass"
    assert result.evidence_ok is True
    assert result.coverage_ok is True
    assert result.uncovered_diff_files == []


def test_pass_citing_absolute_worktree_path_matches_target(tmp_path):
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    absolute = str(tmp_path / "src" / "oh_bros" / "foo.py").replace("\\", "/")
    result = evaluate_review_evidence(
        f"Verdict: pass\nInspected {absolute}:42; invariant still holds.",
        diff_truncated=False,
        target_diff_files=["src/oh_bros/foo.py"],
    )
    assert absolute in result.cited_paths
    assert result.effective_verdict == "pass" and result.coverage_ok is True


def test_unique_short_citation_matches_but_ambiguous_basename_does_not():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    unique = evaluate_review_evidence(
        "Verdict: pass\nInspected foo.py:3; invariant holds.",
        diff_truncated=False,
        target_diff_files=["src/foo.py"],
    )
    assert unique.effective_verdict == "pass"

    ambiguous = evaluate_review_evidence(
        "Verdict: pass\nInspected foo.py:3; invariant holds.",
        diff_truncated=False,
        target_diff_files=["src/a/foo.py", "src/b/foo.py"],
    )
    assert ambiguous.effective_verdict == "unverified"
    assert ambiguous.coverage_ok is False
    assert ambiguous.uncovered_diff_files == ["src/a/foo.py", "src/b/foo.py"]


def test_path_matches_target_rejects_generic_basename():
    from oh_bros.quality.review_orchestrator import _path_matches_target

    assert _path_matches_target("src/foo.py", "src/foo.py") is True
    assert _path_matches_target("D:/worktree/src/foo.py", "src/foo.py") is True
    assert _path_matches_target("src/foo.py", "foo.py") is True
    assert _path_matches_target("foo.py", "src/foo.py") is False
    if os.name == "nt":
        assert _path_matches_target("SRC/Foo.PY", "src/foo.py") is True
    else:
        assert _path_matches_target("SRC/Foo.PY", "src/foo.py") is False


def test_truncated_pass_with_host_reads_covering_omitted_files_passes():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.",
        diff_truncated=True,
        tool_use_count=0,
        target_diff_files=["src/app.py", "src/hooks_cmd.py"],
        omitted_files=["src/hooks_cmd.py"],
        read_files=["src/hooks_cmd.py"],
    )

    assert result.effective_verdict == "pass"
    assert result.evidence_ok is True
    assert result.coverage_ok is True


def test_truncated_pass_missing_a_required_omitted_file_is_downgraded():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.",
        diff_truncated=True,
        tool_use_count=0,
        target_diff_files=["src/app.py", "src/hooks_cmd.py"],
        omitted_files=["src/hooks_cmd.py"],
        read_files=["src/app.py"],
    )

    assert result.effective_verdict == "unverified"
    assert result.coverage_ok is False
    assert result.uncovered_diff_files == ["src/hooks_cmd.py"]
    assert "pass verdict on truncated diff did not read required omitted files" in result.reasons


def test_truncated_pass_with_tool_use_but_no_receipts_still_passes():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.",
        diff_truncated=True,
        tool_use_count=3,
        target_diff_files=["src/app.py", "src/hooks_cmd.py"],
        omitted_files=["src/hooks_cmd.py"],
    )

    assert result.effective_verdict == "pass"
    assert result.coverage_ok is True


def test_truncated_pass_with_only_p2_p3_omitted_requires_some_evidence():
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    text = "Verdict: pass\nInspected src/app.py:1."
    zero = evaluate_review_evidence(
        text,
        diff_truncated=True,
        tool_use_count=0,
        target_diff_files=["src/app.py"],
        omitted_files=[],
    )
    assert zero.effective_verdict == "unverified"
    assert "pass verdict on a truncated diff without any reviewer tool use" in zero.reasons

    read = evaluate_review_evidence(
        text,
        diff_truncated=True,
        tool_use_count=0,
        target_diff_files=["src/app.py"],
        omitted_files=[],
        read_files=["src/app.py"],
    )
    assert read.effective_verdict == "pass"


def test_legacy_kwargs_remain_backward_compatible():
    from oh_bros.quality.review_orchestrator import ReviewEvidenceCheck, evaluate_review_evidence

    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/app.py:1.",
        diff_truncated=True,
        tool_use_count=0,
    )

    assert isinstance(result, ReviewEvidenceCheck)
    assert result.effective_verdict == "unverified"
    assert "pass verdict on a truncated diff without any reviewer tool use" in result.reasons
    assert result.coverage_ok is True
    assert result.uncovered_diff_files == []

    untruncated = evaluate_review_evidence(
        "Verdict: pass\nInspected src/app.py:1.",
        diff_truncated=False,
        tool_use_count=0,
    )
    assert untruncated.effective_verdict == "pass"


def test_expected_root_binds_absolute_read_receipts(tmp_path):
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    root = tmp_path / "repo"
    sibling = tmp_path / "repo2"
    inside = str(root / "src" / "app.py").replace("\\", "/")
    outside = str(sibling / "src" / "app.py").replace("\\", "/")
    text = "Verdict: pass\nInspected src/app.py:1; the coverage guard still holds."
    common = {
        "diff_truncated": True,
        "tool_use_count": 0,
        "target_diff_files": ["src/app.py"],
        "omitted_files": ["src/app.py"],
    }

    accepted = evaluate_review_evidence(text, read_files=[inside], expected_root=str(root), **common)
    assert accepted.effective_verdict == "pass"
    assert accepted.coverage_ok is True

    # `/repo2/...` must never match the `/repo` prefix (path-boundary check, not a string prefix).
    rejected = evaluate_review_evidence(text, read_files=[outside], expected_root=[str(root)], **common)
    assert rejected.effective_verdict == "unverified"
    assert rejected.coverage_ok is False
    assert rejected.uncovered_diff_files == ["src/app.py"]

    relative = evaluate_review_evidence(text, read_files=["src/app.py"], expected_root=str(root), **common)
    assert relative.effective_verdict == "pass"

    # Backward compatibility: without `expected_root`, absolute receipts keep working.
    legacy = evaluate_review_evidence(text, read_files=[outside], **common)
    assert legacy.effective_verdict == "pass"

    if os.name == "nt":
        upper = evaluate_review_evidence(
            text, read_files=[inside.upper()], expected_root=str(root).upper(), **common
        )
        assert upper.effective_verdict == "pass"


def test_expected_root_rejects_relative_parent_traversal(tmp_path):
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    root = tmp_path / "repo"
    result = evaluate_review_evidence(
        "Verdict: pass\nInspected src/auth.py:1; the guard holds.",
        diff_truncated=True,
        tool_use_count=0,
        target_diff_files=["src/auth.py"],
        omitted_files=["src/auth.py"],
        read_files=["../other_repo/src/auth.py"],
        expected_root=str(root),
    )

    assert result.effective_verdict == "unverified"
    assert result.coverage_ok is False
    assert result.uncovered_diff_files == ["src/auth.py"]
    assert "pass verdict on truncated diff did not read required omitted files" in result.reasons


def test_expected_root_relativizes_absolute_receipts_without_suffix_collision(tmp_path):
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    root = tmp_path / "repo"
    vendor_lookalike = str(root / "vendor" / "src" / "auth.py").replace("\\", "/")
    exact = str(root / "src" / "auth.py").replace("\\", "/")
    common = {
        "diff_truncated": True,
        "tool_use_count": 0,
        "target_diff_files": ["src/auth.py"],
        "omitted_files": ["src/auth.py"],
        "expected_root": str(root),
    }
    text = "Verdict: pass\nInspected src/auth.py:1; the guard holds."

    collision = evaluate_review_evidence(text, read_files=[vendor_lookalike], **common)
    assert collision.effective_verdict == "unverified"
    assert collision.coverage_ok is False
    assert collision.uncovered_diff_files == ["src/auth.py"]

    accepted = evaluate_review_evidence(text, read_files=[exact], **common)
    assert accepted.effective_verdict == "pass"
    assert accepted.coverage_ok is True


def test_out_of_root_receipt_cannot_bypass_truncated_zero_evidence_guard(tmp_path):
    from oh_bros.quality.review_orchestrator import evaluate_review_evidence

    root = tmp_path / "repo"
    common = {
        "diff_truncated": True,
        "tool_use_count": 0,
        "target_diff_files": ["src/app.py"],
        "omitted_files": [],
        "expected_root": str(root),
    }
    text = "Verdict: pass\nInspected src/app.py:1; invariant holds."

    rejected = evaluate_review_evidence(text, read_files=["/other_repo/unrelated.py"], **common)
    assert rejected.effective_verdict == "unverified"
    assert "pass verdict on a truncated diff without any reviewer tool use" in rejected.reasons

    accepted = evaluate_review_evidence(text, read_files=[str(root / "src" / "app.py")], **common)
    assert accepted.effective_verdict == "pass"


def test_non_git_snapshot_binary_mutation_changes_diff_sha256(tmp_path, paths):
    from oh_bros.quality import blind_review as blind

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    asset = workspace / "asset.bin"
    asset.write_bytes(b"\x00A")
    run_id = "p0-review-snapshot-binary"
    ledger = _ledger()
    ledger.ensure_run(run_id, str(workspace))
    baseline = paths.runs_dir / run_id / "baseline_snapshot"
    baseline.mkdir(parents=True)
    (baseline / "asset.bin").write_bytes(b"\x00B")

    first = blind.build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    first_live = blind.compute_live_workspace_diff_sha256(workspace, run_dir=paths.runs_dir / run_id)
    assert "sha256=" in first.pack_path.read_text(encoding="utf-8")
    assert first.diff_sha256 == first_live

    asset.write_bytes(b"\x00C")
    second = blind.build_blind_review_pack(
        run_id, target="workspace_diff", ledger=ledger, paths=paths, include_context_pack=False
    )
    assert second.diff_sha256 != first.diff_sha256


# ── Criterion-id extraction / high AST triggers ───────────────────────────────


def test_extract_cited_criterion_ids_from_findings_and_markers():
    from oh_bros.quality.review_orchestrator import extract_cited_criterion_ids

    findings = [
        ParsedFinding(severity="high", text="bad", criterion_id="AC-1"),
        {"criterion_id": "AC-2"},
        {"criterion_id": ""},
    ]
    text = "criterion_id: AC-2\n[ac:AC-3]\ncriterion = `AC-4`\nAC-1"
    assert extract_cited_criterion_ids(text, findings) == ["AC-1", "AC-2", "AC-3", "AC-4"]


def test_high_ast_triggers_include_a7_and_a8():
    from oh_bros.quality.review_orchestrator import _HIGH_AST_TRIGGERS

    assert {"A7", "A8"} <= _HIGH_AST_TRIGGERS


def test_delta_rereview_escalates_on_a7_suppression_addition():
    from oh_bros.quality.review_orchestrator import check_delta_rereview_eligibility

    patch = (
        "diff --git a/src/app.py b/src/app.py\n"
        "--- a/src/app.py\n"
        "+++ b/src/app.py\n"
        "@@ -1 +1 @@\n"
        "-value = compute()\n"
        "+value = compute()  # type: ignore\n"
    )
    decision = check_delta_rereview_eligibility(
        round_index=1,
        prev_spec_digest="spec",
        cur_spec_digest="spec",
        prev_files=["src/app.py"],
        delta_files=["src/app.py"],
        delta_loc=1,
        prev_findings_count=0,
        prev_was_full_unsharded=True,
        delta_diff_text=patch,
        prev_risk=RiskLevel.LOW,
    )
    assert "A7" in decision.triggered_ast_signals
    assert decision.eligible is False
    assert decision.session_mode == "full_cumulative_review"


# ── Host-observed native read receipts ────────────────────────────────────────


def test_handle_post_tool_records_native_review_reads(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool, load_host_read_files

    task_id = _native_review_task(tmp_path)
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "read_file", "args": {"Path": "src\\app.py"}},
        }
    )
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "Read", "args": {"file_path": "src/app.py"}},
        }
    )

    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / "a1"
    log_path = attempt_dir / HOST_READ_FILES_NAME
    assert log_path.is_file()
    assert len(log_path.read_text(encoding="utf-8").splitlines()) == 2
    assert load_host_read_files(attempt_dir) == ["src/app.py"]


def test_running_native_review_records_current_attempt(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool, load_host_read_files

    task_id = _native_review_task(tmp_path, state="running", attempt=3)
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "view_file", "args": {"AbsolutePath": "src/app.py"}},
        }
    )

    task_dir = paths.runs_dir / RUN / "tasks" / task_id
    assert load_host_read_files(task_dir / "a3") == ["src/app.py"]
    assert not (task_dir / "a4" / HOST_READ_FILES_NAME).exists()


def test_explicit_task_token_targets_only_that_review(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool, load_host_read_files

    first = _native_review_task(tmp_path, run_id="coverage-first", request_id="first")
    second = _native_review_task(tmp_path, run_id="coverage-second", request_id="second")
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "task_id": f"[oh-bros task={second}]",
            "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
        }
    )

    assert load_host_read_files(paths.runs_dir / "coverage-second" / "tasks" / second / "a1") == [
        "src/app.py"
    ]
    first_log = paths.runs_dir / "coverage-first" / "tasks" / first / "a1" / HOST_READ_FILES_NAME
    assert not first_log.exists()


def test_non_read_tool_does_not_record_a_receipt(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool

    task_id = _native_review_task(tmp_path)
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "edit_file", "args": {"Path": "src/app.py"}},
        }
    )

    assert not (
        paths.runs_dir / RUN / "tasks" / task_id / "a1" / HOST_READ_FILES_NAME
    ).exists()


def test_load_host_read_files_skips_malformed_and_deduplicates(tmp_path):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, load_host_read_files

    attempt_dir = tmp_path / "a1"
    attempt_dir.mkdir()
    (attempt_dir / HOST_READ_FILES_NAME).write_text(
        "\n".join(
            [
                "not json",
                json.dumps({"path": "src\\app.py"}),
                json.dumps({"path": "src/app.py"}),
                json.dumps({"path": 7}),
                "",
            ]
        ),
        encoding="utf-8",
    )
    assert load_host_read_files(attempt_dir) == ["src/app.py"]
    assert load_host_read_files(tmp_path / "missing") == []


def test_record_skips_symlinked_receipt_log(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool

    task_id = _native_review_task(tmp_path)
    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / "a1"
    attempt_dir.mkdir(parents=True)
    outside = tmp_path / "outside.jsonl"
    outside.write_text("", encoding="utf-8")
    try:
        (attempt_dir / HOST_READ_FILES_NAME).symlink_to(outside)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are not available on this host")

    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
        }
    )
    assert outside.read_text(encoding="utf-8") == ""


def test_no_task_and_no_workspace_records_nothing(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool

    task_id = _native_review_task(tmp_path, run_id="hooks-no-binding", request_id="no-binding")
    handle_post_tool({"toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}}})

    log_path = paths.runs_dir / "hooks-no-binding" / "tasks" / task_id / "a1" / HOST_READ_FILES_NAME
    assert not log_path.exists()


def test_two_concurrent_reviews_without_task_token_record_nothing(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool

    first = _native_review_task(tmp_path, run_id="hooks-ambiguous-first", request_id="ambiguous-first")
    second = _native_review_task(tmp_path, run_id="hooks-ambiguous-second", request_id="ambiguous-second")
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
        }
    )

    for run_id, task_id in (("hooks-ambiguous-first", first), ("hooks-ambiguous-second", second)):
        log_path = paths.runs_dir / run_id / "tasks" / task_id / "a1" / HOST_READ_FILES_NAME
        assert not log_path.exists()


def test_explicit_task_token_isolates_concurrent_reviews(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool, load_host_read_files

    first = _native_review_task(tmp_path, run_id="hooks-explicit-first", request_id="explicit-first")
    second = _native_review_task(tmp_path, run_id="hooks-explicit-second", request_id="explicit-second")
    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "task_id": f"[oh-bros task={first}]",
            "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
        }
    )

    first_dir = paths.runs_dir / "hooks-explicit-first" / "tasks" / first / "a1"
    second_log = paths.runs_dir / "hooks-explicit-second" / "tasks" / second / "a1" / HOST_READ_FILES_NAME
    assert load_host_read_files(first_dir) == ["src/app.py"]
    assert not second_log.exists()


def test_symlinked_attempt_dir_is_rejected_by_record_and_load(tmp_path, paths):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME, handle_post_tool, load_host_read_files

    task_id = _native_review_task(tmp_path, run_id="hooks-linked-attempt", request_id="linked-attempt")
    attempt_dir = paths.runs_dir / "hooks-linked-attempt" / "tasks" / task_id / "a1"
    outside = tmp_path / "outside-attempt"
    outside.mkdir()
    receipt = json.dumps({"path": "src/outside.py"})
    outside_log = outside / HOST_READ_FILES_NAME
    outside_log.write_text(receipt + "\n", encoding="utf-8")
    attempt_dir.parent.mkdir(parents=True, exist_ok=True)
    _make_directory_link(attempt_dir, outside)

    handle_post_tool(
        {
            "cwd": str(tmp_path),
            "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
        }
    )
    assert outside_log.read_text(encoding="utf-8").splitlines() == [receipt]

    # A junction/symlink on `attempt_dir` is rejected with and without an explicit receipts root.
    assert load_host_read_files(attempt_dir) == []
    assert load_host_read_files(attempt_dir, runs_root=paths.runs_dir) == []
    assert load_host_read_files(outside) == ["src/outside.py"]

    # Control: removing the link proves the same workspace-only binding DOES record when safe.
    removed = False
    with suppress(OSError):
        if attempt_dir.is_symlink():
            attempt_dir.unlink()
        else:
            attempt_dir.rmdir()
        removed = True
    if removed:
        handle_post_tool(
            {
                "cwd": str(tmp_path),
                "toolCall": {"name": "read_file", "args": {"Path": "src/app.py"}},
            }
        )
        assert load_host_read_files(attempt_dir) == ["src/app.py"]


def test_has_reparse_or_symlink_ancestor_normalizes_case_variant_stop_at(
    tmp_path, monkeypatch
):
    """The stop boundary is lexical and case-insensitive: a `d:`/`D:` drive mismatch must not
    make the walk escape above `stop_at`, while the boundary itself stays inclusive."""
    from oh_bros import hooks_cmd

    if os.name != "nt":
        pytest.skip("Windows drive-letter casing is only meaningful on Windows")

    stop_at = tmp_path / "runs"
    log_path = stop_at / "run-1" / "tasks" / "t-1" / "a1" / hooks_cmd.HOST_READ_FILES_NAME
    log_path.parent.mkdir(parents=True)
    raw = str(stop_at)
    case_variant = Path(raw[0].swapcase() + raw[1:])
    assert str(case_variant) != raw

    visited: list[Path] = []

    def fake_is_link(path: Path) -> bool:
        visited.append(Path(path))
        # Only the directory ABOVE the stop boundary is "linked": an implementation that misses
        # the case-variant boundary keeps ascending and would wrongly report True.
        return Path(path) == tmp_path

    monkeypatch.setattr(hooks_cmd, "_is_symlink_or_reparse", fake_is_link)
    assert hooks_cmd._has_reparse_or_symlink_ancestor(log_path, stop_at=case_variant) is False
    assert visited[0] == log_path
    assert stop_at in visited
    assert tmp_path not in visited  # never traversed above `stop_at`

    # The stop boundary itself is inclusive: a link AT `stop_at` is still detected.
    monkeypatch.setattr(
        hooks_cmd, "_is_symlink_or_reparse", lambda path: Path(path) == stop_at
    )
    assert hooks_cmd._has_reparse_or_symlink_ancestor(log_path, stop_at=case_variant) is True

