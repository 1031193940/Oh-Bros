"""Runner regressions for the optional verify_review ContextPack fallback."""

import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros.contracts import TaskBrief
from oh_bros.runner import _review_pack_has_diff
from oh_bros.workspace.context_pack import build_context_pack
from oh_bros.workspace.project_contract import ProjectContract

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker
HEADING = "## Pre-Hydrated Workspace Context (Host-Verified)"


@pytest.fixture
def run_task(lab, worker):
    def run(name, role="verify_review", **fields):
        tid = phase1.task(lab, name, role=role, **fields)
        result = lab.runner.execute_task(tid, paths=lab.paths)
        assert result.state.value == "succeeded", result.observed.failure_detail
        goal, prompt, _ = worker.turns[-1]
        assert goal == name
        return json.loads(lab.db.get_task(tid)["result_json"])["observed"], prompt
    return run


def test_unset_target_injects_file_and_reuses_cache(run_task):
    first, prompt = run_task("cold", files=["core.py"])
    assert HEADING in prompt and "answer = 17" in prompt
    assert not first["context_pack_cache_hit"] and Path(first["context_pack_ref"]).is_file()
    second, prompt = run_task("warm", files=["core.py"])
    assert second["context_pack_cache_hit"] and second["context_pack_ref"] == first["context_pack_ref"]
    assert HEADING in prompt and "answer = 17" in prompt


def test_empty_workspace_diff_adds_file_context(run_task):
    obs, prompt = run_task("empty-diff", review_target="workspace_diff", files=["core.py"])
    assert "(empty diff)" in prompt and "context_chars: 0" in prompt
    assert obs["context_pack_ref"] and HEADING in prompt and "answer = 17" in prompt


def test_nonempty_workspace_diff_skips_builder(lab, run_task):
    phase1.put(lab.repo, "core.py", "answer = 29\n")
    with patch.object(lab.runner, "build_context_pack") as build:
        obs, prompt = run_task("active-diff", review_target="workspace_diff", files=["core.py"])
    build.assert_not_called()
    assert "+answer = 29" in prompt and HEADING not in prompt
    assert obs["context_pack_ref"] is None


def test_no_targets_skip_builder_and_missing_file_omits_reference(lab, run_task):
    with patch.object(lab.runner, "build_context_pack") as build:
        obs, prompt = run_task("no-targets", files=[])
    build.assert_not_called()
    assert obs["context_pack_ref"] is None and HEADING not in prompt
    obs, prompt = run_task("missing-file", files=["absent.py"])
    assert obs["context_pack_ref"] is None and HEADING not in prompt


_IDENTITIES = ("Author: Alice", "codex", "kimi-code", "claude-code")
_SOURCE = '"""Fixture\n' + "\n".join(_IDENTITIES) + '\n"""\napi_key = "super-secret-value-9999"\n'


@pytest.mark.parametrize("lab", [{"core.py": _SOURCE}], indirect=True)
def test_review_redacts_prompt_and_preserves_shared_cache(run_task):
    review, prompt = run_task("blind", files=["core.py"])
    context = prompt.split(HEADING, 1)[1].split("\n## ", 1)[0]
    for value in (*_IDENTITIES, "super-secret-value-9999"):
        assert value not in context
    assert "[REDACTED_AUTHOR]" in context and "[REDACTED_SECRET]" in context
    cache = phase1.read_json(Path(review["context_pack_ref"]))
    assert _SOURCE.strip() in cache["rendered_markdown"]
    explore, prompt = run_task("explore-original", role="explore", files=["core.py"])
    assert explore["context_pack_cache_hit"] and explore["context_pack_ref"] == review["context_pack_ref"]
    assert _SOURCE.strip() in prompt


@pytest.mark.parametrize("lab", [{"src/a.py": "inside = 41\n", "other/b.py": "outside = 89\n"}], indirect=True)
def test_review_paths_limit_files_and_skip_disjoint_targets(run_task):
    scope = ["src/**"]
    obs, prompt = run_task("partial-overlap", review_paths=scope, files=["src/a.py", "other/b.py"])
    assert phase1.read_json(Path(obs["context_pack_ref"]))["included_files"] == ["src/a.py"]
    assert "inside = 41" in prompt and "outside = 89" not in prompt
    obs, prompt = run_task("disjoint", review_paths=scope, files=["other/b.py"])
    assert obs["context_pack_ref"] is None and HEADING not in prompt


@pytest.mark.parametrize("lab", [{
    "src/a.py": "def compute():\n    return 41\n",
    "src/use.py": "inside = compute()\n",
    "other/b.py": "outside = compute()\n",
    "tests/check.py": "outside_check_body = 89\n",
}], indirect=True)
def test_review_scope_limits_files_and_check_references(run_task):
    args = dict(review_paths=["src/**"], acceptance_criteria=[phase1.criterion("gate", "python tests/check.py")])
    obs, prompt = run_task("with-callers", files=["src/a.py"], **args)
    pack = phase1.read_json(Path(obs["context_pack_ref"]))
    assert pack["included_files"] == ["src/a.py"]
    # Wave 2B: noisy regex callers are opt-in; only the reviewed file body is inlined.
    assert pack["symbol_callers"] == []
    assert "def compute()" in prompt and "other/b.py" not in prompt
    assert "outside_check_body" not in prompt
    for name in ("disjoint-check", "cached-disjoint-check"):
        obs, prompt = run_task(name, files=["other/b.py"], **args)
        assert obs["context_pack_ref"] is None and not obs["context_pack_cache_hit"]
        assert HEADING not in prompt


@pytest.mark.parametrize("lab", [{
    "src/a.py": "inside = 41\n",
    "src/secret_long.py": "long_name = 13\n",
    "other/b.py": "outside = 89\n",
}], indirect=True)
@pytest.mark.parametrize(("files", "write_scope", "scope", "expected"), [
    (["src/*.py"], [], "src/?.py", ["src/a.py"]),
    (["src"], [], "src/a.py", ["src/a.py"]),
    (["src/**"], [], "src/a.py", ["src/a.py"]),
    ([], ["src/*.py"], "src/?.py", ["src/a.py"]),
    ([], ["src/a.py"], "src/**", ["src/a.py"]),
    ([], [], "src/**", ["src/a.py", "src/secret_long.py"]),
])
def test_review_intersects_concrete_files(run_task, files, write_scope, scope, expected):
    obs, prompt = run_task("intersection", files=files, write_scope=write_scope, review_paths=[scope])
    assert phase1.read_json(Path(obs["context_pack_ref"]))["included_files"] == expected
    assert "inside = 41" in prompt and "outside = 89" not in prompt
    assert ("long_name = 13" in prompt) == ("src/secret_long.py" in expected)


def test_prose_only_review_skips_builder(lab, run_task):
    with patch.object(lab.runner, "build_context_pack") as build:
        obs, prompt = run_task("prose", files=[], acceptance_criteria=[phase1.criterion("No bugs", None)])
    build.assert_not_called()
    assert obs["context_pack_ref"] is None and HEADING not in prompt


_EMPTY_HASH = hashlib.sha256(b"").hexdigest()


@pytest.mark.parametrize(("metadata", "has_diff"), [
    ({}, True),
    ({"diff_sha256": "invalid"}, True),
    ({"diff_sha256": _EMPTY_HASH}, False),
    ({"diff_sha256": _EMPTY_HASH, "context_chars": " 0 ", "truncated": " False ",
      "diff_truncated": "", "omitted_files": " [] "}, False),
    ({"diff_sha256": _EMPTY_HASH, "truncated": "true"}, True),
    ({"diff_sha256": _EMPTY_HASH, "diff_truncated": " TRUE "}, True),
    ({"diff_sha256": _EMPTY_HASH, "omitted_files": '["src/app.py"]'}, True),
    ({"diff_sha256": _EMPTY_HASH, "context_chars": "10"}, True),
    ({"diff_sha256": _EMPTY_HASH, "context_chars": "unknown"}, True),
    ({"diff_sha256": _EMPTY_HASH, "truncated": "unknown"}, True),
    ({"diff_sha256": _EMPTY_HASH, "omitted_files": "null"}, True),
])
def test_review_pack_empty_metadata(metadata, has_diff):
    assert _review_pack_has_diff(metadata) is has_diff


@pytest.mark.parametrize(("field", "fallback"), [
    ("truncated: true", False),
    ("diff_truncated: true", False),
    ('omitted_files: ["src/app.py"]', False),
    ("context_chars: malformed", False),
    ("", True),  # Older packs only reported the diff hash.
])
def test_runner_reads_stored_review_metadata(lab, run_task, field, fallback):
    state_id, spec_digest = lab.runner._live_review_target_state(
        run_id="phase1", target="integration", ledger=lab.db, paths=lab.paths
    )
    path = phase1.put(
        lab.paths.runs_dir / "phase1" / "reviews",
        "blind-stored.md",
        f"# Blind Review\nreview_target: integration\nintegration_state_id: {state_id}\n"
        f"spec_digest: {spec_digest}\ndiff_sha256: {_EMPTY_HASH}\n{field}\n\n(empty diff)",
    )
    with patch.object(lab.runner, "build_context_pack", wraps=build_context_pack) as build:
        obs, prompt = run_task("stored-pack", review_target="integration", upstream_refs=[str(path)], files=["core.py"])
    assert "(empty diff)" in prompt
    assert build.call_count == int(fallback)
    assert (obs["context_pack_ref"] is not None) == fallback
    assert (HEADING in prompt) == fallback


def test_actual_integration_snapshot_empty_then_changed(lab, run_task):
    run_dir = lab.paths.runs_dir / "phase1"
    snapshot = run_dir / "integration" / "snapshot"
    phase1.task(lab, "seed-integration")
    lab.db.set_run_integration_info("phase1", worktree=str(snapshot))
    phase1.put(run_dir / "baseline_snapshot", "core.py", "answer = 17\n")
    phase1.put(snapshot, "core.py", "answer = 17\n")
    args = dict(review_target="integration", files=["core.py"])
    obs, prompt = run_task("empty-integration", **args)
    assert "(empty diff)" in prompt and HEADING in prompt and obs["context_pack_ref"]
    phase1.put(snapshot, "core.py", "answer = 83\n")
    with patch.object(lab.runner, "build_context_pack") as build:
        obs, prompt = run_task("changed-integration", **args)
    build.assert_not_called()
    assert "+answer = 83" in prompt and HEADING not in prompt and obs["context_pack_ref"] is None


def test_cache_key_preserves_v3_and_isolates_review_scopes(lab, tmp_path):
    args = dict(work_dir=lab.repo, project_root=lab.repo, base_commit=lab.head,
                brief=TaskBrief(goal="inspect", files=["core.py"]), contract=ProjectContract(), cache_dir=tmp_path / "packs")
    payload = {
        "v": "v3", "repo_hash": hashlib.sha256(str(lab.repo.resolve()).encode()).hexdigest()[:16],
        "commit_or_fp": lab.head, "write_scope": [], "files": ["core.py"], "checks": [],
        "baseline": {}, "max_chars": 20_000, "max_lines_per_file": 120, "include_callers": False,
    }
    legacy_id = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:24]
    for scope in (None, []):
        assert build_context_pack(**args, allowed_paths=scope).pack_id == legacy_id
    scoped = build_context_pack(**args, allowed_paths=["core.py", "src/**"])
    assert scoped.pack_id != legacy_id and not scoped.cache_hit
    warm = build_context_pack(**args, allowed_paths=["./src/**", "./core.py"])
    assert warm.pack_id == scoped.pack_id and warm.cache_hit


@pytest.mark.parametrize("use_commit", [True, False])
def test_fingerprint_tracks_only_permitted_changes(lab, tmp_path, use_commit):
    args = dict(work_dir=lab.repo, project_root=lab.repo, base_commit=lab.head if use_commit else None,
                brief=TaskBrief(goal="inspect", files=["core.py"]), contract=ProjectContract(),
                cache_dir=tmp_path / "packs", allowed_paths=["core.py"])
    phase1.put(lab.repo, "core.py", "answer = 22\n")
    first = build_context_pack(**args)
    phase1.put(lab.repo, "outside.py", "outside = 12\n")
    warm = build_context_pack(**args)
    assert warm.pack_id == first.pack_id and warm.cache_hit
    phase1.put(lab.repo, "core.py", "answer = 23\n")
    changed = build_context_pack(**args)
    assert changed.pack_id != first.pack_id and "answer = 23" in changed.rendered_markdown


@pytest.mark.parametrize("lab", [{"tests/check.py": "check_was_embedded = True\n"}], indirect=True)
def test_executable_check_can_supply_the_only_file(run_task):
    obs, prompt = run_task("check-only", acceptance_criteria=[phase1.criterion("check", "python tests/check.py")])
    assert phase1.read_json(Path(obs["context_pack_ref"]))["included_files"] == ["tests/check.py"]
    assert HEADING in prompt and "check_was_embedded = True" in prompt


@pytest.mark.parametrize("lab", [{"binary.dat": b"\x00\xff"}], indirect=True)
def test_review_with_no_renderable_text_omits_reference(run_task):
    obs, prompt = run_task("binary-file", files=["binary.dat"])
    assert "unavailable=[binary.dat]" in prompt
    assert HEADING not in prompt and obs["context_pack_ref"] is None and not obs["context_pack_cache_hit"]
