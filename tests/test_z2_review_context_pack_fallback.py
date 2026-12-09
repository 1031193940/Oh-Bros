"""Runner regressions for the optional verify_review ContextPack fallback."""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1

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
def test_review_paths_limit_files_and_skip_disjoint_targets(lab, run_task):
    scope = ["src/**"]
    obs, prompt = run_task("partial-overlap", review_paths=scope, files=["src/a.py", "other/b.py"])
    assert phase1.read_json(Path(obs["context_pack_ref"]))["included_files"] == ["src/a.py"]
    assert "inside = 41" in prompt and "outside = 89" not in prompt
    with patch.object(lab.runner, "build_context_pack") as build:
        obs, prompt = run_task("disjoint", review_paths=scope, files=["other/b.py"])
    build.assert_not_called()
    assert obs["context_pack_ref"] is None and HEADING not in prompt
