import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import mcp_server as mcp
from oh_bros import runner
from oh_bros.contracts import ContextBudgetConfig, CredentialStatus, FileDelivery, NormalizedEvent, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import build_competing_group_blind_pack, pack_manifest_path
from oh_bros.storage.artifacts import ARTIFACT_MAX_BYTES, cap_mcp_json, index_artifact_file
from oh_bros.storage.host_context import get_host_projection_bytes
from oh_bros.workspace.context_pack import ContextPack

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker


def test_artifact_views_and_projection(tmp_path):
    paths = resolve_paths()
    report = paths.runs_dir / "fixture" / "report.md"
    report.parent.mkdir(parents=True)
    report.write_bytes("# Part One\n内容\n# Part Two\nend\n".encode())
    size = 0

    def read(view, section=None, **kwargs):
        nonlocal size
        raw = mcp.oh_bros_artifact(str(report), view=view, section=section, **kwargs)
        assert len(raw.encode()) <= ARTIFACT_MAX_BYTES
        size += len(raw.encode())
        assert get_host_projection_bytes(paths, "fixture")["artifact"] == size
        return json.loads(raw)

    index = read(" INDEX ")
    assert index["ok"] and index["total_sections"] == 2
    for section in (index["sections"][0]["id"], "Part One"):
        page = read("section", section, expected_sha256=index["sha256"])
        assert page["ok"] and page["content"] == "# Part One\n内容\n"
    assert read("section", "s2", offset=11)["content"] == "end\n"
    for title, error in (("missing", "section_not_found"), ("Part", "section_ambiguous")):
        result = read("section", title)
        assert not result["ok"] and result["error"] == error
    for view in ("index", "section"):
        stale = read(view, "s1", expected_sha256="0" * 64)
        assert not stale["ok"] and stale["error"] == "stale_artifact"
        for denied in (tmp_path / "outside", report.with_name(".env"), report.with_name("ledger.db")):
            assert "Access denied" in json.loads(mcp.oh_bros_artifact(str(denied), view=view, section="s1"))["error"]
    for view, error in (("other", "view must be one of: raw, index, section."),
                        ("section", "section is required when view='section'.")):
        assert json.loads(mcp.oh_bros_artifact(str(report), view=view, section=" "))["error"] == error


def test_diff_context_marker_is_not_a_closing_fence(tmp_path):
    path = tmp_path / "review.md"
    diff = b"diff --git a/file b/file\n ```\n+line\n"
    path.write_bytes(b"```diff\n" + diff + b"```\n# After\n")
    section, after = index_artifact_file(path)["sections"]
    assert section["kind"] == "diff_file" and section["bytes"] == len(diff)
    assert after["title"] == "After"


def test_capped_receipt_preserves_arena_refs():
    payload = dict(ok=True, run_id="r", task_id="t", blind_review_pack="p", arena_meta_ref="a", review_pack_mode="arena", huge="x" * 10000)
    receipt = json.loads(cap_mcp_json(payload, max_bytes=220))
    assert receipt["arena_meta_ref"] == "a" and receipt["review_pack_mode"] == "arena"


@pytest.mark.parametrize("covered, truncated", [(True, False), (False, False), (True, True)])
def test_arena_prepare_select_and_judge(lab, worker, monkeypatch, covered, truncated):
    agent = lab.db.get_agent_record("codex")
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    lab.db.save_agent_record(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda *args, **kwargs: [agent])
    run_dir = lab.paths.runs_dir / "phase1"
    run_dir.mkdir(parents=True, exist_ok=True)
    for family in ("alpha", "bravo"):
        task_id = phase1.task(lab, family, agent=family, role="design", competing_group="arch")
        report = run_dir / f"{family}.md"
        body = f"Proposal from {family}" + (" detail" * 5000 if truncated else "")
        report.write_text(body, encoding="utf-8")
        result = json.dumps({"observed": {"report_artifact_ref": str(report)}})
        with closing(sqlite3.connect(lab.db.db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?", (result, task_id))

    def prepare(request="judge", target="competing_group:arch", access="read_only", role="verify_review"):
        return json.loads(mcp.oh_bros_prepare(
            "phase1", request, str(lab.repo), "Pick a base", role=role, access=access, review_target=target,
            background="  Score designs  ", acceptance_criteria=[{"id": "R1", "text": "Low latency"}],
            review_paths=["core.py"],
        ))

    assert "Invalid competing_group" in prepare(target="competing_group:")["error"]
    assert "access='read_only'" in prepare(access="write")["error"]
    assert "role='verify_review'" in prepare(role="design")["error"]
    receipt = prepare()
    assert receipt["ok"], receipt
    assert receipt["review_pack_mode"] == "arena"
    pack = Path(receipt["blind_review_pack"])
    meta = Path(receipt["arena_meta_ref"])
    binding = json.loads(pack_manifest_path(pack).read_bytes())["arena_binding_sha256"]
    assert meta == run_dir / "arena" / "snapshots" / binding / "meta.json"
    assert json.loads(meta.read_bytes())["rubric"] == "Score designs\n\n- R1: Low latency"
    brief = TaskBrief.model_validate_json(lab.db.get_task(receipt["task_id"])["brief_json"])
    assert {"alpha", "bravo"} <= set(brief.exclude_families)
    assert brief.upstream_refs == [str(pack)]
    brief.upstream_refs.append(str(run_dir / "handoff.md"))
    with closing(sqlite3.connect(lab.db.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (brief.model_dump_json(), receipt["task_id"]))
    replay = prepare()
    assert replay["review_pack_mode"] == "arena" and replay["arena_meta_ref"] == str(meta)
    assert replay["blind_review_pack"] == str(pack) and pack.match("blind-arena-arch-*.md")
    assert "approved_checks: {}\napproved_check_specs: {}" in pack.read_text(encoding="utf-8")

    def select():
        return runner._select_blind_review_pack(
            [pack], run_id="phase1", run_dir=run_dir, brief=brief, ledger=lab.db, paths=lab.paths,
        )

    with patch.object(runner, "_live_review_target_state") as live:
        selected, headers = select()
        assert selected == pack and headers["review_target"] == brief.review_target
        live.assert_not_called()
    assert runner._prepare_context_pack_brief(brief, review_meta=headers, all_checks=[], work_dir=lab.repo) is None
    evidence = "\n## Coverage\n- [ac:R1] Candidate B has lower latency." if covered else ""
    verdict = f"## Status\ndone\n## Summary\nVerdict: pass{evidence}\n## Findings\n- none\n## Open Questions\n- none"
    adapter = runner.get_adapter("codex", paths=lab.paths)
    monkeypatch.setattr(type(adapter), "extract_final_text", lambda self, **kwargs: verdict)
    judged = runner.execute_task(receipt["task_id"], paths=lab.paths)
    assert judged.state.value == "succeeded", judged.observed.failure_detail
    observed = judged.observed
    assert observed.arena_coverage_version == 2 and observed.arena_raw_verdict == "pass"
    assert observed.arena_binding_sha256 == binding and observed.arena_candidates_total == 2
    assert observed.arena_rubric_complete is covered
    assert observed.arena_rubric_missing == ([] if covered else ["R1"])
    assert observed.review_coverage_ok is (covered and not truncated)
    assert observed.review_verdict == ("pass" if covered and not truncated else "unverified")
    assert bool(observed.arena_coverage_reasons) is (not covered or truncated)
    prompt = worker.turns[-1][1]
    assert "competing_group:" not in prompt and "phase1" not in prompt and "<workspace>" in prompt
    assert receipt["task_id"] in prompt and "Anonymous reports: Candidate A" in prompt
    assert "## Candidate A" in prompt and "## Candidate B" in prompt and "- R1: Low latency" in prompt
    assert "Proposal from alpha" not in prompt and "Proposal from bravo" not in prompt
    manifest = pack_manifest_path(pack)
    for linked in (pack.parent, pack, manifest):
        with patch.object(runner, "is_reparse_or_symlink", side_effect=lambda path: path == linked):
            assert select() == (None, {})
    manifest.write_text("{}", encoding="utf-8")
    assert select() == (None, {})
    with closing(sqlite3.connect(lab.db.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET access='write' WHERE task_id=?", (task_id,))
    assert "read_only" in prepare("write-candidate")["error"]


def test_single_letter_identities_preserve_prose():
    paths = resolve_paths()
    report = paths.runs_dir / "stub" / "report.md"
    report.parent.mkdir(parents=True)
    report.write_bytes(b"A or B")
    ledger = Mock(get_run=lambda run: {"objective": "Compare"}, list_tasks=lambda run: [
        dict(task_id=name, family=name, competing_group="arch", state="succeeded", access="read_only",
             result_json={"observed": {"report_artifact_ref": str(report)}}) for name in ("a", "b")
    ])
    ledger.list_finding_adjudications.return_value = []
    pack, _ = build_competing_group_blind_pack("stub", group_name="arch", ledger=ledger, paths=paths)
    assert pack.pack_path.read_bytes().count(b"A or B") == 2


@pytest.mark.parametrize("legacy", [False, True])
def test_runner_counts_delivered_bodies_and_renders_checks(lab, worker, monkeypatch, legacy):
    check_cmd = f'"{sys.executable}" -c "import core; assert core.answer == 17"'
    kinds = ["full", "ranges", "outline", "omitted", "unavailable"]
    pack = ContextPack(
        pack_id="fixture", base_commit=lab.head, included_files=["core.py", "a.py", "b.py"],
        deliveries=[] if legacy else [FileDelivery(path=kind, representation=kind) for kind in kinds],
        rendered_markdown=f"### Effective Grading Checks\n- `AC1` (must_pass): `{check_cmd}`\n- `AC2` (warn): `echo repo`",
    )
    monkeypatch.setattr(runner, "build_context_pack", lambda **kwargs: pack)
    task = phase1.task(lab, "inspect", files=["core.py"], role="explore", acceptance_criteria=[
        {"id": "AC1", "text": "inline", "check": check_cmd, "mode": "must_pass"}, {"id": "AC2", "text": "prose"},
    ])
    with patch.object(runner, "compute_context_gap", wraps=runner.compute_context_gap) as gap:
        result = runner.execute_task(task, paths=lab.paths)
        assert result.state.value == "succeeded", (
            result.observed.failure_kind, result.observed.checks, result.observed.failure_detail,
        )
        assert gap.call_args.kwargs["context_pack_included_count"] == (3 if legacy else 2)
    prompt = worker.turns[-1][1]
    assert ("outline=[outline]" in prompt) == (not legacy)
    assert prompt.count(check_cmd) == 1 and "echo repo" in prompt and "(see Acceptance Criteria above)" in prompt


def test_cumulative_adapter_cannot_report_a_window_peak():
    tracker = Mock()
    tracker.context_byte_counters.return_value = (10, 0, 0)
    event = NormalizedEvent(kind="other", raw={"sessionUpdate": "usage_update", "used": 900, "size": 1000})
    options = dict(cfg=ContextBudgetConfig(), brief=TaskBrief(goal="test"), adapter_kind="codex",
                   agent_transport="codex", prompt_bytes=10, use_resume_delta=False, workspace_reused=False, tracker=tracker)
    previous = runner._round_context([event], previous=None, **options)
    assert previous.peak_input_tokens == 900
    for events in ([event], []):
        current = runner._round_context(events, previous=previous, context_signal="cumulative_only", **options)
        assert current.peak_input_tokens is None and current.peak_source == current.confidence == "none"


def test_arena_skill_parity():
    root = Path(__file__).resolve().parents[1]
    skill = "skills/bros-arena/SKILL.md"
    public = (root / "plugins/oh-bros" / skill).read_bytes()
    assert public == (root / "src/oh_bros/assets/plugin" / skill).read_bytes()
    assert b"\r" not in public and "competing_group:" in public.decode("utf-8") and b"arena_meta_ref" in public
