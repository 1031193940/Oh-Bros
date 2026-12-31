"""Arena v2 binds full reports before publishing a judge preview or revealing a mapping."""

import hashlib
import json
import os
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import mcp_server as mcp
from oh_bros import runner, task_ops
from oh_bros.contracts import CredentialStatus, TaskBrief, TaskState
from oh_bros.quality import arena_delivery as delivery, blind_review as blind
from oh_bros.quality.report_parser import ARENA_REVIEW_INSTRUCTIONS, render_worker_prompt
from oh_bros.storage.artifacts import is_arena_unblind_artifact
from oh_bros.storage.sqlite_ledger import CLAIMABLE_STATES, DECISION_IMMUTABLE_STATES
from oh_bros.ui.service import read_page
from oh_bros.workspace.context_pack import _open_file_fd_safe

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker
TARGET = "competing_group:arch"


def _digest(content):
    return hashlib.sha256(content).hexdigest()


def _json(path):
    return json.loads(path.read_bytes())


@pytest.fixture
def group(lab, monkeypatch):
    run_dir = lab.paths.runs_dir / "phase1"
    for agent in ("alpha", "bravo"):
        tid = phase1.task(lab, agent, agent=agent, role="design", competing_group="arch")
        report = phase1.put(run_dir, f"{agent}.md", (
            f"ALPHA bravo {lab.repo} {run_dir} arch {tid} t-abcdef1234\n"
            "Compare meta data and architecture. " + "文" * 3000
        ))
        result = json.dumps({"observed": {"report_artifact_ref": str(report)}})
        with lab.db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?", (result, tid))
    agent = lab.db.get_agent_record("codex")
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    lab.db.save_agent_record(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda *args, **kwargs: [agent])
    return run_dir


def _build(lab, rubric="Cost", **kwargs):
    return blind.build_competing_group_blind_pack(
        "phase1", group_name="arch", ledger=lab.db, paths=lab.paths, rubric=rubric, **kwargs,
    )


def _select(pack, rubric="Cost"):
    return delivery._select_arena_pack(
        [pack.pack_path], pack.pack_path.parent.parent, TARGET, "arch", live_rubric_sha256=_digest(rubric.encode()),
    )


def _state(lab, tid, state):
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state=? WHERE task_id=?", (state, tid))


def test_dag_bytes_catalog_neutral_view_and_immutable_conflict(group, lab):
    pack, meta = _build(lab, max_total_chars=300)
    binding = pack.arena_binding_sha256
    assert meta == group / "arena" / "snapshots" / binding / "meta.json"
    assert _json(group / "arena" / "arch.meta.json") == {
        "schema_version": "v2", "run_id": "phase1", "competing_group": "arch", "latest_binding_sha256": binding,
    }
    raw = pack.pack_path.read_bytes()
    assert raw == (meta.parent / "pack.md").read_bytes()
    assert pack.manifest_path.read_bytes() == (meta.parent / "manifest.json").read_bytes()
    manifest = _json(pack.manifest_path)
    assert manifest.pop("arena_binding_sha256") == binding
    assert binding == _digest(json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode())
    assert manifest["pack_sha256"] == _digest(raw) and "arena_delivery_digest" not in manifest
    assert manifest["arena_snapshot_sha256"] == pack.arena_snapshot_sha256
    assert manifest["rubric_sha256"] == _digest(b"Cost")
    assert binding.encode() not in raw and b"review_target: competing_group:arch" in raw
    view = blind.arena_judge_view(blind.render_blind_pack_for_prompt(pack.pack_path))
    assert view.startswith("# Blind Review Pack\n") and "review_target:" not in view
    assert "arena_candidates:" not in view and pack.pack_path.read_bytes() == raw
    assert pack.truncated and len(manifest["arena_candidates"]) == 2
    for row in manifest["arena_candidates"]:
        path = meta.parent / "bodies" / (row["label_slug"] + ".bin")
        data = path.read_bytes()
        assert row["full_sha256"] == _digest(data) and row["full_bytes"] == len(data)
        text = data.decode()
        assert text.endswith("文" * 3000) and "meta data and architecture" in text and "\r" not in text
        assert not any(x in text for x in ("ALPHA", "bravo", "phase1", "t-abcdef1234", str(lab.repo)))
    assert _build(lab, max_total_chars=300) == (pack, meta)
    path.write_bytes(b"changed")
    assert _select(pack) == (None, {})
    with pytest.raises(ValueError, match="arena_snapshot_conflict"):
        _build(lab, max_total_chars=300)
    assert path.read_bytes() == b"changed"


def test_residual_is_never_echoed_or_published(group, lab):
    with patch.object(blind, "sanitize_blind_review_text", side_effect=lambda s: s + " ALPHA"):
        with pytest.raises(ValueError, match=r"^arena_anonymization_incomplete: Candidate A residual=1$"):
            _build(lab)
    assert not (group / "arena").exists() and not (group / "reviews").exists()
    with pytest.raises(ValueError, match=r"^arena_anonymization_incomplete: rubric residual=1$"):
        blind._assert_arena_anonymized("BRAVO", tokens=["bravo"], literals=[], label="rubric")


def test_input_limits_and_links(tmp_path):
    report = phase1.put(tmp_path, "report.md", "exact")
    assert blind._read_arena_report(tmp_path, str(report), max_bytes=5) == b"exact"
    with pytest.raises(ValueError, match="arena_input_too_large"):
        blind._read_arena_report(tmp_path, str(report), max_bytes=4)
    sealed = phase1.put(tmp_path, "nested/ArEnA/secret", "hidden")
    with pytest.raises(ValueError, match="report_artifact_ref"):
        blind._read_arena_report(tmp_path, str(sealed))
    os.link(report, tmp_path / "alias")
    with _open_file_fd_safe(tmp_path, tmp_path.resolve(), "report.md") as fd:
        assert fd is not None
    with _open_file_fd_safe(tmp_path, tmp_path.resolve(), "report.md", require_single_link=True) as fd:
        assert fd is None
    with pytest.raises(ValueError, match="report_artifact_ref"):
        blind._read_arena_report(tmp_path, str(report))


def test_two_judges_and_sealed_result(group, lab):
    def prepare(request, rubric):
        return json.loads(mcp.oh_bros_prepare(
            "phase1", request, str(lab.repo), "Pick", role="verify_review", review_target=TARGET, background=rubric,
        ))

    first = prepare("first", "Cost")
    second = prepare("second", "Quality")
    assert first["ok"] and second["ok"], (first, second)
    assert first["arena_meta_ref"] != second["arena_meta_ref"]
    assert prepare("first", "Cost")["arena_meta_ref"] == first["arena_meta_ref"]
    for item in (first, second):
        assert _json(Path(item["arena_meta_ref"]))["pack_path"] == item["blind_review_pack"]
    phase1.task(lab, "unrelated", role="verify_review", review_target="competing_group:elsewhere")
    for path in (Path(first["arena_meta_ref"]), group / "arena" / "arch.meta.json", group / "depth" / "ARENA" / "a"):
        for view in ("raw", "index", "section"):
            assert json.loads(mcp.oh_bros_artifact(str(path), view=view))["error"] == (
                "Access denied: artifact is host-sealed."
            )
    assert is_arena_unblind_artifact(lab.repo / "outside", lab.paths.runs_dir)
    assert not is_arena_unblind_artifact(group / "arena", lab.paths.runs_dir)
    assert not json.loads(mcp.oh_bros_arena_result("phase1", "../arch"))["ok"]
    assert not json.loads(mcp.oh_bros_arena_result("../phase1", "arch"))["ok"]

    def result():
        return json.loads(mcp.oh_bros_arena_result("phase1", "arch"))

    assert set(result()["pending"]) == {first["task_id"], second["task_id"]}
    _state(lab, first["task_id"], "needs_decision")
    assert set(result()["pending"]) == {first["task_id"], second["task_id"]}
    _state(lab, first["task_id"], "cancelled")
    assert result() == {"ok": True, "sealed": True, "pending": [second["task_id"]]}
    _state(lab, second["task_id"], "findings_logged")
    path = Path(second["arena_meta_ref"])
    meta = _json(path)
    assert result() == {"ok": True, "sealed": False, "binding_sha256": path.parent.name, "candidates": meta["candidates"]}
    meta["candidates"][0]["family"] = "tamper"
    path.write_bytes(json.dumps(meta).encode())
    assert not result()["ok"]


def test_selection_pins_and_validates_snapshot(group, lab):
    pack, path = _build(lab)
    other, _ = _build(lab, "Different")
    assert _select(pack)[0] == pack.pack_path and _select(other, "Different")[0] == other.pack_path
    assert _select(pack, "Different") == (None, {})
    for target in (path, pack.manifest_path):
        original = target.read_bytes()
        for key in ("arena_binding_sha256", "rubric_sha256", "candidate_set_sha256", "arena_snapshot_sha256", "pack_sha256"):
            target.write_bytes(json.dumps({**json.loads(original), key: "0" * 64}).encode())
            assert _select(pack) == (None, {})
        target.write_bytes(original)
    for link in (path.parent.parent, path.parent, path):
        with patch.object(delivery, "is_reparse_or_symlink", side_effect=lambda p: p == link):
            assert _select(pack) == (None, {})
    with patch.object(blind, "_is_link_fail_closed", side_effect=lambda p: p == path.parent.parent):
        with pytest.raises(ValueError, match="Unsafe"):
            _build(lab)


def test_rubric_and_neutral_prompt():
    brief = TaskBrief(goal="Visit ALPHA private-run", role="verify_review", review_target=TARGET, background="Private rubric")
    assert task_ops._spec_view(brief)["background"] == brief.background
    assert "background" not in task_ops._spec_view(brief.model_copy(update={"review_target": "integration"}))
    task_ops._apply_reroute_context(brief, "[Handoff] alpha", "retry")
    assert "Handoff" in brief.extra_instructions and brief.background == "Private rubric"
    prompt = render_worker_prompt(
        brief, task_id="t-0000000000", attempt=1, workspace_dir="private/path", run_id="private-run",
        active_amendments=[{"text": "Bravo t-1234567890", "target": "alpha"}],
        is_blind_review=True, identity_redactor=blind.arena_identity_redactor(["alpha", "bravo"], []),
    )
    assert ARENA_REVIEW_INSTRUCTIONS in prompt and "t-0000000000" in prompt and "<workspace>" in prompt
    assert "<run_id>" in prompt
    assert not any(t in prompt.lower() for t in ("alpha", "bravo", "private", "t-1234567890", "changed path"))


@pytest.mark.parametrize("decision", ["continue", "reroute"])
def test_decision_rebinds_after_failure_without_rubric_drift(group, lab, decision):
    pack, old = _build(lab)
    tid = phase1.task(lab, "judge", agent="other", role="verify_review", review_target=TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    _state(lab, tid, "failed")
    original = lab.db.get_task(tid)

    def decide():
        return json.loads(mcp.oh_bros_decide("phase1", tid, original["revision"], decision, reroute_agent="codex"))

    with patch.object(task_ops, "build_competing_group_blind_pack", side_effect=ValueError("unavailable")):
        assert decide()["error"] == "arena_rebind_failed"
    assert lab.db.get_task(tid) == original
    phase1.put(group, "alpha.md", "New design")
    receipt = decide()
    assert receipt["ok"], receipt
    updated = TaskBrief.model_validate_json(lab.db.get_task(tid)["brief_json"])
    assert updated.background == "Cost" and str(pack.pack_path) not in updated.upstream_refs
    refs = [Path(ref) for ref in updated.upstream_refs if "blind-arena-" in ref]
    assert len(refs) == 1 and old.exists()
    assert runner._select_arena_pack(refs, group, TARGET, "arch", live_rubric_sha256=_digest(b"Cost"))[0] == refs[0]


def test_invalid_existing_pack_never_rebuilt_during_execution(group, lab, worker):
    pack, _ = _build(lab)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    pack.pack_path.write_bytes(b"changed")
    with patch.object(runner, "build_competing_group_blind_pack") as rebuild:
        result = runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "failed" and "continue" in result.observed.failure_detail
    assert not worker.turns
    rebuild.assert_not_called()


def _result(run="phase1", name="arch", **selectors):
    return json.loads(mcp.oh_bros_arena_result(run, name, **selectors))


@pytest.mark.parametrize("state", [*TaskState, "unknown", None])
def test_judge_release_allowlist(state):
    released = {"cancelled", "findings_logged", "superseded"}
    assert blind.ARENA_RELEASED_STATES == released
    assert released.isdisjoint(CLAIMABLE_STATES)
    assert set(DECISION_IMMUTABLE_STATES) == released
    row = {"role": "verify_review", "state": state, "task_id": "j1",
           "brief_json": json.dumps({"review_target": "competing_group: arch "})}
    assert blind.arena_pending_judges([row], "arch") == ([] if state in released else ["j1"])


def test_unreadable_judge_briefs_preserve_seal_and_order():
    rows = [
        {"task_id": str(i), "state": "running", "role": "verify_review", "brief_json": raw}
        for i, raw in enumerate(("{", "null", '["invalid"]', '{"review_target":42}', "{}",
                                 '{"review_target":null}', '{"review_target":"integration"}'))
    ]
    rows.append(dict(rows[0], task_id="non-judge", role="design"))
    assert blind.arena_pending_judges(rows, "arch") == ["0", "1", "2", "3", "4"]


@pytest.mark.parametrize("state", ["failed", "interrupted"])
@pytest.mark.parametrize("decision", ["cancel", "supersede"])
def test_retryable_judge_seals_until_terminal_decision(group, lab, state, decision):
    pack, _ = _build(lab)
    tid = phase1.task(lab, "judge", role="verify_review", review_target="competing_group: arch",
                      upstream_refs=[str(pack.pack_path)])
    _state(lab, tid, state)
    assert _result() == {"ok": True, "sealed": True, "pending": [tid]}
    receipt = json.loads(mcp.oh_bros_decide("phase1", tid, lab.db.get_task(tid)["revision"], decision))
    assert receipt["ok"], receipt
    assert _result()["sealed"] is False
    assert _result(task_id=tid)["binding_sha256"] == pack.arena_binding_sha256


@pytest.mark.parametrize("state", ["needs_decision", "succeeded", "accepted"])
@pytest.mark.parametrize("decision", ["continue", "reroute"])
def test_reopened_judge_never_releases_mapping(group, lab, state, decision):
    pack, _ = _build(lab)
    tid = phase1.task(lab, "judge", agent="other", role="verify_review", review_target=TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    _state(lab, tid, state)
    sealed = {"ok": True, "sealed": True, "pending": [tid]}
    assert _result() == sealed
    receipt = json.loads(mcp.oh_bros_decide("phase1", tid, lab.db.get_task(tid)["revision"], decision,
                                            reroute_agent="codex"))
    assert receipt["ok"], receipt
    assert _result(task_id=tid) == _result(binding_sha256=pack.arena_binding_sha256) == sealed
    assert json.loads(mcp.oh_bros_decide("phase1", tid, lab.db.get_task(tid)["revision"], "cancel"))["ok"]
    assert _result()["sealed"] is False


def test_arena_copies_always_sealed_in_both_readers(group, lab):
    pack, meta = _build(lab)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=TARGET)
    mixed = phase1.put(group, "ReViEwS/BlInD-ArEnA-X.MD", "secret")
    temp = phase1.put(group, "reviews/blind-arena-test.manifest.json.TMP", "secret")
    integration = phase1.put(group, "reviews/blind-integration-test.md", "allowed")
    denied = "Access denied: artifact is host-sealed."
    for state in ("running", "findings_logged"):
        _state(lab, tid, state)
        assert _result()["sealed"] == (state == "running")
        for path in (meta, pack.pack_path, pack.manifest_path, mixed, temp):
            assert read_page(path, lab.paths.runs_dir, 0, 100)["error"] == denied
            for view in ("raw", "index", "section"):
                assert json.loads(mcp.oh_bros_artifact(str(path), view=view, section="Summary"))["error"] == denied
        for path in (integration, group / "alpha.md"):
            assert read_page(path, lab.paths.runs_dir, 0, 100)["text"]
            assert json.loads(mcp.oh_bros_artifact(str(path)))["content"]


def test_historical_results_are_pinned_and_group_sealed(group, lab):
    def prepare(request):
        receipt = json.loads(mcp.oh_bros_prepare(
            "phase1", request, str(lab.repo), "Pick", role="verify_review", review_target=TARGET, background="Cost",
        ))
        assert receipt["ok"], receipt
        meta = _json(Path(receipt["arena_meta_ref"]))
        return receipt["task_id"], {
            "ok": True, "sealed": False, "binding_sha256": meta["binding_sha256"], "candidates": meta["candidates"],
        }

    first, a = prepare("j1")
    binding = a["binding_sha256"]
    scored = json.dumps({"observed": {"arena_binding_sha256": binding}})
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='findings_logged', result_json=? WHERE task_id=?", (scored, first))
    assert _result() == a
    third = phase1.task(lab, "charlie", agent="charlie", role="design", competing_group="arch")
    report = phase1.put(group, "charlie.md", "New design")
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='succeeded', result_json=? WHERE task_id=?",
                     (json.dumps({"observed": {"report_artifact_ref": str(report)}}), third))
    second, b = prepare("j2")
    assert len(a["candidates"]) == 2 and len(b["candidates"]) == 3
    assert {row["task_id"] for row in b["candidates"]} - {row["task_id"] for row in a["candidates"]} == {third}
    for selectors in ({}, {"binding_sha256": binding}, {"task_id": first}, {"task_id": "unknown"},
                      {"binding_sha256": b["binding_sha256"], "task_id": first}):
        assert _result(**selectors) == {"ok": True, "sealed": True, "pending": [second]}
    _state(lab, second, "findings_logged")
    assert _result() == b
    assert _result(binding_sha256=binding) == _result(task_id=first) == a
    assert _result(task_id=second) == b
    assert _result(task_id=first, binding_sha256=binding) == a
    assert _result(task_id=first, binding_sha256=b["binding_sha256"])["error"] == "arena_invalid_selector"

    bad = {"ok": False, "error": "arena_result_unavailable"}
    assert _result(binding_sha256="0" * 64) == _result(task_id=third) == bad
    foreign = group.parent / "foreign" / "arena" / "snapshots" / binding
    snapshot = group / "arena" / "snapshots" / binding
    shutil.copytree(snapshot, foreign)
    for scope in ({"name": "other"}, {"run": "foreign"}):
        assert _result(**scope, task_id=first) == _result(**scope, binding_sha256=binding) == bad

    # A scored binding wins even if the judge's current refs point at a newer pack.
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET brief_json=(SELECT brief_json FROM tasks WHERE task_id=?) WHERE task_id=?",
                     (second, first))
    pointer = group / "arena" / "arch.meta.json"
    original = pointer.read_bytes()
    pointer.write_bytes(b"{}")
    assert _result() == bad
    assert _result(task_id=first) == _result(binding_sha256=binding) == a
    pointer.write_bytes(original)
    next((snapshot / "bodies").glob("*.bin")).write_bytes(b"tampered")
    assert _result(binding_sha256=binding) == _result(task_id=first) == bad
    assert _result() == b


def test_invalid_selectors_precede_seal(group, lab):
    phase1.task(lab, "pending", role="verify_review", review_target=TARGET)
    for key, values in (
        ("binding_sha256", ["", 123, "a" * 63, "A" * 64, "g" * 64, "a" * 64 + "\n"]),
        ("task_id", ["", " ", 123]),
    ):
        for value in values:
            assert _result(**{key: value}) == {"ok": False, "error": "arena_invalid_selector"}


def test_judge_ref_uses_last_matching_manifest_or_fails_closed(group, lab):
    pack, _ = _build(lab)
    other, _ = _build(lab, "new")
    tid = phase1.task(lab, "judge", role="verify_review", review_target=TARGET, upstream_refs=[
        str(other.pack_path), str(pack.pack_path), str(group / "reviews" / "blind-arena-other-1.md"),
    ])
    _state(lab, tid, "findings_logged")
    assert _result(task_id=tid)["binding_sha256"] == pack.arena_binding_sha256
    legacy = group / "reviews" / "blind-arena-arch-legacy.md"
    assert blind.arena_ref_binding(group, legacy) is None
    old = phase1.task(lab, "old", role="verify_review", review_target=TARGET, upstream_refs=[str(legacy)])
    _state(lab, old, "cancelled")
    assert _result(task_id=old) == {"ok": False, "error": "arena_binding_lost"}
    entry = f'"arena_binding_sha256":"{pack.arena_binding_sha256}"'
    for content in ("{}", '{"arena_binding_sha256":42}', '{"arena_binding_sha256":"bad"}', f"{{{entry},{entry}}}"):
        pack.manifest_path.write_bytes(content.encode())
        with pytest.raises(ValueError, match="^arena_binding_lost$"):
            blind.arena_ref_binding(group, pack.pack_path)
        assert _result(task_id=tid) == {"ok": False, "error": "arena_binding_lost"}
    assert _result()["binding_sha256"] == other.arena_binding_sha256
