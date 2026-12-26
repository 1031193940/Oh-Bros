import json
import os

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import cli, runner
from oh_bros.contracts import NormalizedEvent, ProjectContract, TaskBrief
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.quality.report_parser import render_worker_prompt
from oh_bros.storage.host_context import (
    build_host_capsule, evidence_tree_key, record_checkpoint_invalidation, verify_host_capsule,
)
from oh_bros.workspace.context_pack import build_context_pack

isolated, lab, worker = phase1.isolated, phase1.lab, phase1.worker


@pytest.mark.parametrize("protection", [
    {}, {"role": "verify_review"}, {"frozen_paths": ["b.*"]}, {"review_paths": ["b.md"]},
    {"acceptance_criteria": [{"id": "mandatory", "text": "inspect b.md"}]},
])
def test_write_prompt_and_protected_sources(tmp_path, protection):
    brief = TaskBrief(goal="edit", access="write", write_scope=["a.md", "b.md"], **protection)
    for name in brief.write_scope:
        (tmp_path / name).write_bytes(b"distinctive source\n```\nmore")
    pack = build_context_pack(work_dir=tmp_path, project_root=tmp_path, base_commit=None,
                              brief=brief, contract=ProjectContract())
    sent = []
    kwargs = dict(task_id="t", attempt=1, workspace_dir=".", context_pack_markdown=pack.rendered_markdown,
                  evidence_manifest=pack.delivered_manifest, delivered_manifest_out=sent)
    default = render_worker_prompt(brief, **kwargs)
    assert default.count("distinctive source") == 2 and "oh-bros evidence" not in default
    text = render_worker_prompt(brief, evidence_delivery_enabled=True, supports_native_prefix_cache=True, **kwargs)
    assert text.count("distinctive source") == (2 if protection else 1)
    if "role" in protection:
        assert text == default
    elif not protection:
        assert len(sent) == 1 and all(item.model_dump_json() in text for item in pack.delivered_manifest)
        assert text.index("Required Final Response") < text.index("Assignment:")


def start_round(lab, monkeypatch, **fields):
    tid = phase1.task(lab, "read", access="write", write_scope=["core.py"], **fields)
    db = lab.db
    db.claim_task_attempt(task_id=tid, account_key="worker", pid=os.getpid())
    db.set_task_paths(tid, prompt_path="prompt", worktree_path=str(lab.repo))
    monkeypatch.chdir(lab.repo)
    scope = runner._EvidenceRound(db, "phase1", tid, 1, 0, TaskBrief.model_validate_json(db.get_task(tid)["brief_json"]),
                                  [], evidence_tree_key(lab.repo), 0, [])
    monkeypatch.setenv("OH_BROS_EVIDENCE_ROUND", scope.round_id)
    scope.observe(NormalizedEvent(kind="session_started", session_id="one"))
    return scope


def test_evidence_cli_bound_to_confirmed_live_transport(lab, monkeypatch, capsys):
    scope = start_round(lab, monkeypatch)
    db, tid = lab.db, scope.task_id
    base = ["evidence", "phase1", "--task", tid, "--json", "--path"]
    for path in ("../core.py", ".git/config", str(lab.repo / "core.py")):
        assert cli.main([*base, path]) == 2

    def read(*args, confirm=True):
        assert cli.main([*base, "core.py", *args]) == 0
        output = capsys.readouterr().out
        if confirm:
            scope.observe(NormalizedEvent(kind="tool_end", exit_code=0, text=output))
        return json.loads(output)

    assert read(confirm=False)["text"]
    assert read()["text"] and read()["omitted"]
    assert read("--full")["text"]
    (lab.repo / "core.py").write_bytes(b"changed\nsecond")
    assert read("--start", "1", "--end", "1")["text"] == "changed\n"
    assert read()["text"] == "second"
    for event in (NormalizedEvent(kind="context_compacted"), NormalizedEvent(kind="session_started", session_id="two"),
                  NormalizedEvent(kind="other", raw={"item": {"type": "context_compaction"}})):
        assert read()["omitted"]
        scope.observe(event)
        assert read()["text"] == "changed\nsecond"
    record_checkpoint_invalidation(lab.paths, "chat", 1, ["phase1"])
    assert read()["text"] and read()["omitted"]
    scope.epoch += 1
    scope.observe(NormalizedEvent(kind="session_started", session_id="two"))
    assert read()["text"] and read()["omitted"]
    scope.close([])
    assert read()["text"]
    db.ensure_run("phase1", str(lab.repo), objective="目标" * 4000)
    capsule = build_host_capsule("phase1", ledger=db)
    assert len(json.dumps(capsule).encode()) <= 6144 and verify_host_capsule(capsule, ledger=db)
    assert capsule["evidence_delivery"]["cursor"] == db.list_evidence_deliveries("phase1")[-1]["id"]
    read()
    assert not verify_host_capsule(capsule, ledger=db)


@pytest.mark.parametrize("fields", [
    {"role": "verify_review"}, {"frozen_paths": ["core.*"]}, {"review_paths": ["core.py"]},
    {"acceptance_criteria": [{"id": "ac", "text": "check", "check": "python core.py"}]},
])
def test_cli_protected_reads_stay_full(lab, monkeypatch, capsys, fields):
    scope = start_round(lab, monkeypatch, **fields)
    for _ in range(2):
        assert cli.main(["evidence", "phase1", "--task", scope.task_id, "--path", "core.py"]) == 0
        output = capsys.readouterr().out
        assert output.strip() == "answer = 17"
        scope.observe(NormalizedEvent(kind="tool_end", exit_code=0, text=output))
    assert lab.db.list_evidence_deliveries("phase1")[-1]["transport_confirmed"]


def test_runner_rollout_and_usage_link(lab, worker, monkeypatch):
    (lab.repo / ".oh-bros.yaml").write_bytes(b"{}")
    before = compute_contract_sha256(lab.repo)
    assert before and runner.load_perf_rollout_config(lab.paths).evidence_delivery is True
    (lab.paths.config_dir / "preferences.yaml").write_bytes(b"perf_rollout: {evidence_delivery: false}")
    assert not runner.load_perf_rollout_config(lab.paths).evidence_delivery and compute_contract_sha256(lab.repo) == before
    (lab.paths.config_dir / "preferences.yaml").write_bytes(b"perf_rollout: {evidence_delivery: true}")
    assert runner.load_perf_rollout_config(lab.paths).evidence_delivery and compute_contract_sha256(lab.repo) == before
    adapter = runner.get_adapter("codex", paths=lab.paths)
    original = adapter.build_invocation

    def invoke(self, **kwargs):
        spec = original(**kwargs)
        spec.stdin_bytes = kwargs["prompt_text"].encode()
        return spec

    monkeypatch.setattr(type(adapter), "build_invocation", invoke)
    tid = phase1.task(lab, "edit", access="write", write_scope=["core.py"])
    worker.scripts["edit"] = f"tid = {tid!r}\n" + """sys.stdin.read()
import contextlib, io, json
from oh_bros.cli import main
print('{"type":"item.started","item":{"type":"command_execution","id":"read"}}', flush=True)
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(["evidence", "phase1", "--task", tid, "--path", "tests/check.py", "--json"]) == 0
print(json.dumps({"type":"item.completed","item":{"type":"command_execution","id":"read","exit_code":0,
                  "aggregated_output":output.getvalue()}}), flush=True)
print('{"type":"turn.completed","usage":{"input_tokens":30,"output_tokens":10}}', flush=True)"""
    result = runner.execute_task(tid, paths=lab.paths)
    assert worker.turns, result.observed.failure_detail
    _, text, directory = worker.turns[0]
    assert f"oh-bros evidence phase1 --task {tid}" in text
    summary = json.loads((directory / "context_summary.json").read_bytes())
    body, = summary["delivered_manifest"]
    receipt, = [r for r in lab.db.list_evidence_deliveries("phase1") if r["rel_path"] == "core.py"]
    assert receipt["transport_confirmed"] and receipt["source_digest"] == body["content_sha256"]
    assert summary["confirmed_manifest"][0]["id"] == receipt["id"]
    assert receipt["usage_event_id"] == lab.db.list_usage_events("phase1")[0]["id"]
    assert summary["confirmed_manifest"][1]["rel_path"] == "tests/check.py"
    assert summary["confirmed_manifest"][1]["usage_event_id"] == receipt["usage_event_id"]
