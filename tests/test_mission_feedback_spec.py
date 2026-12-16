"""Mission, status and CLI must project the same current evidence."""

import ast
import inspect
import json
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from oh_bros import cli, mcp_server as mcp
from oh_bros.contracts import FailureKind, TaskBrief, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.runtime import AutonomousDagRuntime, DagRunState
from oh_bros.storage import mission_view as mission
from oh_bros.storage.artifacts import MCP_MAX_BYTES
from oh_bros.storage.human_view import derive_finding_key, sanitize_inline_text
from oh_bros.storage.sqlite_ledger import Ledger

RUN = {"run_id": "r-test", "status": "running", "objective": "private objective", "updated_at": "2026-12-16"}
FINDING = {"severity": "High", "kind": "Bug", "location": "app.py:1", "detail": "unsafe | [link](url)\n<img>"}


def _task(**changes):
    return dict(run_id="r-test", task_id="t1", state="succeeded", role="implement", attempt=2,
                revision=3, family="mock", agent_id="mock", digest="private digest") | changes


def _result(**changes):
    observed = dict(diff_files=["issue.py"], untracked_files=["extra.py"], report_artifact_ref="report.md",
                    diff_artifact_ref="diff.patch", test_tampering_detected=True, tampered_files=["issue.py"],
                    reverted_violations=["extra.py"], checks=[dict(id="AC1", passed=True, exit_code=0)])
    claimed = dict(status="needs_decision", open_questions=["worker question"], findings=[FINDING])
    return json.dumps(dict(observed=observed, claimed=claimed, **changes))


@pytest.fixture()
def ledger(tmp_path, monkeypatch):
    # Keep room for the SQLite request lock and its journal on Windows.
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "d"))
    db = Ledger(resolve_paths().db_path)
    db.ensure_run("r-test", str(Path.cwd()), objective=RUN["objective"])
    return db


def _overview(text):
    return text.split("## Overview / 概览", 1)[1].split("- **Objective**", 1)[0]


@pytest.mark.parametrize("version", [{"attempt": 1}, {"attempt": 2}, {}], ids=["stale", "current", "legacy"])
@pytest.mark.parametrize("view", ["legacy", "focus"])
def test_status_and_mission_agree_on_attempt(ledger, monkeypatch, version, view):
    task = _task(result_json=_result(**version), open_questions=["fallback"])
    monkeypatch.setattr(Ledger, "list_tasks", lambda *args, **kw: [task])
    status = json.loads(mcp.oh_bros_status("r-test", view=view))
    entry = status["tasks"][0]
    text = Path(status["mission_ref"]).read_text(encoding="utf-8")
    assert "fallback" not in text
    if version.get("attempt") == 1:
        assert {"refs", "open_questions", "test_tampering", "reverted", "cs"}.isdisjoint(entry)
        assert status["pending_decision_count"] == 0
        assert not any(s in text for s in ("issue.py", "extra.py", "worker question", "OB-", "report.md"))
        assert text.endswith("## 5. Evidence Index / 证据索引\n\n- *(none)*\n")
    else:
        assert entry["refs"] == {"report": "report.md", "diff": "diff.patch"}
        assert entry["test_tampering"] == ["issue.py"] and entry["reverted"] == ["extra.py"]
        assert entry["cs"] == "needs_decision" and entry["open_questions"] == ["worker question"]
        assert status["pending_decision_count"] == 1
        assert all(s in text for s in ("issue.py", "extra.py", "worker question", "report.md"))


def test_stale_result_does_not_override_ledger_risk_or_supply_scope():
    task = _task(state="needs_decision", result_json=_result(attempt=1))
    risk = {"risk_effective": "high", "risk_static": "low", "lane": "standard",
            "ratchet_events": [{"trigger_id": "ledger-event", "old_risk": "low", "new_risk": "high"}]}
    text = mission.render_mission_markdown(run=RUN, tasks=[task], task_risk_meta={"t1": risk})
    assert "ledger-event" in text and "`high`" in text and "issue.py" not in text
    assert "fallback" in mission.render_mission_markdown(run=RUN, tasks=[_task(open_questions=["fallback"])])


def test_worker_markdown_is_literal_in_every_question_section():
    attack = "[Confirm](https://example.invalid)\n<img onerror=x>\n# fake heading\n```\na  b | cat"
    run = {**RUN, "objective": attack}
    blocking = _task(state="needs_decision", open_questions=[attack, "assumption: " + attack])
    other = _task(task_id="t2", open_questions=[attack])
    state = {"status": "interrupted_one_way_door",
             "interrupt": {"reason": "needs_decision", "task_id": "t1", "detail": attack}}
    text = mission.render_mission_markdown(run=run, tasks=[blocking, other], runtime_checkpoint={"state": state})
    assert all(s not in _overview(text) for s in ("Confirm", "private digest", "needs_decision", "fake heading"))
    assert r"\[Confirm\](https://example.invalid) \<img onerror=x\>" in text
    blocks = re.findall(r"(?m)^( *)````text\n(.*?)^\1````$", text, re.DOTALL)
    assert len(blocks) == 4
    for indent, body in blocks:
        assert attack in body.replace("\n" + indent, "\n")
    assert text.count("[Confirm]") == text.count("a  b | cat") - 1 == 4


def test_evidence_keys_and_snapshot_lifetime(tmp_path, monkeypatch):
    task = _task(result_json=_result(attempt=2))
    write = Mock(wraps=mission.write_text_atomic)
    monkeypatch.setattr(mission, "write_text_atomic", write)

    def render(run):
        return mission.update_mission_file(tmp_path, run=run, tasks=[task]).read_text(encoding="utf-8")

    first = render(RUN)
    assert render(RUN) == first and write.call_count == 1
    index = first.split("## 5. Evidence Index / 证据索引")[1]
    assert set(re.findall(r"OB-(.)-[A-F0-9]{8}", index)) == set("DFTV")
    assert "[link](url)" not in index and "<img>" not in index
    assert all(line.count("|") == 9 for line in index.splitlines() if line.startswith("|"))
    key = derive_finding_key("t1", FINDING)
    assert key in index
    snapshot = re.search(r"view:[0-9a-f]{12}", first).group()
    assert snapshot in render({**RUN, "updated_at": "later"})
    task.update(revision=4, attempt=3, result_json=_result(attempt=3))
    second = render(RUN)
    assert key in second and snapshot not in second
    assert re.search(r"OB-F-\w+", first).group() not in second


def test_status_refs_reader_and_halted_review(ledger, monkeypatch):
    halt = SimpleNamespace(round_count=2, round_limit=2, should_halt=True, trigger="limit", oscillating_files=[])
    monkeypatch.setattr(mcp, "_evaluate_run_review_convergence", lambda *a: halt)
    status = json.loads(mcp.oh_bros_status("r-test"))
    path, ref = Path(status["mission_ref"]), status["mission_artifact_ref"]
    assert status["mission_uri"] == path.as_uri() and ref == "r-test/MISSION.md"
    assert status["pending_decision_count"] == 0 and len(status["reader_brief"].encode()) <= 500
    text = path.read_text(encoding="utf-8")
    assert "评审未收敛" in status["reader_brief"] and "评审未收敛" in _overview(text)
    assert "private objective" not in _overview(text)
    index = text.split("## 5. Evidence Index / 证据索引")[1]
    assert "OB-D-" in index and "review_convergence" in index and "limit" in index
    assert json.loads(mcp.oh_bros_artifact(ref))["content"] == text
    digest = json.loads(mcp.oh_bros_artifact(ref, view="index"))["sha256"]
    section = json.loads(mcp.oh_bros_artifact(ref, view="section", section="Overview", expected_sha256=digest))
    assert "评审未收敛" in section["content"] and "OB-D-" not in section["content"]
    monkeypatch.setattr(mcp, "safe_file_uri", lambda _: None)
    omitted = json.loads(mcp.oh_bros_status("r-test"))
    assert omitted["mission_uri_omitted"] and "mission_uri" not in omitted


@pytest.mark.parametrize("view", ["legacy", "focus"])
def test_status_sheds_optional_fields_before_door_and_refs(ledger, monkeypatch, view):
    tasks = [_task(task_id=f"t{i}", revision=i, state="needs_decision", open_questions=["界" * 200]) for i in range(15)]
    monkeypatch.setattr(Ledger, "list_tasks", lambda *a, **kw: tasks)
    raw = mcp.oh_bros_status("r-test", view=view)
    status = json.loads(raw)
    assert len(raw.encode()) <= MCP_MAX_BYTES
    assert "mission_uri" not in status and "reader_brief" not in status
    assert status["pending_human_decisions"][0]["task_id"] == "t0"
    assert status["mission_artifact_ref"] == "r-test/MISSION.md" and status["mission_ref"]
    assert status["pending_decision_count"] == len(tasks)
    if view == "focus":
        assert status["tasks"][0]["id"] == tasks[-1]["task_id"]


@pytest.mark.parametrize("ref", ["../escape", r"\\server\share", "//server/share", "r-test/.env",
                                 "r-test/overlay.yaml", "r-test/baseline_snapshot/private"])
def test_relative_artifact_denied(ref):
    result = json.loads(mcp.oh_bros_artifact(ref))
    assert not result["ok"] and "Access denied" in result["error"]


@pytest.mark.parametrize("with_token", [True, False])
def test_write_errors(ledger, monkeypatch, with_token):
    row, _ = ledger.prepare_task(run_id="r-test", request_id="req", project_root=str(Path.cwd()),
                                 brief=TaskBrief(goal="test"), agent_id="native:research",
                                 family="google", model=None, effort=None)
    credentials = {k: row[k] for k in ("expected_attempt", "expected_revision", "lease_token")} if with_token else {}
    if not with_token:
        # The live ledger rejects tokenless submissions. Simulate a successful legacy commit only here.
        monkeypatch.setattr(Ledger, "check_native_dispatch", Mock(return_value=None))
        monkeypatch.setattr(Ledger, "submit_native_result", Mock(return_value=row))
        monkeypatch.setattr(Ledger, "record_native_report_write_error", Mock(side_effect=AssertionError))
    monkeypatch.setattr(mcp, "write_text_atomic", Mock(side_effect=OSError("report failed")))
    monkeypatch.setattr(mcp, "update_mission_file", Mock(side_effect=OSError("x" * 300)))
    result = json.loads(mcp.oh_bros_report_submit("r-test", row["task_id"], "done", **credentials))
    assert result["ok"] and result["report_write_error"] == "report failed"
    assert result["report_ref_written"] is False and result["mission_write_error"] == "x" * 200


@pytest.mark.parametrize("command", ["run", "resume"])
def test_verified_run_still_needs_review(ledger, command, monkeypatch, capsys):
    state = DagRunState(run_id="r-test", status="completed_needs_review", batch_verified=True,
                        interrupt=None, next_step="请安排独立评审")
    checkpoint = {"state": state.model_dump(mode="json")}
    run_dir = resolve_paths().runs_dir / "r-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "runtime_state.json").write_text(json.dumps(checkpoint), encoding="utf-8")
    text = mission.update_mission_file(run_dir, run=RUN, tasks=[]).read_text(encoding="utf-8")
    assert "批量检查已通过" in _overview(text) and "仍需独立评审，暂不可应用" in _overview(text)
    plan = {**RUN, "project_root": str(Path.cwd()), "stage1_slices": []}
    Path("plan.json").write_text(json.dumps(plan), encoding="utf-8")
    method = "run_plan" if command == "run" else "resume_run"
    monkeypatch.setattr(AutonomousDagRuntime, method, lambda *a, **kw: state)
    argv = [command, "plan.json" if command == "run" else "r-test"]
    assert cli.main([*argv, "--format", "human"]) == 1
    output = capsys.readouterr().out
    assert "仍需独立评审，暂不可应用" in output and "下一步：请安排独立评审" in output
    assert sanitize_inline_text(str(run_dir / "MISSION.md")) in output
    assert cli.main([*argv, "--format", "default"]) == 1
    assert capsys.readouterr().out.startswith(f"Oh-Bros {command}: completed_needs_review ")
    assert cli.main([*argv, "--format", "human", "--json"]) == 1
    assert json.loads(capsys.readouterr().out) == {**checkpoint["state"], "wait": True}
    assert cli.main(["status", "--run-id", "r-test", "--format", "human"]) == 0
    assert "仍需独立评审，暂不可应用" in capsys.readouterr().out


def test_cli_status_list_and_default(capsys):
    assert cli.main(["status", "--format", "human"]) == 0
    assert capsys.readouterr().out == "暂无运行记录。\n"
    db = Ledger(resolve_paths().db_path)
    db.ensure_run("r-test", str(Path.cwd()), objective="test")
    assert cli.main(["status", "--format", "human"]) == 0
    assert capsys.readouterr().out == f"r-test: {db.get_run('r-test')['status']}\n"
    assert cli.main(["status"]) == 0
    default = capsys.readouterr().out
    for flags in (["--format", "default"], ["--json", "--format", "human"]):
        assert cli.main(["status", *flags]) == 0
        assert capsys.readouterr().out == default


@pytest.mark.parametrize("state,code", [(TaskState.SUCCEEDED, 0), (TaskState.FAILED, 1)])
def test_exec_human_uses_fixed_labels(monkeypatch, capsys, state, code):
    observed = SimpleNamespace(failure_kind=FailureKind.TIMEOUT if code else FailureKind.NONE)
    result = SimpleNamespace(state=state, digest="worker digest", observed=observed)
    monkeypatch.setattr(cli, "execute_task", lambda *a, **kw: result)
    assert cli.main(["exec", "t1", "--format", "default"]) == code
    assert capsys.readouterr().out == "worker digest\n"
    assert cli.main(["exec", "t1", "--format", "human"]) == code
    assert capsys.readouterr().out.strip() == ("任务失败（执行超时）" if code else "任务已完成")


def test_mission_has_no_entrypoint_or_runtime_imports():
    tree = ast.parse(inspect.getsource(mission))
    imports = (n for n in ast.walk(tree) if isinstance(n, (ast.ImportFrom, ast.Import)))
    modules = (f"{getattr(n, 'module', '')}.{name.name}" for n in imports for name in n.names)
    assert not any(set(m.split(".")) & {"ui", "mcp_server", "cli", "runtime"} for m in modules)
