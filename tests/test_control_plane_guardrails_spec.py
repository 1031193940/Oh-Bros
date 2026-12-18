"""Control-plane boundaries for managed read-only tasks and host recovery."""

import hashlib
import io
import json
import sys
from pathlib import Path

import pytest

from oh_bros import bench, cli, hooks_cmd, mcp_server as mcp
from oh_bros.contracts import CredentialStatus, ExecutorKind, HostStateSnapshot, TaskBrief
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.routing.router import RouteDecision, Router
from oh_bros.storage.host_state import MAX_HOST_STATE_BYTES, save_host_state
from oh_bros.storage.mission_view import render_recovery_view, write_recovery_view_file
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture
def paths(tmp_path_factory, monkeypatch):
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path_factory.mktemp("p3")))
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


@pytest.fixture
def db(paths, monkeypatch):
    ledger = Ledger(paths.db_path)
    agents = []
    for name in ("codex", "native:research", "native:self"):
        agent = bench._seed_agent(ledger, name)
        agent.model_options[0].credential = CredentialStatus.VERIFIED
        if name.startswith("native:"):
            agent.executor = ExecutorKind.NATIVE
        ledger.save_agent_record(agent)
        agents.append(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda *a, **kw: agents)
    return ledger


def _prepare(request="inspect", agent="native:research", network_policy="web", stage_round=1):
    return json.loads(mcp.oh_bros_prepare(
        "run", request, str(Path.cwd()), "inspect", role="explore", access="read_only",
        agent=agent, network_policy=network_policy, stage_round=stage_round,
    ))


def _submit(prepared, touched=None):
    return json.loads(mcp.oh_bros_report_submit(
        "run", prepared["task_id"], "## Status\ndone\n## Summary\nprivate-report",
        files_touched=touched, **{k: prepared[k] for k in ("lease_token", "expected_attempt", "expected_revision")},
    ))


def _task(db, request, agent="native:research"):
    return db.prepare_task(
        run_id="run", request_id=request, project_root=str(Path.cwd()), brief=TaskBrief(goal="inspect", role="explore"),
        agent_id=agent, family="google", model=None, effort=None,
    )[0]["task_id"]


@pytest.mark.parametrize("agent, kind", [("native:self", "research"), ("native:research", "self"),
                                         ("native:research", None)])
def test_hook_denies_readonly_without_view(db, agent, kind):
    tid = _task(db, "one", agent)
    assert not db.get_task(tid)["worktree_path"]
    args = {"Prompt": f"[oh-bros task={tid}] inspect", "TypeName": kind}
    reply = hooks_cmd.handle_pre_tool({
        "conversationId": "tab", "workspaceRoot": str(Path.cwd()),
        "toolCall": {"name": "invoke_subagent", "args": args},
    })
    assert reply["decision"] == "deny" and "TypeName" in reply["reason"]


def test_prepare_denies_native_self(db, monkeypatch):
    assert "read-only tasks cannot route to native:self" in _prepare(agent="native:self")["error"]
    # Even if the router selects native:self, prepare must refuse to issue a grant.
    decision = RouteDecision(db.get_agent_record("native:self"), None, None)
    monkeypatch.setattr(Router, "route", lambda *args: decision)
    assert "Read-only tasks cannot be assigned to native:self" in _prepare()["error"]
    assert not db.list_tasks("run")


def test_readonly_rejection_preserves_grant(db):
    prepared = _prepare()
    assert prepared["ok"], prepared
    tid = prepared["task_id"]
    before = db.get_task(tid)
    denied = _submit(prepared, ["edited.py"])
    assert denied["error"] == "Read-only native tasks cannot report file edits"
    assert db.get_task(tid) == before
    assert _submit(prepared)["ok"]
    assert _submit(prepared)["idempotent_replay"]


def test_prepare_idempotency_after_first_revision(paths, db):
    prepared = _prepare(network_policy="web")
    assert prepared["ok"], prepared
    assert _submit(prepared)["revision"] > 1
    scoped = _prepare("cli", agent="codex", network_policy="scoped")
    assert scoped["ok"], scoped
    save_host_state(paths.runs_dir / "run", HostStateSnapshot(run_id="run", status="finalized"))
    assert _prepare(network_policy="web")["task_id"] == prepared["task_id"]
    assert _prepare("cli", agent="codex", network_policy="scoped")["task_id"] == scoped["task_id"]
    assert "Idempotency conflict" in _prepare(stage_round=2)["error"]
    assert "Idempotency conflict" in _prepare(network_policy="scoped")["error"]
    assert "Idempotency conflict" in _prepare("cli", agent="codex", network_policy="web")["error"]
    legacy = mcp._spec_view(TaskBrief(goal="old"))
    assert "network_policy" not in legacy and "stage_round" not in legacy


def test_prepare_round_guards(paths, db):
    for invalid in (True, 0, -1, 1.5, "1"):
        assert "stage_round" in _prepare(stage_round=invalid)["error"]
    assert "network_policy" in _prepare(network_policy="unknown")["error"]
    run_dir = paths.runs_dir / "run"
    save_host_state(run_dir, HostStateSnapshot(run_id="run", max_rounds=1))
    assert "round_cap_exceeded" in _prepare(stage_round=2)["error"]
    save_host_state(run_dir, HostStateSnapshot(run_id="run", max_rounds=1, status="finalized"))
    assert "host_state_finalized" in _prepare()["error"]
    assert not db.list_tasks("run")


@pytest.mark.parametrize("content, error", [
    ("{private-broken", "invalid host state"),
    ('{"run_id":"other","skill":"private-other"}', "host state run_id mismatch"),
])
def test_invalid_snapshot_fails_closed_and_recovers_safely(paths, db, content, error):
    db.ensure_run("run", str(Path.cwd()))
    run_dir = paths.runs_dir / "run"
    run_dir.mkdir(exist_ok=True)
    (run_dir / "host_state.json").write_text(content, encoding="utf-8")
    assert f"invalid_host_state: {error}" in _prepare()["error"]
    assert not db.list_tasks("run")
    recovery = json.loads(mcp.oh_bros_status("run", view="recovery"))
    assert recovery["host_state_ref"] == "run/host_state.json"
    path = write_recovery_view_file(run_dir, run=db.get_run("run"), tasks=[])
    for text in (recovery["recovery_markdown"], path.read_text(encoding="utf-8")):
        assert f"## host_state\nerror: {error}" in text and "private-" not in text
    anchor = hooks_cmd._checkpoint_anchor(paths.db_path, ["run"], 2, paths.runs_dir)
    assert ("Host state:" in anchor) == (error == "invalid host state")


def _save(source="-", root="."):
    return cli.main(["status", "--run-id", "run", "--project-root", root, "--save-state", source])


def test_cli_zero_worker_file_and_stdin(paths, tmp_path, monkeypatch, capsys):
    snapshot = {"run_id": "run", "round": 1, "direction": "方向", "payload": {"secret": "private-data"}}
    state_file = tmp_path / "state.json"
    state_file.write_text(json.dumps(snapshot, ensure_ascii=False), encoding="utf-8")
    assert _save(str(state_file), root=str(tmp_path)) == 0
    receipt = json.loads(capsys.readouterr().out)
    path = paths.runs_dir / "run" / "host_state.json"
    assert receipt == {
        "ok": True, "run_id": "run", "host_state_ref": "run/host_state.json",
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "version": 1,
        "round": 1, "max_rounds": 2, "status": "active",
    }
    assert cli.main(["status", "--run-id", "run", "--json"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["run"]["objective"] == "方向" and status["tasks"] == []
    assert status["host_state_ref"] == receipt["host_state_ref"]
    assert "private-data" not in str(status)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(dict(snapshot, version=2, round=2))))
    assert _save(root=str(tmp_path)) == 0
    assert json.loads(capsys.readouterr().out)["version"] == 2
    assert _save(str(state_file), root=str(tmp_path / "another")) != 0
    assert "project_root_mismatch" in capsys.readouterr().err
    assert json.loads(path.read_bytes())["round"] == 2


def test_cli_worker_and_validation(paths, monkeypatch, capsys):
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    assert _save("missing") == 3
    assert json.loads(capsys.readouterr().err)["error"] == "recursion_blocked"
    monkeypatch.delenv("OH_BROS_DEPTH")
    for data, error in [
        ('{"run_id":"other"}', "run_id mismatch"),
        ('{"run_id":"run","round":3}', "round_cap_exceeded"),
        ('{"run_id":"run","payload":{"x":NaN}}', "NaN"),
        ('{"run_id":"run","payload":{"x":Infinity}}', "Infinity"),
        ('{"run_id":"run"}'.ljust(MAX_HOST_STATE_BYTES + 1), "262144"),
    ]:
        monkeypatch.setattr(sys, "stdin", io.BytesIO(data.encode()))
        assert _save() != 0
        assert error in capsys.readouterr().err
    assert not paths.db_path.exists()


def test_recovery_refs_and_checkpoint(paths, db):
    run_dir = paths.runs_dir / "run"
    direction = "private-direction" * 30
    db.ensure_run("run", str(Path.cwd()), objective=direction)
    save_host_state(run_dir, HostStateSnapshot(
        run_id="run", direction=direction, skill="forge", round=1, payload={"body": "private-payload"},
    ))
    ids = [_task(db, str(i)) for i in range(8)]
    with db._tx(immediate=True) as conn:
        for i, tid in enumerate(ids):
            conn.execute(
                "UPDATE tasks SET state='findings_logged', attempt=2, updated_at=?, digest=?, result_json=? "
                "WHERE task_id=?", (f"2026-01-0{i+1}", "private-digest", '{"body":"private-report"}', tid),
            )
    run, tasks = db.get_run("run"), db.list_tasks("run")
    path = write_recovery_view_file(run_dir, run=run, tasks=tasks, spec_digest="abc")
    assert path == run_dir / "context" / "recovery.v1.md"
    saved = path.read_text(encoding="utf-8")
    assert "spec_digest: abc" in saved
    raw = mcp.oh_bros_status("run", view="recovery")
    assert len(raw.encode()) <= 4096 and "private-" not in raw
    recovery = json.loads(raw)
    assert recovery["host_state_ref"] == "run/host_state.json"
    assert recovery["recovery_ref"] == str(path)
    for text in (saved, recovery["recovery_markdown"]):
        assert "private-" not in text and "objective: See host_state.json" in text
        assert hashlib.sha256(direction.encode()).hexdigest()[:16] in text
        assert "## host_state\nref=run/host_state.json skill=forge v=1 round=1/2" in text
        assert text.index("## host_state") < text.index("## pending_human_decisions")
        assert text.split("## Closed read-only tasks\ncount=8\n")[1].splitlines() == [
            f"- {tid} role=explore att=2 ref=run/tasks/{tid}/a2/report.md" for tid in ids[::-1][:6]
        ]
    short = render_recovery_view(run, tasks, run_dir=run_dir, max_chars=700)
    assert len(short) <= 700 and short.endswith("\n...[truncated]")
    assert hooks_cmd._checkpoint_anchor(paths.db_path, [], 1) == ""
    anchor = hooks_cmd._checkpoint_anchor(paths.db_path, ["run"], 1, paths.runs_dir)
    assert "Host state: run/host_state.json." in anchor and "Closed read-only tasks: 8." in anchor
    assert len(anchor) <= 600 and "private-" not in anchor
