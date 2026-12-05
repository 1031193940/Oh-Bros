"""Player-Coach lifecycle hooks and their generated plugin configuration."""

from __future__ import annotations

import io
import json
import os
import shlex
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

from oh_bros.contracts import TaskBrief, TaskRole
from oh_bros.hooks_cmd import handle_post_tool, handle_pre_invocation, handle_session_start, handle_stop, run_hook
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.setup_cmd import _resolve_installed_executables, run_setup
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture
def paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for name in ("DATA", "CONFIG", "CACHE"):
        monkeypatch.setenv(f"OH_BROS_{name}_DIR", str(tmp_path / name.lower()))
    return resolve_paths()


def _edit(target: str, key: str = "Path", conversation_id: str = "conversation-a", **context: str) -> dict:
    return {
        "conversationId": conversation_id,
        "toolCall": {"name": "write_file", "args": {key: target}},
        **context,
    }


def _session(paths: OhBrosPaths, conversation_id: str = "conversation-a") -> dict:
    state_path = paths.data_dir / "hook_sessions" / f"{conversation_id}.json"
    return json.loads(state_path.read_text(encoding="utf-8"))


def _record_task(
    paths: OhBrosPaths,
    *,
    role: TaskRole = TaskRole.IMPLEMENT,
    state: str = "succeeded",
    family: str = "openai",
    agent_id: str = "codex",
    created_at: str | None = None,
    project_root: Path | None = None,
) -> str:
    ledger = Ledger(paths.db_path)
    task, _ = ledger.prepare_task(
        run_id=f"run-{project_root.name}" if project_root else "run-player-coach",
        request_id=f"{role}-{agent_id}",
        project_root=str(project_root or paths.data_dir.parent),
        brief=TaskBrief(goal="Exercise hook task detection", role=role),
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
    )
    task_id = task["task_id"]
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET state = ?, created_at = COALESCE(?, created_at) WHERE task_id = ?",
            (state, created_at, task_id),
        )
    return task_id


def test_post_tool_counts_only_unique_core_source_files(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for target in (
        "README.md", "settings.json", "tool.yaml", "pyproject.toml", "scratch/probe.py",
        r"src\tests\test_code.py", ".gemini/helper.py", ".system_generated/helper.js", "temp/probe.cs",
    ):
        assert handle_post_tool(_edit(target)) == {}
    temporary_dir = tmp_path / "custom-temp-dir"
    monkeypatch.setenv("TMPDIR", str(temporary_dir))
    assert handle_post_tool(_edit(str(temporary_dir / "probe.py"), cwd=str(tmp_path / "workspace"))) == {}
    assert handle_post_tool({"toolCall": {"args": None}}) == {}
    assert not (paths.data_dir / "hook_sessions").exists()

    assert handle_post_tool(_edit("src/core.py", cwd=str(tmp_path))) == {}
    assert handle_post_tool(_edit(str(tmp_path / "src" / "core.py"), "path", cwd=str(tmp_path))) == {}
    assert handle_post_tool(_edit("src/renderer.CPP", "TargetFile", cwd=str(tmp_path))) == {}
    assert handle_post_tool(_edit("src/other.ts", conversation_id="conversation-b")) == {}
    assert {Path(path).name.lower() for path in _session(paths)["core_files"]} == {"core.py", "renderer.cpp"}
    assert _session(paths)["reminded_delegate"] is False


def test_post_tool_fails_open_when_state_directory_is_unavailable(paths: OhBrosPaths) -> None:
    paths.data_dir.write_text("not a directory", encoding="utf-8")
    assert handle_post_tool(_edit("src/core.py")) == {}


def test_pre_invocation_injects_reminder_once(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a"}
    for target in ("src/engine.py", "src/scene.ts"):
        assert handle_post_tool(_edit(target)) == {}
    assert handle_pre_invocation(payload) == {}
    assert handle_post_tool(_edit("src/adapter.go")) == {}

    reminder = handle_pre_invocation(payload)
    assert reminder["injectSteps"][0]["systemMessage"]["systemMessage"].startswith(
        "[Oh-Bros Player-Coach Reminder]"
    )
    assert _session(paths)["reminded_delegate"] is True
    assert handle_pre_invocation(payload) == {}
    assert handle_pre_invocation({"conversationId": "conversation-b"}) == {}


def test_concurrent_hooks_preserve_edits_and_inject_only_once(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a"}
    with ThreadPoolExecutor(max_workers=4) as pool:
        edits = list(pool.map(handle_post_tool, (_edit(f"src/core_{number}.py") for number in range(4))))
        reminders = list(pool.map(handle_pre_invocation, [payload] * 4))
    assert edits == [{}] * 4
    assert len(_session(paths)["core_files"]) == 4
    assert sum(bool(reminder) for reminder in reminders) == 1


def test_pre_invocation_ignores_native_and_pre_session_tasks(paths: OhBrosPaths) -> None:
    _record_task(paths, created_at="2000-01-01T00:00:00+00:00")
    for target in ("src/engine.py", "src/scene.ts", "src/adapter.go"):
        handle_post_tool(_edit(target))
    _record_task(paths, family="google", agent_id="native:self")
    assert "injectSteps" in handle_pre_invocation({"conversationId": "conversation-a"})


def test_pre_invocation_skips_when_session_has_external_task(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a"}
    handle_session_start(payload)
    _record_task(paths, state="prepared")
    for target in ("src/engine.py", "src/scene.ts", "src/adapter.go"):
        handle_post_tool(_edit(target))
    assert handle_pre_invocation(payload) == {}
    assert _session(paths)["reminded_delegate"] is False


def test_stop_requests_workspace_diff_review_and_bypasses_on_continuation(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a"}
    handle_post_tool(_edit("src/first.py"))
    assert handle_stop(payload) == {"decision": "allow"}
    handle_post_tool(_edit("src/second.py"))
    result = handle_stop(payload)
    assert result["decision"] == "continue"
    assert 'review_target="workspace_diff"' in result["reason"]
    assert handle_stop({**payload, "continuationActive": True}) == {"decision": "allow"}


@pytest.mark.parametrize(
    ("role", "family", "state", "decision"),
    [
        (TaskRole.VERIFY_REVIEW, "openai", "succeeded", "allow"),
        (TaskRole.VERIFY_REVIEW, "openai", "accepted", "allow"),
        (TaskRole.VERIFY_REVIEW, "google", "succeeded", "continue"),
        (TaskRole.VERIFY_REVIEW, "openai", "failed", "continue"),
        (TaskRole.IMPLEMENT, "openai", "succeeded", "continue"),
    ],
)
def test_stop_requires_successful_external_review(
    paths: OhBrosPaths, role: TaskRole, family: str, state: str, decision: str
) -> None:
    handle_post_tool(_edit("src/first.py"))
    handle_post_tool(_edit("src/second.py"))
    _record_task(paths, role=role, family=family, state=state)
    assert handle_stop({"conversationId": "conversation-a"})["decision"] == decision


def test_stop_preserves_prepared_task_reminder(paths: OhBrosPaths) -> None:
    handle_post_tool(_edit("src/first.py"))
    handle_post_tool(_edit("src/second.py"))
    task_id = _record_task(paths, state="prepared")
    result = handle_stop({"conversationId": "conversation-a"})
    assert result["decision"] == "continue"
    assert task_id in result["reason"]


@pytest.mark.parametrize(
    ("agent_id", "executor"),
    [("native:self", None), ("native:research", "cli"), ("research", "native")],
)
def test_prepared_native_tasks_allow_stop(paths: OhBrosPaths, agent_id: str, executor: str | None) -> None:
    handle_post_tool(_edit("src/core.py"))
    task_id = _record_task(paths, state="prepared", agent_id=agent_id)
    if executor is not None:
        with closing(sqlite3.connect(paths.db_path)) as conn, conn:
            conn.execute("ALTER TABLE tasks ADD COLUMN executor TEXT")
            conn.execute("UPDATE tasks SET executor = ? WHERE task_id = ?", (executor, task_id))
    assert handle_stop({}) == {"decision": "allow"}
    assert handle_stop({"conversationId": "conversation-a"}) == {"decision": "allow"}


def test_stop_isolates_prepared_tasks_by_workspace_and_session_start(paths: OhBrosPaths, tmp_path: Path) -> None:
    repo_a, repo_b = tmp_path / "repo_a", tmp_path / "repo_b"
    payload_a = {"conversationId": "conversation-a"}
    payload_b = {"conversationId": "conversation-b"}
    handle_session_start({**payload_a, "workspaceRoot": str(repo_a)})
    handle_post_tool(_edit("core.py", conversation_id="conversation-b", cwd=str(repo_b)))
    # Exactly on B's time boundary, so only the workspace can exclude the task there.
    started_at = _session(paths, "conversation-b")["started_at"]
    task_id = _record_task(paths, state="prepared", project_root=repo_a, created_at=started_at)
    assert task_id in handle_stop(payload_a)["reason"]
    assert handle_stop(payload_b) == {"decision": "allow"}
    assert handle_stop({"conversationId": "new-without-workspace"}) == {"decision": "allow"}
    assert handle_stop({"conversationId": "new-on-b", "cwd": str(repo_b)}) == {"decision": "allow"}
    handle_session_start({"conversationId": "later-on-a", "cwd": str(repo_a)})
    assert handle_stop({"conversationId": "later-on-a"}) == {"decision": "allow"}
    # A first Stop can still identify the workspace before SessionStart is delivered.
    matching_stop = {"conversationId": "new-on-a", "workspaceRoot": str(repo_b / ".." / repo_a.name)}
    assert task_id in handle_stop(matching_stop)["reason"]
    assert _session(paths, "new-on-a")["workspace_root"] == os.path.normcase(str(repo_a.resolve()))
    assert task_id in handle_stop({})["reason"]


def test_hooks_retain_workspace_without_resetting_session(paths: OhBrosPaths, tmp_path: Path) -> None:
    payload = {"conversationId": "conversation-a"}
    handle_post_tool(_edit("core.py"))
    started_at = _session(paths)["started_at"]
    for hook, repo in ((handle_session_start, "repo_a"), (handle_post_tool, "repo_b"), (handle_stop, "repo_c")):
        workspace = tmp_path / repo
        hook({**payload, "workspaceRoot": str(workspace / ".." / repo), "cwd": str(tmp_path),
              "continuationActive": True})
        state = _session(paths)
        assert state["workspace_root"] == os.path.normcase(str(workspace.resolve()))
        assert state["started_at"] == started_at
        assert len(state["core_files"]) == 1


def test_prepared_task_at_session_start_matches_legacy_run_root(paths: OhBrosPaths, tmp_path: Path) -> None:
    workspace = tmp_path / "repo_a"
    handle_post_tool(_edit("core.py", cwd=str(workspace)))
    task_id = _record_task(paths, project_root=workspace, state="prepared", created_at=_session(paths)["started_at"])
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("ALTER TABLE runs DROP COLUMN norm_project_root")
        conn.execute("UPDATE runs SET project_root = ?", (str(tmp_path / "repo_b" / ".." / "repo_a"),))
    assert task_id in handle_stop({"conversationId": "conversation-a"})["reason"]


def test_stop_reminds_once_per_new_pending_task(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a"}
    handle_post_tool(_edit("src/first.py"))
    first_task = _record_task(paths, state="prepared")
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(handle_stop, [payload] * 4))
    assert sum(first_task in result.get("reason", "") for result in results) == 1
    assert results.count({"decision": "allow"}) == 3
    second_task = _record_task(paths, agent_id="claude", state="prepared")
    reminder = handle_stop(payload)
    assert reminder["decision"] == "continue"
    assert second_task in reminder["reason"] and first_task not in reminder["reason"]
    assert set(_session(paths)["reminded_stop_pending"]) == {first_task, second_task}
    assert handle_stop({**payload, "continuationActive": False}) == {"decision": "allow"}


def test_pending_reminder_then_direct_review(paths, tmp_path):
    payload = {"conversationId": "conversation-a", "cwd": str(tmp_path)}
    for target in ("src/first.py", "src/second.py"):
        handle_post_tool(_edit(target, cwd=str(tmp_path)))
    task_id = _record_task(paths, state="prepared")
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("ALTER TABLE runs ADD COLUMN role TEXT")
    assert task_id in handle_stop(payload)["reason"]
    assert "workspace_diff" in handle_stop(payload)["reason"]
    assert handle_stop(payload) == {"decision": "allow"}


def test_null_pending_reminders_and_home_relative_root(paths, tmp_path, monkeypatch):
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("HOME", str(tmp_path))
    handle_post_tool(_edit("src/core.py", cwd="~/repo"))
    assert _session(paths)["workspace_root"] == os.path.normcase(str((tmp_path / "repo").resolve()))
    handle_post_tool(_edit("~/repo/src/core.py", cwd=str(tmp_path / "repo")))
    state = _session(paths)
    assert state["core_files"] == [os.path.normcase(str(tmp_path / "repo" / "src" / "core.py"))]
    path = paths.data_dir / "hook_sessions" / "conversation-a.json"
    path.write_text(json.dumps({**state, "reminded_stop_pending": None}), encoding="utf-8")
    task_id = _record_task(paths, project_root=tmp_path / "repo", state="prepared")
    assert task_id in handle_stop({"conversationId": "conversation-a"})["reason"]
    assert _session(paths)["reminded_stop_pending"] == [task_id]


def test_stop_reminds_once_per_conversation_for_workspace_diff(paths: OhBrosPaths) -> None:
    for conversation_id in ("conversation-a", "conversation-b"):
        for target in ("src/first.py", "src/second.py"):
            handle_post_tool(_edit(target, conversation_id=conversation_id))
        payload = {"conversationId": conversation_id}
        assert "workspace_diff" in handle_stop(payload)["reason"]
        assert handle_stop(payload) == {"decision": "allow"}
        assert _session(paths, conversation_id)["reminded_stop_review"] is True


@pytest.mark.parametrize("root_from_edit", [True, False])
def test_external_review_only_waives_checks_in_its_workspace(
    paths: OhBrosPaths, tmp_path: Path, root_from_edit: bool
) -> None:
    for conversation_id, repo in (("conversation-a", "repo_a"), ("conversation-b", "repo_b")):
        context = {"cwd": str(tmp_path / repo)} if root_from_edit else {}
        for target in ("src/engine.py", "src/scene.ts", "src/adapter.go"):
            handle_post_tool(_edit(target, conversation_id=conversation_id, **context))
    _record_task(paths, project_root=tmp_path / "repo_a", role=TaskRole.VERIFY_REVIEW)
    payload_a = {"conversationId": "conversation-a"}
    payload_b = {"conversationId": "conversation-b"}
    if not root_from_edit:
        payload_a["workspaceRoot"] = str(tmp_path / "repo_b" / ".." / "repo_a")
        payload_b["cwd"] = str(tmp_path / "repo_b")
    assert handle_pre_invocation(payload_a) == {}
    assert "injectSteps" in handle_pre_invocation(payload_b)
    assert handle_stop(payload_a) == {"decision": "allow"}
    assert "workspace_diff" in handle_stop(payload_b)["reason"]


def test_run_hook_dispatches_new_events(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for target in ("src/engine.py", "src/scene.ts", "src/adapter.go"):
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(_edit(target))))
        assert run_hook("post-tool") == 0
        assert json.loads(capsys.readouterr().out) == {}
    monkeypatch.setattr(sys, "stdin", io.StringIO('{"conversationId": "conversation-a"}'))
    assert run_hook("pre-invocation") == 0
    assert "injectSteps" in json.loads(capsys.readouterr().out)


def test_setup_routes_new_hooks_through_shim_with_graceful_fallback(paths: OhBrosPaths, tmp_path: Path) -> None:
    result = run_setup(scope="project", project_dir=tmp_path, paths=paths)
    plugin_dir = Path(result["plugin_dir"])
    hooks = json.loads((plugin_dir / "hooks.json").read_text(encoding="utf-8"))["oh-bros-lifecycle"]
    post_tool = hooks["PostToolUse"][0]
    assert post_tool["matcher"] == "write_file|edit_file"
    post_hook = post_tool["hooks"][0]
    pre_hook = hooks["PreInvocation"][0]
    for event, hook in (("post-tool", post_hook), ("pre-invocation", pre_hook)):
        assert hook["type"] == "command"
        assert hook["command"].endswith(f" {event}")
        assert hook["timeout"] == 5
        missing_runtime = str(tmp_path / "missing-oh-bros")
        process = subprocess.run(
            [sys.executable, str(plugin_dir / "hook_shim.py"), missing_runtime, missing_runtime, event],
            input="{}",
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        assert json.loads(process.stdout) == {}

    def invoke_hook(hook: dict, payload: dict) -> dict:
        process = subprocess.run(
            shlex.split(hook["command"]),
            cwd=plugin_dir,
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        return json.loads(process.stdout)

    for target in ("src/engine.py", "src/scene.ts", "src/adapter.go"):
        assert invoke_hook(post_hook, _edit(target, cwd=str(tmp_path))) == {}
    payload = {"conversationId": "conversation-a"}
    assert "injectSteps" in invoke_hook(pre_hook, payload)
    assert invoke_hook(pre_hook, payload) == {}


def test_resolve_installed_executables_preserves_venv_python_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    base_py = tmp_path / "base" / "python3.12"
    base_py.parent.mkdir(parents=True)
    base_py.write_text("", encoding="utf-8")

    venv_bin = tmp_path / "venv" / "bin"
    venv_bin.mkdir(parents=True)
    venv_py = venv_bin / "python3"
    try:
        venv_py.symlink_to(base_py)
    except OSError:
        venv_py.write_text("", encoding="utf-8")

    monkeypatch.setattr(sys, "executable", str(venv_py))
    monkeypatch.setattr("oh_bros.setup_cmd.shutil.which", lambda _name: None)

    mcp_cmd, mcp_args, cli_path, py_exe = _resolve_installed_executables()
    assert py_exe == str(venv_py)
    assert mcp_cmd == str(venv_py)
    assert mcp_args == ["-m", "oh_bros.mcp_server"]
    assert cli_path == str(venv_py)
