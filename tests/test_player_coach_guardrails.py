"""Player-Coach lifecycle hooks and their generated plugin configuration."""

from __future__ import annotations

import io
import json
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


def _session(paths: OhBrosPaths) -> dict:
    state_path = paths.data_dir / "hook_sessions" / "conversation-a.json"
    return json.loads(state_path.read_text(encoding="utf-8"))


def _record_task(
    paths: OhBrosPaths,
    *,
    role: TaskRole = TaskRole.IMPLEMENT,
    state: str = "succeeded",
    family: str = "openai",
    agent_id: str = "codex",
    created_at: str | None = None,
) -> str:
    ledger = Ledger(paths.db_path)
    task, _ = ledger.prepare_task(
        run_id="run-player-coach",
        request_id=f"{role}-{agent_id}",
        project_root=str(paths.data_dir.parent),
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
