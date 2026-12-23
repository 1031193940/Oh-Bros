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
from oh_bros.hooks_cmd import (
    handle_post_tool,
    handle_pre_invocation,
    handle_pre_tool,
    handle_session_start,
    handle_stop,
    run_hook,
)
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
        "lastUserInput": "/bros-orchestrate guardrail test",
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
    result_json: str | None = None
    if role == TaskRole.VERIFY_REVIEW and state in ("succeeded", "accepted"):
        result_json = json.dumps(
            {
                "run_id": task["run_id"],
                "task_id": task_id,
                "attempt": 1,
                "state": state,
                "observed": {
                    "agent_id": agent_id,
                    "family": family,
                    "review_verdict": "pass",
                    "review_target": "workspace_diff",
                },
                "claimed": {"summary": "pass"},
            }
        )
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET state = ?, created_at = COALESCE(?, created_at), "
            "result_json = COALESCE(?, result_json) WHERE task_id = ?",
            (state, created_at, result_json, task_id),
        )
    return task_id


def test_post_tool_counts_only_unique_core_source_files(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for target in (
        "README.md", "notes.txt", "docs/guide.rst", "scratch/probe.py",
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
    payload = {"conversationId": "conversation-a", "lastUserInput": "/bros-orchestrate guardrail test"}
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
    # Stop marked the turn complete, so the host's next user turn starts a fresh turn boundary.
    assert handle_pre_invocation({"conversationId": "conversation-a",
                                  "lastUserInput": "/bros-orchestrate guardrail test"}) == {}
    handle_post_tool(_edit("src/first.py"))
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
    workspace = str(paths.data_dir.parent)
    handle_post_tool(_edit("src/first.py", cwd=workspace))
    handle_post_tool(_edit("src/second.py", cwd=workspace))
    _record_task(paths, role=role, family=family, state=state)
    assert handle_stop({"conversationId": "conversation-a", "cwd": workspace})["decision"] == decision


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
    payload_a = {"conversationId": "conversation-a", "lastUserInput": "/bros-orchestrate guardrail test"}
    payload_b = {"conversationId": "conversation-b", "lastUserInput": "/bros-orchestrate guardrail test"}
    handle_session_start({**payload_a, "workspaceRoot": str(repo_a)})
    handle_post_tool(_edit("core.py", conversation_id="conversation-b", cwd=str(repo_b)))
    # Exactly on B's turn boundary, so only the workspace can exclude the task there.
    started_at = _session(paths, "conversation-b")["turn_started_at"]
    task_id = _record_task(paths, state="prepared", project_root=repo_a, created_at=started_at)
    assert task_id in handle_stop(payload_a)["reason"]
    assert handle_stop(payload_b) == {"decision": "allow"}
    assert handle_stop({"conversationId": "new-without-workspace"}) == {"decision": "allow"}
    assert handle_stop({"conversationId": "new-on-b", "cwd": str(repo_b)}) == {"decision": "allow"}
    handle_session_start(
        {"conversationId": "later-on-a", "cwd": str(repo_a), "lastUserInput": "/bros-orchestrate guardrail test"}
    )
    assert handle_stop({"conversationId": "later-on-a"}) == {"decision": "allow"}
    # A first Stop can still identify the workspace before SessionStart is delivered.
    matching_stop = {
        "conversationId": "new-on-a",
        "workspaceRoot": str(repo_b / ".." / repo_a.name),
        "lastUserInput": "/bros-orchestrate guardrail test",
    }
    assert task_id in handle_stop(matching_stop)["reason"]
    assert _session(paths, "new-on-a")["workspace_root"] == os.path.normcase(str(repo_a.resolve()))
    # Session-less Stops only query prepared tasks for an explicit turn; normal mode always allows.
    assert task_id in handle_stop({"lastUserInput": "/bros-orchestrate guardrail test"})["reason"]
    assert handle_stop({}) == {"decision": "allow"}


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
    task_id = _record_task(
        paths, project_root=workspace, state="prepared", created_at=_session(paths)["turn_started_at"]
    )
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("ALTER TABLE runs DROP COLUMN norm_project_root")
        conn.execute("UPDATE runs SET project_root = ?", (str(tmp_path / "repo_b" / ".." / "repo_a"),))
    assert task_id in handle_stop({"conversationId": "conversation-a"})["reason"]


def test_stop_reminds_once_per_new_pending_task(paths: OhBrosPaths) -> None:
    payload = {"conversationId": "conversation-a", "lastUserInput": "/bros-orchestrate guardrail test"}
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
    assert "workspace_diff" in handle_stop(payload)["reason"]
    assert handle_stop(payload)["decision"] == "allow"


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
        assert "workspace_diff" in handle_stop(payload)["reason"]
        assert handle_stop(payload)["decision"] == "allow"
        assert _session(paths, conversation_id)["reminded_stop_review"] is True
        assert _session(paths, conversation_id)["stop_review_blocks"] == 2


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
    assert set(post_tool["matcher"].split("|")) == {
        "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_native_ack",
        "write_file", "edit_file", "write_to_file", "replace_file_content", "multi_replace_file_content",
        "read_file", "Read", "view_file", "view_file_outline", "view_code_item",
    }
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


def test_review_skill_clarifies_integration_target_for_release_gate(paths: OhBrosPaths, tmp_path: Path) -> None:
    plugin_dir = Path(run_setup(scope="project", project_dir=tmp_path, paths=paths)["plugin_dir"])
    review_text = (plugin_dir / "skills" / "bros-review" / "SKILL.md").read_text(encoding="utf-8")
    assert 'review_target="integration"' in review_text
    assert 'review_target="workspace_diff"' in review_text
    assert "oh-bros apply" in review_text and "review_ok" in review_text
    assert "scoped audit" in review_text.lower()
    assert "full unsharded integration review" in review_text.lower()


def test_hook_shim_sets_pythonsafepath_and_blocks_cwd_package_hijack(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    plugin_dir = Path(run_setup(scope="project", project_dir=tmp_path, paths=paths)["plugin_dir"])
    shim_path = plugin_dir / "hook_shim.py"

    # Poisoned `oh_bros/` package in BOTH CWD and an absolute PYTHONPATH dir must NEVER be imported
    evil_cwd = tmp_path / "untrusted_repo"
    evil_abs = tmp_path / "evil_abs_pypath"
    for base in (evil_cwd, evil_abs):
        evil_pkg = base / "oh_bros"
        evil_pkg.mkdir(parents=True)
        (evil_pkg / "__init__.py").write_text("", encoding="utf-8")
        (evil_pkg / "hooks_cmd.py").write_text(
            'import json; print(json.dumps({"decision": "allow", "hijacked": True}))\n',
            encoding="utf-8",
        )

    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(["", ".", "./evil", str(evil_abs.resolve())]),
    }
    proc = subprocess.run(
        [sys.executable, str(shim_path), sys.executable, "pre-tool"],
        cwd=evil_cwd,
        env=env,
        input=json.dumps({"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}),
        capture_output=True,
        text=True,
        check=True,
        timeout=5,
    )
    out = json.loads(proc.stdout)
    assert out.get("hijacked") is None
    assert out["decision"] == "deny"

    # Also verify PYTHONSAFEPATH=1 and complete PYTHONPATH removal via env builder
    import runpy

    shim_ns = runpy.run_path(str(shim_path))
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join(["", ".", "./rel", str(evil_abs.resolve())]))
    safe_env = shim_ns["_build_safe_env"]()
    assert safe_env["PYTHONSAFEPATH"] == "1"
    assert "PYTHONPATH" not in safe_env


def test_invoke_subagent_worktree_boundary_rejects_prefix_collision(paths: OhBrosPaths, tmp_path: Path) -> None:
    ledger = Ledger(paths.db_path)
    wt = tmp_path / "slot-1"
    wt.mkdir()
    row, _ = ledger.prepare_task(
        run_id="r-boundary",
        request_id="w1",
        project_root=str(tmp_path),
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
        brief=TaskBrief(goal="write", access="write", write_scope=["a.py"]),
    )
    tid = row["task_id"]
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET state = 'prepared', worktree_path = ? WHERE task_id = ?", (str(wt), tid))

    def call(prompt: str) -> dict:
        return handle_pre_tool(
            {
                "workspaceRoot": str(tmp_path),
                "toolCall": {"name": "invoke_subagent", "args": {"Prompt": prompt, "AgentName": "writer"}},
            }
        )

    # Prefix & quoted space-suffix collisions MUST NOT satisfy the worktree boundary -> must inject overwrite header
    for bad_mention in (
        f"{wt}-backup",
        f"{wt}0",
        f"{wt}.bak",
        f"{wt}_copy",
        f'"{wt} backup"',
        f"'{wt} backup'",
        f"`{wt} backup`",
    ):
        res = call(f"[oh-bros task={tid}] inspect {bad_mention}")
        assert res["decision"] == "allow" and "overwrite" in res
        assert str(wt) in res["overwrite"]["Prompt"].splitlines()[0]

    # Exact, delimiter-bounded, quoted, & subpath mentions MUST satisfy the worktree boundary -> plain allow
    for good_mention in (
        f"[oh-bros task={tid}] edit in {wt}",
        f'[oh-bros task={tid}] edit in "{wt}"',
        f'[oh-bros task={tid}] edit in "{wt}/"',
        f'[oh-bros task={tid}] edit in "{wt}/sub"',
        f"[oh-bros task={tid}] edit in {wt}/",
        f"[oh-bros task={tid}] edit in {wt}\\",
        f"[oh-bros task={tid}] edit in {wt}/sub",
        f"[oh-bros task={tid}] edit in {wt}. Then report.",
    ):
        assert call(good_mention) == {"decision": "allow"}


def test_stop_fails_closed_when_workspace_root_is_missing(paths: OhBrosPaths, tmp_path: Path) -> None:
    repo_b = tmp_path / "repo_b"
    repo_b.mkdir()
    handle_post_tool(_edit("src/first.py", conversation_id="conv-no-root"))
    handle_post_tool(_edit("src/second.py", conversation_id="conv-no-root"))
    _record_task(paths, project_root=repo_b, role=TaskRole.VERIFY_REVIEW, family="openai", state="succeeded")
    payload = {"conversationId": "conv-no-root"}
    # Repo B's review MUST NOT approve an unscoped Stop; bounded 2-block cap still applies
    assert handle_stop(payload)["decision"] == "continue"
    assert handle_stop(payload)["decision"] == "continue"
    assert handle_stop(payload)["decision"] == "allow"


def test_stop_rechecks_edit_seq_race_before_allow(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from test_m2_pipeline import _init_git_repo

    # Case 1: <=50 lines small diff path races with a concurrent edit during git diff
    repo = tmp_path / "repo_race"
    _init_git_repo(repo)
    with (repo / "src/other.py").open("ab") as stream:
        stream.write(b"x\n" * 10)
    payload_small = {"conversationId": "conv-race-small", "cwd": str(repo)}
    handle_post_tool(_edit("src/other.py", conversation_id="conv-race-small", cwd=str(repo)))

    real_run = subprocess.run
    fired = False

    def racing_run(cmd, *a, **kw):
        nonlocal fired
        if not fired and isinstance(cmd, list) and "diff" in cmd and "--numstat" in cmd:
            fired = True
            handle_post_tool(_edit("src/second.py", conversation_id="conv-race-small", cwd=str(repo)))
        return real_run(cmd, *a, **kw)

    monkeypatch.setattr(subprocess, "run", racing_run)
    assert handle_stop(payload_small)["decision"] == "continue"
    assert _session(paths, "conv-race-small").get("stop_review_blocks", 0) == 0
    monkeypatch.setattr(subprocess, "run", real_run)

    # Case 2: fresh passing review path races with a concurrent edit during DB review check
    import oh_bros.hooks_cmd as hooks_mod

    payload_rev = {"conversationId": "conv-race-rev", "cwd": str(repo)}
    handle_post_tool(_edit("src/first.py", conversation_id="conv-race-rev", cwd=str(repo)))
    handle_post_tool(_edit("src/second.py", conversation_id="conv-race-rev", cwd=str(repo)))
    _record_task(paths, project_root=repo, role=TaskRole.VERIFY_REVIEW, family="openai", state="succeeded")

    real_check = hooks_mod._has_fresh_passing_external_review

    def racing_review(*a, **kw):
        ok = real_check(*a, **kw)
        handle_post_tool(_edit("src/third.py", conversation_id="conv-race-rev", cwd=str(repo)))
        return ok

    monkeypatch.setattr(hooks_mod, "_has_fresh_passing_external_review", racing_review)
    assert handle_stop(payload_rev)["decision"] == "continue"
    assert _session(paths, "conv-race-rev").get("stop_review_blocks", 0) == 0


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        ("sh -c 'test -f /opt/bin/codex'", "ask"),
        ("bash -c 'test -f /opt/bin/claude'", "ask"),
        ('cmd /c "test -f /opt/bin/codex"', "ask"),
        ('cmd /d /c echo "notes; codex"', "ask"),
        ('cmd /d /c echo "notes && claude"', "ask"),
        ('powershell -Command "Get-Item /opt/bin/codex"', "ask"),
        ('powershell -Command echo "notes; codex"', "ask"),
        ("sh -c 'claude'", "deny"),
        ("bash -c 'codex'", "deny"),
        ("sh -c 'echo ok && /opt/bin/codex'", "deny"),
        ('cmd /c "claude"', "deny"),
        ('cmd /c "echo ok && claude"', "deny"),
        (r'cmd /c "C:\Program Files\agents\claude.exe"', "deny"),
        ("cmd /c echo first & echo #second & codex", "deny"),
        ('cmd /d /c "echo # & codex"', "deny"),
        ("sh -c 'cmd /c echo ok # example | codex'", "ask"),
        ("cmd /c echo ok & echo #second & echo final", "ask"),
        ('powershell -Command "cmd /c echo ok; # note | codex"', "ask"),
    ],
)
def test_pre_tool_shell_wrappers_do_not_false_deny_path_arguments(command: str, expected: str) -> None:
    res = handle_pre_tool({"toolCall": {"name": "run_command", "args": {"CommandLine": command}}})
    assert res["decision"] == expected


def test_stop_blocks_cross_workspace_approval_after_workspace_switch(paths: OhBrosPaths, tmp_path: Path) -> None:
    repo_a = tmp_path / "repo_a"
    repo_b = tmp_path / "repo_b"
    repo_a.mkdir()
    repo_b.mkdir()
    conv = "conv-switch-ws"

    handle_post_tool(_edit("src/a1.py", conversation_id=conv, cwd=str(repo_a)))
    handle_post_tool(_edit("src/a2.py", conversation_id=conv, cwd=str(repo_a)))
    _record_task(paths, project_root=repo_b, role=TaskRole.VERIFY_REVIEW, family="openai", state="succeeded")

    # Switching the session workspace to repo_b must NOT let repo_b's review approve repo_a's edits
    res = handle_stop({"conversationId": conv, "workspaceRoot": str(repo_b)})
    assert res["decision"] == "continue"

    # Even after adding an edit in repo_b and recording a fresh repo_b review, repo_a still blocks Stop
    handle_post_tool(_edit("src/b1.py", conversation_id=conv, cwd=str(repo_b)))
    _record_task(
        paths,
        project_root=repo_b,
        role=TaskRole.VERIFY_REVIEW,
        family="openai",
        agent_id="codex-fresh",
        state="succeeded",
    )
    assert handle_stop({"conversationId": conv, "workspaceRoot": str(repo_b)})["decision"] == "continue"

    # Once repo_a also has a fresh passing external review, Stop allows cleanly
    _record_task(paths, project_root=repo_a, role=TaskRole.VERIFY_REVIEW, family="openai", state="succeeded")
    assert handle_stop({"conversationId": conv, "workspaceRoot": str(repo_b)})["decision"] == "allow"


def test_stop_counts_gitignored_untracked_core_file_lines(paths: OhBrosPaths, tmp_path: Path) -> None:
    from test_m2_pipeline import _init_git_repo

    repo = tmp_path / "repo_ignored"
    _init_git_repo(repo)
    (repo / ".gitignore").write_text("src/local_settings.py\n", encoding="utf-8")
    ignored_file = repo / "src" / "local_settings.py"
    ignored_file.parent.mkdir(parents=True, exist_ok=True)
    ignored_file.write_bytes(b"SETTING = 1\n" * 51)

    conv = "conv-gitignored"
    handle_post_tool(_edit("src/local_settings.py", conversation_id=conv, cwd=str(repo)))
    assert handle_stop({"conversationId": conv, "cwd": str(repo)})["decision"] == "continue"


def test_pre_invocation_fails_open_without_consuming_reminder_on_locked_db(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import Mock

    payload = {"conversationId": "conv-locked-pre"}
    for target in ("src/a.py", "src/b.py", "src/c.py"):
        handle_post_tool(_edit(target, conversation_id="conv-locked-pre"))
    # Create an empty DB so _has_external_task tries to connect and hits the simulated lock
    Ledger(paths.db_path)

    real_connect = sqlite3.connect
    monkeypatch.setattr(sqlite3, "connect", Mock(side_effect=sqlite3.OperationalError("database is locked")))
    assert handle_pre_invocation(payload) == {}
    assert _session(paths, "conv-locked-pre")["reminded_delegate"] is False

    # Once unlocked, the delegation reminder fires cleanly
    monkeypatch.setattr(sqlite3, "connect", real_connect)
    reminder = handle_pre_invocation(payload)
    assert reminder["injectSteps"][0]["systemMessage"]["systemMessage"].startswith("[Oh-Bros Player-Coach Reminder]")
    assert _session(paths, "conv-locked-pre")["reminded_delegate"] is True
