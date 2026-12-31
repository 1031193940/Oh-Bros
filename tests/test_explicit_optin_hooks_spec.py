"""Executable contract for explicit Oh-Bros opt-in lifecycle hook gating.

Normal Antigravity conversations must be completely undisturbed: no roster injection, no
Player-Coach delegation reminder, and no Stop review block. Only a genuine user command
(`/bros-orchestrate`, `/bros-arena`, ...) or a real managed Oh-Bros execution opts a
conversation into the v0.5 guardrails.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from oh_bros import hooks_cmd
from oh_bros.contracts import AgentRecord, TaskBrief, TaskRole
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import OhBrosPaths, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger

EXPLICIT = "/bros-orchestrate guardrail test"
NORMAL = "please refactor the parser in this conversation"


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────


@pytest.fixture
def paths() -> OhBrosPaths:
    return resolve_paths()


def _session_file(paths: OhBrosPaths, conversation_id: str) -> Path:
    return paths.data_dir / "hook_sessions" / f"{conversation_id}.json"


def _state(paths: OhBrosPaths, conversation_id: str = "conv-a") -> dict:
    return json.loads(_session_file(paths, conversation_id).read_text(encoding="utf-8"))


def _edit(
    target: str,
    conversation_id: str = "conv-a",
    *,
    user_input: str | None = None,
    cwd: Path | None = None,
    tool: str = "edit_file",
) -> dict:
    payload: dict = {
        "conversationId": conversation_id,
        "toolCall": {"name": tool, "args": {"Path": target}},
    }
    if user_input is not None:
        payload["lastUserInput"] = user_input
    if cwd is not None:
        payload["cwd"] = str(cwd)
    return payload


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def _init_repo(repo: Path, files: dict[str, str]) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init")
    for rel, content in files.items():
        target = repo / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "seed")


def _record_task(
    paths: OhBrosPaths,
    *,
    project_root: Path,
    state: str = "prepared",
    agent_id: str = "codex",
    family: str = "openai",
    role: TaskRole = TaskRole.IMPLEMENT,
    review_target: str | None = None,
    created_at: str | None = None,
) -> str:
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(goal="explicit opt-in fixture", role=role, review_target=review_target)
    row, _ = ledger.prepare_task(
        run_id=f"run-{project_root.name}",
        request_id=f"req-{role.value}-{created_at or 'now'}",
        project_root=str(project_root),
        brief=brief,
        agent_id=agent_id,
        family=family,
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    if state != "prepared" or created_at is not None:
        with closing(sqlite3.connect(paths.db_path)) as conn, conn:
            conn.execute(
                "UPDATE tasks SET state = ?, created_at = COALESCE(?, created_at) WHERE task_id = ?",
                (state, created_at, task_id),
            )
    return task_id


def _record_passing_review(paths: OhBrosPaths, project_root: Path) -> str:
    task_id = _record_task(
        paths,
        project_root=project_root,
        state="succeeded",
        role=TaskRole.VERIFY_REVIEW,
        review_target="workspace_diff",
        created_at=(datetime.now(timezone.utc) + timedelta(seconds=5)).isoformat(),
    )
    result = json.dumps(
        {
            "run_id": f"run-{project_root.name}",
            "task_id": task_id,
            "attempt": 1,
            "state": "succeeded",
            "observed": {
                "agent_id": "codex",
                "family": "openai",
                "cwd": str(project_root),
                "review_verdict": "pass",
                "review_target": "workspace_diff",
            },
            "claimed": {"summary": "pass"},
        }
    )
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET result_json = ? WHERE task_id = ?", (result, task_id))
    return task_id


def _cache_agent(paths: OhBrosPaths, agent_id: str = "cached-reviewer") -> None:
    Ledger(paths.db_path).save_agent_record(
        AgentRecord(
            agent_id=agent_id,
            display_name=agent_id,
            vendor="openai",
            family="openai",
            health="L2",
            executor="cli",
            selected_binary=agent_id,
        )
    )


# ─────────────────────────────────────────────────────────────────────────────
# Detection + persisted schema
# ─────────────────────────────────────────────────────────────────────────────


def test_extract_user_input_priority_and_normalization() -> None:
    assert hooks_cmd._extract_user_input({"lastUserInput": "  /bros-how x  "}) == "  /bros-how x  "
    assert hooks_cmd._extract_user_input({"lastUserInput": "    /bros-review"}) == "    /bros-review"
    assert hooks_cmd._extract_user_input({"lastUserInput": "\n/bros-how x\r\n"}) == "/bros-how x"
    assert hooks_cmd._extract_user_input({"prompt": "p", "userPrompt": "u"}) == "u"
    assert hooks_cmd._extract_user_input({"message": "m", "lastUserInput": "   "}) == "m"
    assert hooks_cmd._extract_user_input({"lastUserInput": 7, "message": "ok"}) == "ok"
    assert hooks_cmd._extract_user_input({}) is None
    assert hooks_cmd._extract_user_input({"lastUserInput": "", "prompt": "\t\n"}) is None


@pytest.mark.parametrize(
    "text",
    [
        "/bros-orchestrate build it",
        "/bros-arena compare them",
        "/bros-review this diff",
        "/bros-why did that fail",
        "/bros-how does this work",
        "/bros-interrogate the design",
        "/bros-bugfix 切换 LOD 闪烁，如何修？",
        "请用/bros-bugfix直接修复",
        "bros-bugfix",
        "/bros-forge",
        "/bros-crucible",
        "bros-crucible",
        "请用/bros-crucible比较设计方案",
        "Please use /bros-crucible to compare the designs",
        "> /bros-crucible cited example\n\n/BROS-CRUCIBLE refine the design",
        "> /bros-bugfix cited example\n\n/BROS-BUGFIX reproduce it",
        "bros-arena",
        "请用 /bros-arena 对比",
        "用bros-review检查",
        "bros-how",
        "bros-why",
        "bros-interrogate",
        "/oh-bros do the thing",
        "Prefix text /BROS-ORCHESTRATE upper",
    ],
)
def test_explicit_command_matrix_matches(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is True


@pytest.mark.parametrize(
    "text",
    [
        "plugins/oh-bros/skills/bros-arena/SKILL.md",
        r"skills\bros-review\SKILL.md",
        "bros-how.md",
        "my-bros-arena",
        "bros-arena-v2",
        "explain oh-bros",
        "oh-bros is a tool",
        "bros-orchestrates things",
        "x/bros-why",
        "请直接修复这个 BUG",
        "plugins/oh-bros/skills/bros-bugfix/SKILL.md",
        "docs/dev/bros-bugfix/spec.md",
        "bros-bugfix-v2",
        "请解释 `/bros-bugfix`",
        "“/bros-bugfix 直接修复” 是一个例子",
        "示例\n```text\n/bros-bugfix 直接修复\n```",
        "参见 [/bros-bugfix](docs/dev/bros-bugfix/spec.md)",
        "> /bros-bugfix 直接修复",
        "skills/bros-forge/SKILL.md",
        "> /bros-forge",
        "plugins/oh-bros/skills/bros-crucible/SKILL.md",
        "skills/bros-crucible/SKILL.md",
        "bros-crucible-v2",
        "Explain `/bros-crucible`",
        "“/bros-crucible 比较方案” 是一个例子",
        'Example: "/bros-crucible compare designs"',
        "Example\n```text\n/bros-crucible compare designs\n```",
        "[/bros-crucible](README.md)",
        "> /bros-crucible compare designs",
        "- > 引用 /BROS-CRUCIBLE 比较设计方案",
        "- > 引用 /BROS-BUGFIX 请直接修复",
    ],
)
def test_explicit_command_matrix_rejects(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("> /bros-crucible“比较两个设计”", False),
        ("> /bros-crucible`arg`", False),
        ("> /bros-forge/bros-review", False),
        ("> /BROS-BUGFIX`example`", False),
        ("> /bros-review", True),
        ("> /bros-arena", True),
        # Backticks pair across continuation lines within the same block.
        ("Example `open\n/bros-crucible`", False),
        ("> Example `open\n> /bros-review`", False),
        ("- Example `open\n  /bros-crucible`", False),
        ("> - Example `open\n>   /bros-review`", False),
        # Unclosed spans cannot consume a command in a separate block.
        ("> typo `unclosed\n/bros-crucible `arg`", True),
        ("typo `open\n> /bros-review `arg`", True),
        ("typo `open\n> ~~~\n> example\n> ~~~\n/bros-crucible `arg`", True),
        ("typo `open\n    code\n/bros-crucible `arg`", True),
        ("typo `open\n\n/bros-crucible `arg`", True),
        ("typo `open\n- /bros-crucible `arg`", True),
        ("- typo `open\n/bros-crucible `arg`", True),
        ("- typo `open\n- /bros-crucible `arg`", True),
    ],
)
def test_explicit_command_quoted_examples_and_inline_block_boundaries(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


def test_dirty_core_discovery_preserves_git_index(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _init_repo(repo, {"clean.py": "x = 1\n", "dirty.py": "y = 2\n", "staged.py": "z = 3\n"})
    (repo / "staged.py").write_text("z = 30\n", encoding="utf-8")
    _git(repo, "add", "staged.py")
    (repo / "dirty.py").write_text("y = 20\n", encoding="utf-8")
    (repo / "new.py").write_text("w = 4\n", encoding="utf-8")
    clean = repo / "clean.py"
    stat = clean.stat()
    os.utime(clean, ns=(stat.st_atime_ns, stat.st_mtime_ns - 5_000_000_000))

    index = repo / ".git" / "index"
    lock = index.with_name("index.lock")
    before = index.read_bytes(), index.stat().st_mtime_ns
    for locked in (False, True):
        if locked:
            lock.write_bytes(b"sentinel")
        files, ok = hooks_cmd._discover_dirty_core_files(str(repo))
        assert ok
        assert {Path(path).name for path in files} == {"dirty.py", "staged.py", "new.py"}
        assert (index.read_bytes(), index.stat().st_mtime_ns) == before
        if locked:
            assert lock.read_bytes() == b"sentinel"
        else:
            assert not lock.exists()


def test_default_session_schema_and_legacy_session_defaults(paths: OhBrosPaths) -> None:
    state = hooks_cmd._default_session()
    assert state["explicit_oh_bros"] is False
    assert state["explicit_turn_hash"] is None
    assert state["turn_started_at"] == state["started_at"]
    assert state["explicit_ever"] is False
    assert state["turn_seq"] == 0 and state["turn_completed"] is False
    assert state["completed_seq"] == 0
    assert state["completed_max_step"] == -1 and state["completed_max_inv"] == -1
    assert state["prev_turn_hash"] is None and state["max_step_idx"] == -1
    assert state["max_invocation_num"] == -1
    assert state["max_step_turn_seq"] == -1
    assert state["max_invocation_turn_seq"] == -1
    assert state["bound_max_step"] == -1 and state["bound_max_inv"] == -1
    assert state["dispatch_prev_max_step"] == -1
    assert state["dispatch_prev_max_inv"] == -1
    assert state["turn_prev_max_step"] == -1
    assert state["turn_prev_max_inv"] == -1

    legacy = paths.data_dir / "hook_sessions" / "legacy.json"
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(json.dumps({"started_at": "2020-01-01T00:00:00+00:00", "core_files": []}), encoding="utf-8")
    loaded = hooks_cmd._read_session(legacy)
    assert loaded["explicit_oh_bros"] is False
    assert loaded["explicit_turn_hash"] is None
    assert loaded["turn_started_at"] == "2020-01-01T00:00:00+00:00"
    assert loaded["explicit_ever"] is False
    assert loaded["turn_seq"] == 0 and loaded["turn_completed"] is False
    assert loaded["completed_seq"] == 0
    assert loaded["completed_max_step"] == -1 and loaded["completed_max_inv"] == -1
    assert loaded["prev_turn_hash"] is None and loaded["max_step_idx"] == -1
    assert loaded["max_invocation_num"] == -1
    assert loaded["max_step_turn_seq"] == -1
    assert loaded["max_invocation_turn_seq"] == -1
    assert loaded["bound_max_step"] == -1 and loaded["bound_max_inv"] == -1
    assert loaded["dispatch_prev_max_step"] == -1
    assert loaded["dispatch_prev_max_inv"] == -1
    assert loaded["turn_prev_max_step"] == -1
    assert loaded["turn_prev_max_inv"] == -1

    # A legacy completed session backfills its finished-turn floors from the live counters.
    legacy_completed = paths.data_dir / "hook_sessions" / "legacy-completed.json"
    legacy_completed.write_text(
        json.dumps(
            {
                "started_at": "2020-01-01T00:00:00+00:00",
                "core_files": [],
                "turn_completed": True,
                "max_step_idx": 7,
                "max_invocation_num": 7,
            }
        ),
        encoding="utf-8",
    )
    loaded_completed = hooks_cmd._read_session(legacy_completed)
    assert loaded_completed["completed_max_step"] == 7
    assert loaded_completed["completed_max_inv"] == 7

    floors = hooks_cmd._default_session()
    floors.update(turn_completed=True, completed_max_step=4, completed_max_inv=4)
    assert hooks_cmd._exceeds_completed_floors(floors, 5, 5) is True
    assert hooks_cmd._exceeds_completed_floors(floors, 5, 4) is False
    assert hooks_cmd._exceeds_completed_floors(floors, 4, 5) is False
    assert hooks_cmd._exceeds_completed_floors(floors, None, None) is True


def test_sync_explicit_turn_state_resets_counters_at_boundaries() -> None:
    state = hooks_cmd._default_session()
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "/bros-how"}) == (True, False, False)
    assert state["explicit_oh_bros"] is True and state["explicit_ever"] is True

    state.update(
        core_files=["a.py"],
        edit_workspaces=["ws"],
        seen_dirty_fingerprints={"a.py": "h"},
        reminded_delegate=True,
        stop_review_blocks=2,
        reminded_stop_review=True,
        last_edit_at="2020-01-01T00:00:00+00:00",
    )
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "normal follow-up"}) == (True, False, False)
    assert state["explicit_oh_bros"] is False
    assert state["core_files"] == [] and state["edit_workspaces"] == []
    assert state["seen_dirty_fingerprints"] == {}
    assert state["reminded_delegate"] is False and state["stop_review_blocks"] == 0
    assert state["reminded_stop_review"] is False and state["last_edit_at"] is None

    # Same turn hash is a no-op and must never reset mid-turn counters.
    state["core_files"] = ["b.py"]
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "normal follow-up"}) == (False, False, False)
    assert state["core_files"] == ["b.py"]

    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "用/bros-arena做"}) == (True, True, False)
    assert state["explicit_oh_bros"] is True and state["core_files"] == []


def test_sync_without_user_input_preserves_persisted_mode() -> None:
    state = hooks_cmd._default_session()
    hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "/bros-how"})
    assert hooks_cmd._sync_explicit_turn_state(state, {"conversationId": "c"}) == (False, False, False)
    assert state["explicit_oh_bros"] is True


def test_sync_tracks_turn_sequence_and_restarts_completed_identical_turns() -> None:
    state = hooks_cmd._default_session()
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "/bros-orchestrate fix"}) == (True, False, False)
    first_hash = state["explicit_turn_hash"]
    assert state["turn_seq"] == 1 and state["prev_turn_hash"] is None

    # The identical prompt after a clean Stop allow must be a brand-new turn.
    state["turn_completed"] = True
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "/bros-orchestrate fix"}) == (True, True, False)
    assert state["turn_seq"] == 2 and state["turn_completed"] is False
    assert state["prev_turn_hash"] is None
    assert state["explicit_turn_hash"] == first_hash

    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": NORMAL}) == (True, False, False)
    assert state["turn_seq"] == 3 and state["prev_turn_hash"] == first_hash
    assert state["explicit_oh_bros"] is False

    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "next", "stepIdx": 4}) == (True, False, False)
    assert state["max_step_idx"] == 4
    assert hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "next", "stepIdx": 6}) == (True, False, False)
    assert state["max_step_idx"] == 6


# ─────────────────────────────────────────────────────────────────────────────
# Default-off behavior: normal conversations are undisturbed
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"conversationId": "normal-1", "lastUserInput": NORMAL},
        {"conversationId": "normal-2", "lastUserInput": "open plugins/oh-bros/skills/bros-arena/SKILL.md"},
        {"conversationId": "normal-3", "lastUserInput": "tell me about oh-bros"},
        {"conversationId": "normal-4", "lastUserInput": "请直接修复这个 BUG"},
        {"conversationId": "normal-5", "lastUserInput": "文档示例\n> /bros-bugfix 直接修复"},
    ],
)
def test_normal_session_start_skips_discovery_and_roster(paths, monkeypatch, payload) -> None:
    calls: list[dict] = []
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: calls.append(kw) or [])
    monkeypatch.setattr(hooks_cmd, "_format_roster_message", lambda *a, **kw: pytest.fail("roster formatted"))
    assert hooks_cmd.handle_session_start(payload) == {}
    assert calls == []
    if payload.get("conversationId"):
        assert _state(paths, payload["conversationId"])["explicit_oh_bros"] is False


def test_normal_session_start_still_snapshots_preexisting_dirty(paths, tmp_path) -> None:
    repo = tmp_path / "repo-snapshot"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    assert hooks_cmd.handle_session_start({"conversationId": "snapshot", "workspaceRoot": str(repo),
                                          "lastUserInput": NORMAL}) == {}
    state = _state(paths, "snapshot")
    assert state["explicit_oh_bros"] is False
    assert list(state["preexisting_dirty"]) == [hooks_cmd._normalize_root(str(repo / "src" / "a.py"))]


def test_normal_pre_invocation_ignores_cached_roster_and_three_edits(paths, monkeypatch) -> None:
    conversation = "normal-pre"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(paths.data_dir.parent), "lastUserInput": NORMAL}
    ) == {}
    state_file = _session_file(paths, conversation)
    state = json.loads(state_file.read_text(encoding="utf-8"))
    state["core_files"] = ["/x/a.py", "/x/b.ts", "/x/c.go"]
    state["reminded_delegate"] = False
    state_file.write_text(json.dumps(state), encoding="utf-8")
    _cache_agent(paths)

    monkeypatch.setattr(hooks_cmd, "_read_cached_roster", lambda *a, **kw: pytest.fail("roster read"))
    monkeypatch.setattr(Ledger, "__init__", lambda *a, **kw: pytest.fail("PreInvocation constructed Ledger"))
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: pytest.fail("PreInvocation ran discovery"))
    assert hooks_cmd.handle_pre_invocation({"conversationId": conversation, "lastUserInput": NORMAL}) == {}
    assert _state(paths, conversation)["reminded_delegate"] is False
    assert _state(paths, conversation)["roster_announced"] is False


@pytest.mark.parametrize("kind", ["tool-files", "shell-files", "shell-lines"])
def test_normal_stop_allows_without_git_or_tasks(paths, tmp_path, monkeypatch, kind) -> None:
    conversation = f"normal-stop-{kind}"
    repo = tmp_path / f"repo-{kind}"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    payload = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    if kind == "tool-files":
        for rel in ("src/a.py", "src/b.py"):
            (repo / rel).write_text("changed = 2\n", encoding="utf-8")
            assert hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}}) == {}
    elif kind == "shell-files":
        (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
        (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
        assert hooks_cmd.handle_post_tool(
            {**payload, "toolCall": {"name": "run_command", "args": {"command": "fixture"}}}
        ) == {}
    else:
        (repo / "src" / "a.py").write_text("a = 1\n" + "line = 2\n" * 60, encoding="utf-8")
        assert hooks_cmd.handle_post_tool(
            {**payload, "toolCall": {"name": "run_command", "args": {"command": "fixture"}}}
        ) == {}

    assert _state(paths, conversation)["core_files"] == []
    monkeypatch.setattr(hooks_cmd, "_run_git_stop", lambda *a, **kw: pytest.fail("git ran for a normal Stop"))
    monkeypatch.setattr(hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("tasks queried"))
    assert hooks_cmd.handle_stop(payload) == {"decision": "allow"}


def test_normal_tab_never_gets_hijacked_by_other_tab_prepared_task(paths, tmp_path, monkeypatch) -> None:
    repo_a = tmp_path / "repo-a"
    repo_a.mkdir()
    turn_a = {"conversationId": "tab-a", "workspaceRoot": str(repo_a), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    task_id = _record_task(paths, project_root=repo_a)

    monkeypatch.setattr(hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("Tab B queried tasks"))
    assert hooks_cmd.handle_stop({"conversationId": "tab-b", "lastUserInput": NORMAL}) == {"decision": "allow"}
    assert task_id


# ─────────────────────────────────────────────────────────────────────────────
# Explicit active behavior: roster, Player-Coach, Stop guardrails
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("command", [EXPLICIT, "/bros-bugfix investigate a crash"])
def test_explicit_session_start_injects_roster_once(paths, monkeypatch, command) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: [])
    reply = hooks_cmd.handle_session_start({"conversationId": "explicit-start", "lastUserInput": command})
    msg = reply["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "[Oh-Bros Roster]" in msg
    assert "Explicit Oh-Bros command active: use `oh_bros_discover` / `oh_bros_prepare` + " in msg
    state = _state(paths, "explicit-start")
    assert state["explicit_oh_bros"] is True and state["explicit_ever"] is True
    assert state["roster_announced"] is True


def test_session_start_without_conversation_uses_payload_command(monkeypatch) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: [])
    reply = hooks_cmd.handle_session_start({"lastUserInput": "/bros-how inspect"})
    assert "[Oh-Bros Roster]" in reply["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert hooks_cmd.handle_session_start({"lastUserInput": NORMAL}) == {}


def test_explicit_pre_invocation_read_only_roster_fallback(paths, monkeypatch) -> None:
    _cache_agent(paths)
    monkeypatch.setattr(Ledger, "__init__", lambda *a, **kw: pytest.fail("PreInvocation constructed Ledger"))
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: pytest.fail("PreInvocation ran discovery"))
    payload = {"conversationId": "explicit-fallback", "lastUserInput": "/bros-why did it fail"}
    reply = hooks_cmd.handle_pre_invocation(payload)
    msg = reply["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "[Oh-Bros Roster]" in msg and "cached-reviewer" in msg
    assert _state(paths, "explicit-fallback")["roster_announced"] is True
    assert hooks_cmd.handle_pre_invocation(payload) == {}


def test_explicit_player_coach_reminder_after_three_edits(paths, tmp_path) -> None:
    workspace = paths.data_dir.parent / "pc-workspace"
    payload = {"conversationId": "explicit-pc", "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    for target in ("src/a.py", "src/b.ts", "src/c.go"):
        assert hooks_cmd.handle_post_tool(
            _edit(target, conversation_id="explicit-pc", user_input=EXPLICIT, cwd=workspace)
        ) == {}
    assert _state(paths, "explicit-pc")["core_files"]
    reminder = hooks_cmd.handle_pre_invocation(payload)
    assert reminder["injectSteps"][0]["systemMessage"]["systemMessage"].startswith("[Oh-Bros Player-Coach Reminder]")
    assert _state(paths, "explicit-pc")["reminded_delegate"] is True
    assert hooks_cmd.handle_pre_invocation(payload) == {}


def test_explicit_player_coach_suppressed_by_current_turn_external_task(paths, tmp_path) -> None:
    workspace = tmp_path / "pc-external"
    workspace.mkdir()
    payload = {"conversationId": "explicit-pc-ext", "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    for target in ("src/a.py", "src/b.ts", "src/c.go"):
        hooks_cmd.handle_post_tool(
            _edit(target, conversation_id="explicit-pc-ext", user_input=EXPLICIT, cwd=workspace)
        )
    _record_task(paths, project_root=workspace)
    assert hooks_cmd.handle_pre_invocation(payload) == {}
    assert _state(paths, "explicit-pc-ext")["reminded_delegate"] is False


def test_explicit_stop_blocks_two_files_until_fresh_review(paths, tmp_path) -> None:
    workspace = tmp_path / "stop-two"
    workspace.mkdir()
    payload = {"conversationId": "explicit-stop-two", "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    for rel in ("src/a.py", "src/b.py"):
        (workspace / rel).parent.mkdir(parents=True, exist_ok=True)
        (workspace / rel).write_text("changed = 2\n", encoding="utf-8")
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert _state(paths, "explicit-stop-two")["core_files"] and len(_state(paths, "explicit-stop-two")["core_files"]) == 2
    blocked = hooks_cmd.handle_stop(payload)
    assert blocked["decision"] == "continue" and 'review_target="workspace_diff"' in blocked["reason"]
    _record_passing_review(paths, workspace)
    assert hooks_cmd.handle_stop(payload) == {"decision": "allow"}
    assert _state(paths, "explicit-stop-two")["turn_completed"] is True


def test_explicit_stop_blocks_over_fifty_lines_single_file(paths, tmp_path) -> None:
    repo = tmp_path / "stop-lines"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    payload = {"conversationId": "explicit-stop-lines", "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    (repo / "src" / "a.py").write_text("a = 1\n" + "changed = 2\n" * 60, encoding="utf-8")
    hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}})
    blocked = hooks_cmd.handle_stop(payload)
    assert blocked["decision"] == "continue" and 'review_target="workspace_diff"' in blocked["reason"]


def test_explicit_stop_two_block_cap_still_applies(paths, tmp_path) -> None:
    workspace = tmp_path / "stop-cap"
    workspace.mkdir()
    payload = {"conversationId": "explicit-stop-cap", "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    decisions = [hooks_cmd.handle_stop(payload)["decision"] for _ in range(3)]
    assert decisions == ["continue", "continue", "allow"]
    state = _state(paths, "explicit-stop-cap")
    assert state["stop_review_blocks"] == 2
    assert state["turn_completed"] is True


def test_trusted_subagent_never_gets_roster_or_stop_guards(paths, monkeypatch) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: pytest.fail("subagent discovery"))
    payload = {"conversationId": "explicit-sub", "lastUserInput": EXPLICIT, "isSubagent": True}
    assert hooks_cmd.handle_session_start(payload) == {}
    assert hooks_cmd.handle_pre_invocation(payload) == {}
    assert hooks_cmd.handle_stop(payload) == {"decision": "allow"}
    assert _state(paths, "explicit-sub")["is_subagent"] is True


# ─────────────────────────────────────────────────────────────────────────────
# Multi-turn transitions
# ─────────────────────────────────────────────────────────────────────────────


def test_turn_explicit_then_normal_edits_allows_stop(paths, tmp_path) -> None:
    workspace = tmp_path / "turn-a"
    workspace.mkdir()
    conversation = "turn-a"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": "/bros-how x"}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    assert _state(paths, conversation)["explicit_oh_bros"] is True
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    assert _state(paths, conversation)["explicit_oh_bros"] is False
    assert _state(paths, conversation)["explicit_ever"] is True

    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn2, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert _state(paths, conversation)["core_files"] == []
    assert hooks_cmd.handle_stop(turn2) == {"decision": "allow"}


def test_turn_normal_edits_then_explicit_readonly_allows_stop(paths, tmp_path) -> None:
    repo = tmp_path / "turn-b"
    _init_repo(repo, {"a.py": "a = 1\n", "b.py": "b = 1\n"})
    conversation = "turn-b"
    normal_turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    explicit_turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "/bros-how inspect"}

    assert hooks_cmd.handle_pre_invocation(normal_turn) == {}
    (repo / "a.py").write_text("a = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**normal_turn, "toolCall": {"name": "edit_file", "args": {"Path": "a.py"}}})
    (repo / "b.py").write_text("b = 2\n", encoding="utf-8")
    hooks_cmd.handle_post_tool({**normal_turn, "toolCall": {"name": "run_command", "args": {"command": "fixture"}}})
    assert hooks_cmd.handle_stop(normal_turn) == {"decision": "allow"}

    assert hooks_cmd.handle_pre_invocation(explicit_turn) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is True and state["core_files"] == [] and state["last_edit_at"] is None
    expected = {hooks_cmd._normalize_root(str(repo / "a.py")), hooks_cmd._normalize_root(str(repo / "b.py"))}
    assert set(state["preexisting_dirty"]) >= expected
    assert hooks_cmd.handle_stop(explicit_turn) == {"decision": "allow"}


def test_turn_followup_after_explicit_never_queries_tasks_or_blocks(paths, tmp_path, monkeypatch) -> None:
    repo = tmp_path / "turn-c"
    repo.mkdir()
    conversation = "turn-c"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "继续"}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    task_id = _record_task(paths, project_root=repo)
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    assert _state(paths, conversation)["explicit_oh_bros"] is False

    # A normal follow-up turn must never be hijacked by a prepared task, even one that an
    # earlier explicit turn could have created in this same workspace.
    monkeypatch.setattr(
        hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("normal turn queried tasks")
    )
    assert hooks_cmd.handle_stop(turn2) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True
    assert task_id


# ─────────────────────────────────────────────────────────────────────────────
# PreToolUse activation
# ─────────────────────────────────────────────────────────────────────────────


def test_exec_activation_guards_its_tab_and_never_pollutes_other_tabs(paths, tmp_path) -> None:
    workspace = tmp_path / "exec-activation"
    workspace.mkdir()
    task_id = _record_task(paths, project_root=workspace, state="prepared")
    payload = {"conversationId": "tab-exec", "cwd": str(workspace), "lastUserInput": "run the queued agent"}
    allowed = hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}}}
    )
    assert allowed["decision"] == "allow"
    assert _state(paths, "tab-exec")["explicit_oh_bros"] is True
    assert _state(paths, "tab-exec")["explicit_ever"] is True
    assert not _session_file(paths, "tab-other").exists()

    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert len(_state(paths, "tab-exec")["core_files"]) == 2
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"
    assert hooks_cmd.handle_stop({"conversationId": "tab-other", "lastUserInput": "unrelated"}) == {"decision": "allow"}


def test_natural_language_exec_activation_keeps_stop_guardrails(paths, tmp_path) -> None:
    workspace = tmp_path / "nl-activation"
    workspace.mkdir()
    conversation = "tab-nl"
    task_id = _record_task(paths, project_root=workspace, state="prepared")
    payload = {"conversationId": conversation, "cwd": str(workspace), "lastUserInput": "please orchestrate this with oh-bros"}
    assert hooks_cmd.handle_pre_invocation(payload) == {}
    assert not _session_file(paths, conversation).exists()
    assert hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}}}
    )["decision"] == "allow"
    assert _state(paths, conversation)["explicit_oh_bros"] is True
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert hooks_cmd.handle_stop(payload)["decision"] == "continue"


def test_managed_invoke_activates_only_valid_managed_dispatch(paths, tmp_path) -> None:
    workspace = tmp_path / "invoke-ws"
    workspace.mkdir()
    ledger = Ledger(paths.db_path)
    row, _ = ledger.prepare_task(
        run_id="run-invoke",
        request_id="invoke-ok",
        project_root=str(workspace),
        brief=TaskBrief(goal="inspect"),
        agent_id="native:research",
        family="google",
        model=None,
        effort=None,
    )
    task_id = row["task_id"]
    payload = {
        "conversationId": "tab-invoke",
        "workspaceRoot": str(workspace),
        "toolCall": {
            "name": "invoke_subagent",
            "args": {"TypeName": "research", "Prompt": f"[oh-bros task={task_id}] inspect files"},
        },
    }
    assert hooks_cmd.handle_pre_tool(payload) == {"decision": "allow"}
    assert _state(paths, "tab-invoke")["explicit_oh_bros"] is True

    cli_row, _ = ledger.prepare_task(
        run_id="run-invoke",
        request_id="invoke-cli",
        project_root=str(workspace),
        brief=TaskBrief(goal="inspect"),
        agent_id="codex",
        family="openai",
        model=None,
        effort=None,
    )
    denied = hooks_cmd.handle_pre_tool(
        {
            "conversationId": "tab-invoke-denied",
            "workspaceRoot": str(workspace),
            "toolCall": {"name": "invoke_subagent", "args": {"Prompt": f"[oh-bros task={cli_row['task_id']}] inspect"}},
        }
    )
    assert denied["decision"] == "deny"
    assert not _session_file(paths, "tab-invoke-denied").exists()

    unmanaged = hooks_cmd.handle_pre_tool(
        {"conversationId": "tab-unmanaged", "toolCall": {"name": "invoke_subagent", "args": {"Prompt": "research only"}}}
    )
    assert unmanaged == {"decision": "allow"}
    assert not _session_file(paths, "tab-unmanaged").exists()


def test_direct_cli_deny_reason_names_explicit_invocation(paths: OhBrosPaths) -> None:
    result = hooks_cmd.handle_pre_tool(
        {
            "conversationId": "tab-deny",
            "lastUserInput": EXPLICIT,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex exec hi"}},
        }
    )
    assert result["decision"] == "deny"
    assert "oh_bros_prepare" in result["reason"]
    assert "when the user explicitly invokes an Oh-Bros command" in result["reason"]
    # The explicit cold-start PreToolUse is evaluated in memory: no un-snapshotted session file
    # may be created before SessionStart can capture the pre-existing dirty baseline.
    assert not _session_file(paths, "tab-deny").exists()
    ordinary = hooks_cmd.handle_pre_tool(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}}}
    )
    assert ordinary == {"decision": "ask"}
    # Legacy direct CLI calls without any turn context fail closed.
    stateless = hooks_cmd.handle_pre_tool(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "codex exec hi"}}}
    )
    assert stateless["decision"] == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Blind-review regression suite
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "text",
    [
        "C:/bros-arena",
        r"D:\bros-arena",
        "~/bros-review",
        "What does `/bros-review` mean?",
        "What does `/bros-orchestrate` do?",
        "Run `bros-arena` to compare",
    ],
)
def test_explicit_command_rejects_paths_and_inline_code_spans(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


@pytest.mark.parametrize(
    "text",
    ["/bros-orchestrate go", "用/bros-arena 对比", "bros-review", "/oh-bros do it"],
)
def test_explicit_command_still_matches_real_invocations(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is True


def test_normal_turn_never_hijacked_by_same_workspace_prepared_task(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "same-workspace"
    repo.mkdir()
    turn1 = {"conversationId": "tab-a", "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    turn2 = {"conversationId": "tab-a", "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    assert _state(paths, "tab-a")["explicit_oh_bros"] is False

    # Tab A is back on a normal question; Tab B's prepared task in the same workspace is irrelevant.
    monkeypatch.setattr(
        hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("normal Stop queried tasks")
    )
    assert hooks_cmd.handle_stop(turn2) == {"decision": "allow"}
    assert _state(paths, "tab-a")["turn_completed"] is True
    assert task_id


def test_session_less_stop_allows_normal_and_queries_only_explicit_turns(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    task_id = _record_task(paths, project_root=paths.data_dir.parent, state="prepared")
    calls: list[tuple] = []
    real = hooks_cmd._safe_prepared_task_ids

    def traced(*args, **kwargs):
        calls.append(args)
        return real(*args, **kwargs)

    monkeypatch.setattr(hooks_cmd, "_safe_prepared_task_ids", traced)
    assert hooks_cmd.handle_stop({}) == {"decision": "allow"}
    assert calls == []

    reminder = hooks_cmd.handle_stop({"lastUserInput": EXPLICIT})
    assert reminder["decision"] == "continue" and task_id in reminder["reason"]
    assert len(calls) == 1


def test_pre_tool_direct_cli_policy_only_applies_to_explicit_turns(paths: OhBrosPaths) -> None:
    normal_payload = {"conversationId": "normal-cli", "lastUserInput": NORMAL}
    for command in ("codex --version", "claude --version"):
        result = hooks_cmd.handle_pre_tool(
            {**normal_payload, "toolCall": {"name": "run_command", "args": {"CommandLine": command}}}
        )
        assert result == {"decision": "ask"}
    # A PreToolUse before SessionStart must not create an un-snapshotted session file.
    assert not _session_file(paths, "normal-cli").exists()

    explicit_payload = {"conversationId": "explicit-cli", "lastUserInput": EXPLICIT}
    for command in ("codex --version", "claude --version"):
        result = hooks_cmd.handle_pre_tool(
            {**explicit_payload, "toolCall": {"name": "run_command", "args": {"CommandLine": command}}}
        )
        assert result["decision"] == "deny"

    # A persisted explicit active conversation keeps denying even without a fresh user input.
    assert hooks_cmd.handle_pre_invocation({"conversationId": "explicit-active", "lastUserInput": EXPLICIT}) == {}
    active = hooks_cmd.handle_pre_tool(
        {"conversationId": "explicit-active",
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert active["decision"] == "deny"

    # A missing turn context is distinct from an ordinary non-explicit turn.
    stateless = hooks_cmd.handle_pre_tool(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert stateless["decision"] == "deny"


@pytest.mark.parametrize("case", ["missing", "terminal", "foreign"])
def test_exec_activation_requires_live_matching_ledger_task(
    paths: OhBrosPaths, tmp_path: Path, case: str
) -> None:
    workspace = tmp_path / f"exec-{case}"
    workspace.mkdir()
    foreign = tmp_path / f"foreign-{case}"
    foreign.mkdir()
    if case == "missing":
        task_id = "t-0123456789"
    elif case == "terminal":
        task_id = _record_task(paths, project_root=workspace, state="succeeded")
    else:
        task_id = _record_task(paths, project_root=foreign, state="prepared")
    payload = {"conversationId": f"exec-{case}", "cwd": str(workspace), "lastUserInput": NORMAL}
    result = hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}}}
    )
    assert result["decision"] == "allow"
    assert not _session_file(paths, f"exec-{case}").exists()


def test_exec_activation_fails_closed_on_corrupt_ledger(paths: OhBrosPaths, tmp_path: Path) -> None:
    workspace = tmp_path / "exec-corrupt"
    workspace.mkdir()
    paths.data_dir.mkdir(parents=True, exist_ok=True)
    paths.db_path.write_bytes(b"not a sqlite database")
    payload = {"conversationId": "exec-corrupt", "cwd": str(workspace), "lastUserInput": NORMAL}
    result = hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": "oh-bros exec t-0123456789"}}}
    )
    assert result["decision"] == "allow"
    assert not _session_file(paths, "exec-corrupt").exists()


@pytest.mark.parametrize("state", ["prepared", "queued", "running"])
def test_exec_activation_accepts_live_ledger_task(
    paths: OhBrosPaths, tmp_path: Path, state: str
) -> None:
    workspace = tmp_path / f"live-{state}"
    workspace.mkdir()
    task_id = _record_task(paths, project_root=workspace, state=state)
    payload = {"conversationId": f"live-{state}", "cwd": str(workspace), "lastUserInput": "run the queued agent"}
    result = hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}}}
    )
    assert result["decision"] == "allow"
    assert _state(paths, f"live-{state}")["explicit_oh_bros"] is True


def test_explicit_turn_replaces_stale_preexisting_dirty_baseline(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])
    repo = tmp_path / "stale-baseline"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    turn1 = {"conversationId": "stale-baseline", "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    hooks_cmd.handle_session_start(turn1)
    assert len(_state(paths, "stale-baseline")["preexisting_dirty"]) == 2
    assert hooks_cmd.handle_stop(turn1) == {"decision": "allow"}

    # Turn 1's dirty files are cleaned before Turn 2 starts.
    _git(repo, "checkout", "--", "src/a.py", "src/b.py")
    turn2 = {"conversationId": "stale-baseline", "workspaceRoot": str(repo),
             "lastUserInput": "/bros-orchestrate fix it again"}
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    assert _state(paths, "stale-baseline")["preexisting_dirty"] == {}

    # Shell edits resurrect exactly Turn 1's old content: stale fingerprints must never mask them.
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    result = hooks_cmd.handle_stop(turn2)
    assert result["decision"] == "continue"
    assert 'review_target="workspace_diff"' in result["reason"]


def test_consecutive_explicit_turns_reset_edit_counters(paths: OhBrosPaths, tmp_path: Path) -> None:
    workspace = tmp_path / "consecutive-explicit"
    workspace.mkdir()
    conversation = "consecutive-explicit"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "/bros-orchestrate fix"}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "/bros-how explain the change"}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn1, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    _record_passing_review(paths, workspace)
    assert hooks_cmd.handle_stop(turn1) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is True
    assert state["core_files"] == []
    assert state["stop_review_blocks"] == 0
    assert hooks_cmd.handle_stop(turn2) == {"decision": "allow"}


def test_pre_invocation_never_absorbs_concurrent_edit_into_baseline(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "toctou-edit"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "toctou-edit"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_session_start(turn1) == {}
    session_file = _session_file(paths, conversation)
    real_discover = hooks_cmd._discover_dirty_core_files

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
        (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
        with hooks_cmd._session_lock(session_file):
            state = hooks_cmd._read_session(session_file)
            state["edit_seq"] = hooks_cmd._int_field(state.get("edit_seq")) + 1
            hooks_cmd._write_session(session_file, state)
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is True
    assert state["preexisting_dirty"] == {}
    result = hooks_cmd.handle_stop(turn2)
    assert result["decision"] == "continue"


def test_pre_invocation_emits_no_roster_when_turn_flips_normal_during_scan(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _cache_agent(paths)
    repo = tmp_path / "toctou-flip"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "toctou-flip"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_session_start(turn1) == {}
    session_file = _session_file(paths, conversation)
    real_discover = hooks_cmd._discover_dirty_core_files

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        with hooks_cmd._session_lock(session_file):
            state = hooks_cmd._read_session(session_file)
            hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": "another normal follow-up"})
            hooks_cmd._write_session(session_file, state)
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state.get("roster_announced") is not True


def test_stale_stop_never_blocks_a_new_normal_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = tmp_path / "stale-stop"
    workspace.mkdir()
    conversation = "stale-stop"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn1, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})

    real_review = hooks_cmd._has_fresh_passing_external_review
    fired = False

    def racing_review(*args, **kwargs):
        nonlocal fired
        if not fired:
            fired = True
            assert hooks_cmd.handle_pre_invocation(turn2) == {}
        return real_review(*args, **kwargs)

    monkeypatch.setattr(hooks_cmd, "_has_fresh_passing_external_review", racing_review)
    result = hooks_cmd.handle_stop(turn1)
    assert result == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["stop_review_blocks"] == 0


def test_identical_explicit_prompt_starts_fresh_after_stop_allow(paths: OhBrosPaths, tmp_path: Path) -> None:
    workspace = tmp_path / "identical-prompt"
    workspace.mkdir()
    conversation = "identical-prompt"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-orchestrate fix"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert hooks_cmd.handle_stop(turn)["decision"] == "continue"
    _record_passing_review(paths, workspace)
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["turn_completed"] is True
    assert state["stop_review_blocks"] == 1

    # The user sends the identical prompt again: the host opens a genuinely new turn.
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    state = _state(paths, conversation)
    assert state["core_files"] == []
    assert state["stop_review_blocks"] == 0
    assert state["turn_completed"] is False


def test_late_post_tool_use_from_previous_turn_cannot_flip_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-post"
    workspace.mkdir()
    conversation = "late-post"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "/bros-orchestrate fix"}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False and state["prev_turn_hash"] is not None
    turn_seq = state["turn_seq"]

    late = {
        **turn1,
        "stepIdx": 99,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
    }
    assert hooks_cmd.handle_post_tool(late) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["turn_seq"] == turn_seq


def test_older_step_idx_post_tool_use_cannot_flip_a_later_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-step"
    workspace.mkdir()
    conversation = "late-step"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "/bros-orchestrate fix", "stepIdx": 9}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    turn3 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "another normal follow-up"}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    assert _state(paths, conversation)["max_step_idx"] == 9
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    assert hooks_cmd.handle_pre_invocation(turn3) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    turn_seq = state["turn_seq"]

    # Turn 1's input is no longer prev_turn_hash, so only the older stepIdx can reject this event.
    late = {
        **turn1,
        "stepIdx": 2,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}},
    }
    assert hooks_cmd.handle_post_tool(late) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["turn_seq"] == turn_seq
    assert state["max_step_idx"] == 9


# ─────────────────────────────────────────────────────────────────────────────
# Round 2 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_exec_task_id_is_taken_from_exec_argument_not_install_path(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "exec-path-id"
    workspace.mkdir()
    live_id = _record_task(paths, project_root=workspace, state="prepared")
    stale_id = "t-0000000001"
    assert live_id != stale_id

    stale_install = tmp_path / stale_id / "oh-bros.exe"
    live_payload = {
        "conversationId": "exec-stale-path",
        "cwd": str(workspace),
        "lastUserInput": "run the queued agent",
    }
    allowed = hooks_cmd.handle_pre_tool(
        {
            **live_payload,
            "toolCall": {
                "name": "run_command",
                "args": {"CommandLine": f'"{stale_install}" exec {live_id}'},
            },
        }
    )
    assert allowed["decision"] == "allow"
    assert _state(paths, "exec-stale-path")["explicit_oh_bros"] is True

    live_install = tmp_path / live_id / "oh-bros.exe"
    dead_payload = {
        "conversationId": "exec-live-path",
        "cwd": str(workspace),
        "lastUserInput": "run the queued agent",
    }
    dead = hooks_cmd.handle_pre_tool(
        {
            **dead_payload,
            "toolCall": {
                "name": "run_command",
                "args": {"CommandLine": f'"{live_install}" exec {stale_id}'},
            },
        }
    )
    assert dead["decision"] == "allow"
    assert not _session_file(paths, "exec-live-path").exists()


@pytest.mark.parametrize(
    "text",
    [
        "``/bros-review``",
        "```\n/bros-review\n```",
        "“/bros-review” 是什么意思",
        'What does "/bros-review" mean?',
        "'/bros-review'",
    ],
)
def test_explicit_command_rejects_code_fences_and_quoted_citations(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


@pytest.mark.parametrize(
    "text",
    [
        "/bros-orchestrate fix",
        "用/bros-orchestrate做",
        "请用 bros-arena 对比",
        "(/bros-review)",
    ],
)
def test_explicit_command_still_matches_unquoted_invocations(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is True


def test_completed_explicit_turn_does_not_deny_followup_pre_tool(paths: OhBrosPaths, tmp_path: Path) -> None:
    workspace = tmp_path / "completed-pre-tool"
    workspace.mkdir()
    conversation = "completed-pre-tool"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    followup = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert followup == {"decision": "ask"}


def test_late_stop_from_superseded_explicit_turn_never_flips_current_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-stop-abc"
    workspace.mkdir()
    conversation = "late-stop-abc"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    turn_b = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    turn_c = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": "another normal follow-up",
    }
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    turn_seq_b = state["turn_seq"]

    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["turn_seq"] == turn_seq_b

    assert hooks_cmd.handle_pre_invocation(turn_c) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    turn_seq_c = state["turn_seq"]

    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["turn_seq"] == turn_seq_c


def test_late_post_tool_use_never_mutates_completed_or_superseded_turns(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-post-complete"
    workspace.mkdir()
    conversation = "late-post-complete"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    hooks_cmd.handle_post_tool({**turn1, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}})
    assert hooks_cmd.handle_stop(turn1) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True

    late_same_turn = {
        **turn1,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}},
    }
    assert hooks_cmd.handle_post_tool(late_same_turn) == {}
    after_same = _state(paths, conversation)
    assert after_same["turn_completed"] is True
    assert after_same["core_files"] == completed["core_files"]
    assert after_same["edit_seq"] == completed["edit_seq"]
    assert after_same["preexisting_dirty"] == completed["preexisting_dirty"]

    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    before_late = _state(paths, conversation)
    assert before_late["explicit_oh_bros"] is False
    late_prev = {
        **turn1,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/c.py"}},
    }
    assert hooks_cmd.handle_post_tool(late_prev) == {}
    after_late = _state(paths, conversation)
    assert after_late["explicit_oh_bros"] is False
    assert after_late["turn_seq"] == before_late["turn_seq"]
    assert after_late["core_files"] == before_late["core_files"]
    assert after_late["edit_seq"] == before_late["edit_seq"]
    assert after_late["preexisting_dirty"] == before_late["preexisting_dirty"]
    assert after_late["turn_completed"] == before_late["turn_completed"]


def test_session_start_skips_roster_when_turn_flips_during_discovery(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    conversation = "session-start-flip"
    payload = {"conversationId": conversation, "lastUserInput": EXPLICIT}
    session_file = _session_file(paths, conversation)

    def racing_discover(self, **kw):
        with hooks_cmd._session_lock(session_file):
            state = hooks_cmd._read_session(session_file)
            hooks_cmd._sync_explicit_turn_state(state, {"lastUserInput": NORMAL})
            hooks_cmd._write_session(session_file, state)
        return []

    monkeypatch.setattr(DiscoveryEngine, "discover", racing_discover)
    reply = hooks_cmd.handle_session_start(payload)
    assert reply == {}
    assert "[Oh-Bros Roster]" not in json.dumps(reply)
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state.get("roster_announced") is not True


def test_normal_pre_invocation_does_not_create_session_before_session_start(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "preinvoke-empty"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    conversation = "preinvoke-empty"
    payload = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    session_file = _session_file(paths, conversation)
    lock_file = session_file.with_suffix(".lock")

    assert hooks_cmd.handle_pre_invocation(payload) == {}
    assert not session_file.exists()
    assert not lock_file.exists()

    assert hooks_cmd.handle_session_start(payload) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["dirty_snapshotted"] is True
    assert list(state["preexisting_dirty"]) == [hooks_cmd._normalize_root(str(repo / "src" / "a.py"))]


# ─────────────────────────────────────────────────────────────────────────────
# Round 3 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_textless_stop_and_stale_post_tool_from_completed_turn_never_leak(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "textless-completed"
    repo.mkdir()
    conversation = "textless-completed"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert (
        hooks_cmd.handle_post_tool(
            {**turn, "stepIdx": 9, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}}
        )
        == {}
    )
    assert _state(paths, conversation)["max_step_idx"] == 9
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True

    # A text-less PostToolUse with an older stepIdx belongs to the finished turn: it must be
    # ignored before touching core_files / edit_seq / max_step_idx.
    late_edit = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "stepIdx": 2,
        "cwd": str(repo),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}},
    }
    assert hooks_cmd.handle_post_tool(late_edit) == {}
    after_edit = _state(paths, conversation)
    assert after_edit["core_files"] == completed["core_files"]
    assert after_edit["edit_seq"] == completed["edit_seq"]
    assert after_edit["max_step_idx"] == 9
    assert after_edit["turn_completed"] is True

    # Tab B's prepared task in the same workspace must never hijack Tab A's text-less Stop.
    task_id = _record_task(paths, project_root=repo, state="prepared")
    monkeypatch.setattr(
        hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("text-less Stop queried tasks")
    )
    monkeypatch.setattr(
        hooks_cmd, "_run_git_stop", lambda *a, **kw: pytest.fail("text-less Stop ran git")
    )
    assert hooks_cmd.handle_stop({"conversationId": conversation, "workspaceRoot": str(repo)}) == {
        "decision": "allow"
    }
    assert _state(paths, conversation)["turn_completed"] is True
    assert task_id


def test_textless_post_tool_advances_max_step_idx_on_active_explicit_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "textless-active"
    workspace.mkdir()
    conversation = "textless-active"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    textless = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "stepIdx": 4,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
    }
    assert hooks_cmd.handle_post_tool(textless) == {}
    state = _state(paths, conversation)
    assert state["max_step_idx"] == 4
    assert state["core_files"]

    stale = {**textless, "stepIdx": 1, "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}}}
    assert hooks_cmd.handle_post_tool(stale) == {}
    after = _state(paths, conversation)
    assert after["max_step_idx"] == 4
    assert after["core_files"] == state["core_files"]
    assert after["edit_seq"] == state["edit_seq"]


def test_late_session_start_never_whitelists_post_start_shell_edits(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: [])
    repo = tmp_path / "late-session-start"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "late-session-start"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    before = _state(paths, conversation)
    assert before["preexisting_dirty"] == {}
    # A brand-new explicit PreInvocation snapshots the (clean) baseline before SessionStart.
    assert before["dirty_snapshotted"] is True

    # The host delivers SessionStart late, after the explicit turn began and shell commands
    # modified two core files. Those edits must not become a preexisting-dirty baseline.
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    hooks_cmd.handle_session_start(turn)
    after_start = _state(paths, conversation)
    assert after_start["preexisting_dirty"] == {}
    assert after_start["dirty_snapshotted"] is True

    result = hooks_cmd.handle_stop(turn)
    assert result["decision"] == "continue"
    assert 'review_target="workspace_diff"' in result["reason"]


def test_live_exec_after_completed_normal_turn_restores_textless_cli_deny(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "exec-reopens"
    workspace.mkdir()
    conversation = "exec-reopens"
    normal = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(normal) == {}
    assert hooks_cmd.handle_stop(normal) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    task_id = _record_task(paths, project_root=workspace, state="prepared")
    allowed = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "cwd": str(workspace),
            "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
        }
    )
    assert allowed["decision"] == "allow"
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is True
    assert state["turn_completed"] is False

    # The subsequent text-less PreToolUse must see the reopened explicit turn and deny the CLI.
    denied = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert denied["decision"] == "deny"


def test_delayed_stop_cannot_reactivate_turn_after_twenty_turns(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "stop-old-turn"
    workspace.mkdir()
    conversation = "stop-old-turn"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(workspace),
             "lastUserInput": "/bros-review the diff"}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    turn1_hash = _state(paths, conversation)["explicit_turn_hash"]
    for index in range(20):
        assert hooks_cmd.handle_pre_invocation(
            {
                "conversationId": conversation,
                "workspaceRoot": str(workspace),
                "lastUserInput": f"normal follow-up {index}",
            }
        ) == {}
    before = _state(paths, conversation)
    # The delayed Stop's hash fell out of the bounded 16-entry superseded-turn history.
    assert turn1_hash not in before["recent_turn_hashes"]
    assert before["explicit_turn_hash"] != turn1_hash

    assert hooks_cmd.handle_stop(turn1) == {"decision": "allow"}
    after = _state(paths, conversation)
    assert after["explicit_turn_hash"] == before["explicit_turn_hash"]
    assert after["explicit_oh_bros"] is False
    assert after["turn_seq"] == before["turn_seq"]


@pytest.mark.parametrize(
    "text",
    [
        "文档写着 “示例命令 /bros-review 仅供参考”",
        'What does "run /bros-review" mean?',
        "~~~text\n/bros-review\n~~~",
        "````md\n```\ncode\n```\n/bros-review\n````",
    ],
)
def test_explicit_command_rejects_quoted_citations_and_commonmark_fences(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


@pytest.mark.parametrize(
    "text",
    ['/bros-orchestrate 修改 "README.md"', "用 /bros-arena 对比 “方案A”"],
)
def test_explicit_command_still_matches_commands_beside_quoted_arguments(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is True


def test_overlapping_stop_phase3_honors_racing_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = tmp_path / "overlap-stop"
    workspace.mkdir()
    conversation = "overlap-stop"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})

    real_review = hooks_cmd._has_fresh_passing_external_review
    nested_results: list[dict] = []
    in_nested = [False]

    def racing_review(*args, **kwargs):
        if in_nested[0]:
            return True
        in_nested[0] = True
        try:
            nested_results.append(hooks_cmd.handle_stop(turn))
        finally:
            in_nested[0] = False
        return real_review(*args, **kwargs)

    monkeypatch.setattr(hooks_cmd, "_has_fresh_passing_external_review", racing_review)
    first = hooks_cmd.handle_stop(turn)
    assert nested_results == [{"decision": "allow"}]
    assert first == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["turn_completed"] is True
    assert state["stop_review_blocks"] == 0


def test_concurrent_pre_invocation_race_keeps_the_later_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "preinvoke-race"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "preinvoke-race"
    seed = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_session_start(seed) == {}
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "/bros-review A", "invocationNum": 1}
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "/bros-orchestrate B", "invocationNum": 2}
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        # Simulate an earlier PreInvocation publishing its turn while this scan is in flight. The
        # earlier turn is strictly older, so the outer newer turn must still win.
        if not fired[0]:
            fired[0] = True
            assert hooks_cmd.handle_pre_invocation(turn_a) == {}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    state = _state(paths, conversation)
    assert state["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b["lastUserInput"])
    assert state["explicit_oh_bros"] is True
    assert state["max_invocation_num"] == 2
    assert state["preexisting_dirty"] == {}


def test_same_turn_completed_stop_rechecks_post_review_shell_edits(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "post-review-reopen"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "post-review-reopen"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    for rel in ("src/a.py", "src/b.py"):
        hooks_cmd.handle_post_tool({**turn, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    assert hooks_cmd.handle_stop(turn)["decision"] == "continue"
    review_id = _record_passing_review(paths, repo)
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True
    assert completed["completed_seq"] >= 1
    completed_seq = completed["completed_seq"]

    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET created_at = ? WHERE task_id = ?",
            ((datetime.now(timezone.utc) - timedelta(seconds=30)).isoformat(), review_id),
        )

    # A same-hash completed Stop must still re-run Phase 2: a post-review shell write is detected
    # and reopens the turn instead of short-circuiting to allow.
    (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
    assert hooks_cmd.handle_stop(turn)["decision"] == "continue"
    reopened = _state(paths, conversation)
    assert reopened["turn_completed"] is False
    assert reopened["completed_seq"] == completed_seq

    # A fresh review completes the reopened turn and bumps the completion generation.
    _record_passing_review(paths, repo)
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["turn_completed"] is True
    assert finished["completed_seq"] == completed_seq + 1


# ─────────────────────────────────────────────────────────────────────────────
# Round 4 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Let's use /bros-orchestrate to fix this, don't touch tests.", True),
        ("Don't forget /bros-review 'README.md'.", True),
        ("Don't treat '/bros-review example' as an instruction.", False),
        ("~~~text\n/bros-review\n~~~~\n/bros-review", True),
        ("> ~~~\n> /bros-review example\n> ~~~", False),
        ("``foo\n/bros-review\nbar``", False),
        ("    /bros-review", False),
        ("[bros-review](skills/bros-review/SKILL.md)", False),
    ],
)
def test_round4_explicit_command_detection_counterexamples(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    "identity,expected",
    [
        ({"isSubagent": True}, "ask"),
        ({"parentConversationId": "outer-parent"}, "ask"),
        ({"prompt": "[oh-bros task=t-0123abcdef] run the worker"}, "deny"),
    ],
)
def test_subagent_identity_requires_evidence_of_management(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch, identity: dict, expected: str
) -> None:
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    payload = {
        "conversationId": f"managed-sub-{sorted(identity)[0]}",
        "lastUserInput": NORMAL,
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        **identity,
    }
    assert hooks_cmd.handle_pre_tool(payload)["decision"] == expected


def test_subagent_env_and_persisted_identity_alone_do_not_deny_direct_cli(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OH_BROS_SUBAGENT", "1")
    env_payload = {
        "conversationId": "managed-sub-env",
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    assert hooks_cmd.handle_pre_tool(env_payload)["decision"] == "ask"
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)

    # Persisted subagent identity suppresses rosters but does not imply an explicit turn.
    assert hooks_cmd.handle_session_start(
        {"conversationId": "managed-sub-persisted", "isSubagent": True, "lastUserInput": "worker"}
    ) == {}
    persisted = {
        "conversationId": "managed-sub-persisted",
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    assert hooks_cmd.handle_pre_tool(persisted)["decision"] == "ask"


def test_ordinary_parent_conversation_gets_ask_for_direct_cli(paths: OhBrosPaths) -> None:
    result = hooks_cmd.handle_pre_tool(
        {
            "conversationId": "ordinary-parent",
            "lastUserInput": NORMAL,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert result == {"decision": "ask"}


def test_textless_pre_invocation_after_completed_explicit_turn_is_silent(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "textless-pre-completed"
    workspace.mkdir()
    conversation = "textless-pre-completed"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-orchestrate guardrail test"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    for rel in ("src/a.py", "src/b.py", "src/c.py"):
        hooks_cmd.handle_post_tool({**turn, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
    state_file = _session_file(paths, conversation)
    state = json.loads(state_file.read_text(encoding="utf-8"))
    state["turn_completed"] = True
    state["completed_seq"] = hooks_cmd._int_field(state.get("completed_seq")) + 1
    state_file.write_text(json.dumps(state), encoding="utf-8")

    assert hooks_cmd.handle_pre_invocation({"conversationId": conversation}) == {}
    after = _state(paths, conversation)
    assert after["reminded_delegate"] is False
    assert after["roster_announced"] is False
    assert after["turn_completed"] is True


def test_textless_stop_without_workspace_root_ignores_other_tab_prepared_task(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    conversation = "textless-stop-no-root"
    turn = {"conversationId": conversation, "lastUserInput": "/bros-orchestrate guardrail test"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    other_tab = tmp_path / "other-tab"
    other_tab.mkdir()
    task_id = _record_task(paths, project_root=other_tab, state="prepared")
    monkeypatch.setattr(
        hooks_cmd, "_safe_prepared_task_ids", lambda *a, **kw: pytest.fail("text-less Stop queried tasks")
    )
    assert hooks_cmd.handle_stop({"conversationId": conversation}) == {"decision": "allow"}
    assert task_id


def test_textless_post_tool_and_late_explicit_text_never_reopen_completed_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-text-completed"
    workspace.mkdir()
    conversation = "late-text-completed"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-orchestrate guardrail test"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    hooks_cmd.handle_post_tool({**turn, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}})
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True

    # A text-less PostToolUse after completion is stale even without a stepIdx.
    textless = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}},
    }
    assert hooks_cmd.handle_post_tool(textless) == {}
    after_textless = _state(paths, conversation)
    assert after_textless["core_files"] == completed["core_files"]
    assert after_textless["edit_seq"] == completed["edit_seq"]
    assert after_textless["turn_completed"] is True

    # After >16 later normal turns the old explicit text is no longer in the bounded history, but
    # it still must never switch the active normal turn back to explicit.
    for index in range(17):
        assert hooks_cmd.handle_pre_invocation(
            {
                "conversationId": conversation,
                "workspaceRoot": str(workspace),
                "lastUserInput": f"normal follow-up {index}",
            }
        ) == {}
    before_late = _state(paths, conversation)
    assert before_late["explicit_oh_bros"] is False
    assert hooks_cmd._turn_hash(turn["lastUserInput"]) not in before_late["recent_turn_hashes"]

    late = {
        **turn,
        "cwd": str(workspace),
        "toolCall": {"name": "edit_file", "args": {"Path": "src/c.py"}},
    }
    assert hooks_cmd.handle_post_tool(late) == {}
    after_late = _state(paths, conversation)
    assert after_late["explicit_oh_bros"] is False
    assert after_late["explicit_turn_hash"] == before_late["explicit_turn_hash"]
    assert after_late["turn_seq"] == before_late["turn_seq"]
    assert after_late["core_files"] == before_late["core_files"]
    assert after_late["edit_seq"] == before_late["edit_seq"]


def test_overlapping_stop_newly_dirty_shell_edits_reopen_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "overlap-stop-dirty"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "overlap-stop-dirty"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo),
            "lastUserInput": "/bros-orchestrate guardrail test"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}

    # Shell edits land after the turn started and before Stop B snapshots them.
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    in_nested = [False]
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            # Stop A snapshotted before the shell writes, so its out-of-lock scan is clean.
            return [], True
        result = real_discover(workspace_root, repo_top_out)
        if not fired[0]:
            fired[0] = True
            in_nested[0] = True
            try:
                nested.append(hooks_cmd.handle_stop(turn))
            finally:
                in_nested[0] = False
        return result

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    result = hooks_cmd.handle_stop(turn)
    assert nested == [{"decision": "allow"}]
    assert result["decision"] == "continue"
    assert 'review_target="workspace_diff"' in result["reason"]
    state = _state(paths, conversation)
    assert state["turn_completed"] is False
    assert len(state["seen_dirty_fingerprints"]) == 2


@pytest.mark.parametrize(("inv_a", "inv_b"), [(None, None), (1, 2)])
def test_older_concurrent_pre_invocation_never_clobbers_committed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, inv_a, inv_b
) -> None:
    repo = tmp_path / "preinvoke-yield"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "preinvoke-yield"
    seed = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_session_start(seed) == {}
    turn_a: dict = {"conversationId": conversation, "workspaceRoot": str(repo),
                    "lastUserInput": "/bros-review A"}
    turn_b: dict = {"conversationId": conversation, "workspaceRoot": str(repo),
                    "lastUserInput": "/bros-orchestrate B"}
    if inv_a is not None:
        turn_a["invocationNum"] = inv_a
    if inv_b is not None:
        turn_b["invocationNum"] = inv_b
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        # The newer PreInvocation publishes first while the older one is scanning.
        if not fired[0]:
            fired[0] = True
            assert hooks_cmd.handle_pre_invocation(turn_b) == {}
            assert hooks_cmd.handle_post_tool(
                {**turn_b, "cwd": str(repo), "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}}}
            ) == {}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    state = _state(paths, conversation)
    assert state["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b["lastUserInput"])
    assert state["explicit_oh_bros"] is True
    assert len(state["core_files"]) == 1
    if inv_a is not None:
        assert state["max_invocation_num"] == 2


def test_first_turn_explicit_pre_invocation_snapshots_preexisting_dirty(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])
    repo = tmp_path / "first-turn-baseline"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    dirty_path = str(repo / "src" / "a.py")
    conversation = "first-turn-baseline"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo),
            "lastUserInput": "/bros-how explain this module"}

    # Explicit PreInvocation arrives BEFORE SessionStart on a brand-new session.
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    state = _state(paths, conversation)
    assert state["dirty_snapshotted"] is True
    assert state["preexisting_dirty"] == {
        hooks_cmd._normalize_root(dirty_path): hooks_cmd._content_fingerprint(dirty_path)
    }

    # A late SessionStart must neither re-snapshot nor whitelist anything new.
    hooks_cmd.handle_session_start(turn)
    after_start = _state(paths, conversation)
    assert after_start["preexisting_dirty"] == state["preexisting_dirty"]
    assert after_start["dirty_snapshotted"] is True

    # The preexisting dirty file is not a turn edit: `/bros-how` is not falsely blocked.
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}


def test_pre_invocation_retries_dirty_scan_once_after_textless_edit_race(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "baseline-retry"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "baseline-retry"
    first = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(first) == {}
    turn = {"conversationId": conversation, "workspaceRoot": str(repo),
            "lastUserInput": "/bros-orchestrate second turn"}
    raced_path = repo / "src" / "raced.py"
    real_discover = hooks_cmd._discover_dirty_core_files
    scans = [0]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        scans[0] += 1
        if scans[0] == 1:
            # A text-less PostToolUse edits a core file after the first scan snapshotted the tree.
            raced_path.write_text("raced = 1\n", encoding="utf-8")
            assert hooks_cmd.handle_post_tool(
                {
                    "conversationId": conversation,
                    "workspaceRoot": str(repo),
                    "cwd": str(repo),
                    "toolCall": {"name": "edit_file", "args": {"Path": str(raced_path)}},
                }
            ) == {}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert scans[0] == 2
    state = _state(paths, conversation)
    assert state["dirty_snapshotted"] is True
    assert hooks_cmd._normalize_root(str(raced_path)) in state["preexisting_dirty"]


# ─────────────────────────────────────────────────────────────────────────────
# Round 5 final edge-case regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_overlapping_stop_dirty_shell_edits_bump_edit_seq_and_block_clean_peer(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "overlap-edit-seq"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "overlap-edit-seq"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    in_nested = [False]
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            # Stop B runs while Stop A is out of lock and sees the shell-edited dirt.
            return real_discover(workspace_root, repo_top_out)
        if not fired[0]:
            fired[0] = True
            in_nested[0] = True
            try:
                nested.append(hooks_cmd.handle_stop(turn))
            finally:
                in_nested[0] = False
        # Stop A scanned the tree before the shell edits landed.
        return [], True

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    result = hooks_cmd.handle_stop(turn)
    assert [entry["decision"] for entry in nested] == ["continue"]
    assert result["decision"] == "continue"
    assert "concurrent direct core source edits" in result["reason"]
    state = _state(paths, conversation)
    assert state["turn_completed"] is False
    assert state["edit_seq"] >= 1


def test_textless_session_start_after_completed_turn_never_injects_roster(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    conversation = "textless-session-start-completed"
    turn = {"conversationId": conversation, "lastUserInput": EXPLICIT}
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True
    assert _state(paths, conversation)["roster_announced"] is False

    assert hooks_cmd.handle_session_start({"conversationId": conversation}) == {}
    after = _state(paths, conversation)
    assert after["turn_completed"] is True
    assert after["roster_announced"] is False


def test_session_start_never_reannounces_roster_after_announced(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    conversation = "session-start-reannounce"
    turn = {"conversationId": conversation, "lastUserInput": EXPLICIT}
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])
    first = hooks_cmd.handle_session_start(turn)
    assert "injectSteps" in first
    assert _state(paths, conversation)["roster_announced"] is True

    assert hooks_cmd.handle_session_start(turn) == {}
    assert _state(paths, conversation)["roster_announced"] is True


def test_pre_invocation_final_lock_honors_racing_stop_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = tmp_path / "pre-final-lock"
    workspace.mkdir()
    conversation = "pre-final-lock"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    for rel in ("src/a.py", "src/b.ts", "src/c.go"):
        assert hooks_cmd.handle_post_tool(
            {**turn, "cwd": str(workspace), "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}

    session_file = _session_file(paths, conversation)
    real_read_session = hooks_cmd._read_session
    reads = [0]

    def racing_read_session(path: Path) -> dict:
        reads[0] += 1
        state = real_read_session(path)
        if reads[0] == 2 and path == session_file:
            # A Stop marks the turn complete between the initial sync and the final lock.
            state["turn_completed"] = True
            state["completed_seq"] = hooks_cmd._int_field(state.get("completed_seq")) + 1
            hooks_cmd._write_session(path, state)
        return state

    monkeypatch.setattr(hooks_cmd, "_read_session", racing_read_session)
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    after = _state(paths, conversation)
    assert after["reminded_delegate"] is False
    assert after["turn_completed"] is True


def test_delayed_pre_tool_use_cannot_flip_normal_turn_back_to_explicit(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-pretool-turn"
    workspace.mkdir()
    conversation = "late-pretool-turn"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    turn_b = {**turn_a, "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    before = _state(paths, conversation)
    assert before["explicit_oh_bros"] is False

    result = hooks_cmd.handle_pre_tool(
        {
            **turn_a,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert result == {"decision": "ask"}
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is False
    assert after["explicit_turn_hash"] == before["explicit_turn_hash"]
    assert after["turn_seq"] == before["turn_seq"]


def test_exec_lookup_binds_omitted_workspace_root_to_persisted_session(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo_a = tmp_path / "exec-repo-a"
    repo_b = tmp_path / "exec-repo-b"
    repo_a.mkdir()
    repo_b.mkdir()
    task_b = _record_task(paths, project_root=repo_b, state="prepared")
    conversation = "exec-bound-workspace"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo_a), "lastUserInput": NORMAL}
    ) == {}

    payload = {
        "conversationId": conversation,
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_b}"}},
    }
    assert hooks_cmd.handle_pre_tool(payload) == {
        "decision": "allow",
        "reason": "Oh-Bros approved worker execution command.",
    }
    after = _state(paths, conversation)
    assert after["workspace_root"] == hooks_cmd._normalize_root(str(repo_a))
    assert after["explicit_oh_bros"] is False
    assert after["explicit_ever"] is False
    assert after["turn_completed"] is False

    # Control: a live task from the bound workspace still activates the session.
    task_a = _record_task(paths, project_root=repo_a, state="prepared")
    bound = "exec-bound-workspace-a"
    assert hooks_cmd.handle_session_start(
        {"conversationId": bound, "workspaceRoot": str(repo_a), "lastUserInput": NORMAL}
    ) == {}
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": bound,
            "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_a}"}},
        }
    )["decision"] == "allow"
    assert _state(paths, bound)["explicit_oh_bros"] is True
    assert task_a != task_b


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("    /bros-review", False),
        ("[Read /bros-review here][guide]", False),
        ("She wrote 'please don't use /bros-review here'.", False),
        ("Please run /bros-review.", True),
        ("Let's use /bros-orchestrate..., don't touch tests.", True),
        ("Don't forget /bros-review 'README.md'.", True),
        ("bros-how.md", False),
        ("bros-review.py", False),
    ],
)
def test_round5_explicit_command_detection_counterexamples(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


# ─────────────────────────────────────────────────────────────────────────────
# Round 6 final concurrency/activation regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_stale_clean_stop_continues_after_peer_reopened_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "stop-race-reopened"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "stop-race-reopened"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        # Stop A's out-of-lock scan sees the tree before any shell edit lands.
        clean_scan = real_discover(workspace_root, repo_top_out)
        # Stop C completes the still-clean turn while Stop A is paused out of lock.
        nested.append(hooks_cmd.handle_stop(turn))
        assert _state(paths, conversation)["completed_seq"] == 1
        # Shell edits then land; Stop B observes them and reopens the completed turn.
        (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
        (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
        nested.append(hooks_cmd.handle_stop(turn))
        return clean_scan

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    result = hooks_cmd.handle_stop(turn)
    assert [entry["decision"] for entry in nested] == ["allow", "continue"]
    # Stop A's clean scan predates the shell edits, but the reopened turn's edit fence must win
    # over the racing completion generation: never "allow" over un-reviewed shell dirt.
    assert result["decision"] == "continue"
    assert "concurrent direct core source edits" in result["reason"]
    state = _state(paths, conversation)
    assert state["completed_seq"] == 1
    assert state["edit_seq"] == 1
    assert state["turn_completed"] is False


def test_delayed_exec_with_old_turn_text_cannot_reactivate_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "late-exec-text"
    workspace.mkdir()
    conversation = "late-exec-text"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    turn_b = {**turn_a, "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    before = _state(paths, conversation)
    assert before["explicit_oh_bros"] is False
    task_id = _record_task(paths, project_root=workspace, state="prepared")

    # A delayed PreToolUse carries Turn A's text even though Turn A's task is still live.
    delayed = {
        **turn_a,
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(delayed) == {
        "decision": "allow",
        "reason": "Oh-Bros approved worker execution command.",
    }
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is False
    assert after["explicit_turn_hash"] == before["explicit_turn_hash"]
    assert after["turn_seq"] == before["turn_seq"]
    assert after["turn_completed"] == before["turn_completed"]

    # Turn B is still normal: a text-less direct-CLI PreToolUse must stay "ask", not "deny".
    direct = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert direct == {"decision": "ask"}


def test_session_start_final_lock_oserror_fails_closed(
    paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    conversation = "session-start-lock-fail"
    payload = {"conversationId": conversation, "lastUserInput": EXPLICIT}
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: [])
    real_lock = hooks_cmd._session_lock
    calls = [0]

    def flaky_lock(path: Path):
        calls[0] += 1
        if calls[0] >= 2:
            # The post-discovery re-lock fails; the roster must not fall through uncounted.
            raise OSError("simulated lock failure")
        return real_lock(path)

    monkeypatch.setattr(hooks_cmd, "_session_lock", flaky_lock)
    reply = hooks_cmd.handle_session_start(payload)
    assert calls[0] == 2
    assert reply == {}
    assert "[Oh-Bros Roster]" not in json.dumps(reply)
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is True
    assert state["roster_announced"] is False


@pytest.mark.parametrize(
    "text",
    [
        "[See [v2] for /bros-review here][guide]",
        "[See [v2] for /bros-review](guide.md)",
    ],
)
def test_explicit_command_rejects_nested_brackets_inside_markdown_links(text: str) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


# ─────────────────────────────────────────────────────────────────────────────
# Round 7: CAS-before-write, late SessionStart, indentation-aware turn hashes
# ─────────────────────────────────────────────────────────────────────────────


def test_overlapping_stop_same_one_line_fast_path_file_never_clears_peer_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "overlap-fast-path"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    conversation = "overlap-fast-path"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    in_nested = [False]
    fired = [False]
    peer_state: dict = {}

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            return real_discover(workspace_root, repo_top_out)
        # Stop A scans the same dirty one-line file, then a peer Stop completes the fast path.
        result = real_discover(workspace_root, repo_top_out)
        if not fired[0]:
            fired[0] = True
            in_nested[0] = True
            try:
                nested.append(hooks_cmd.handle_stop(turn))
            finally:
                in_nested[0] = False
            peer_state.update(_state(paths, conversation))
        return result

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    assert nested == [{"decision": "allow"}]
    assert peer_state["turn_completed"] is True and peer_state["edit_seq"] == 1
    # Stop A must return allow without reopening the turn or overwriting Stop B's write.
    after = _state(paths, conversation)
    assert after["turn_completed"] is True
    assert after["edit_seq"] == 1
    assert after["completed_seq"] == 1
    assert after["last_edit_at"] == peer_state["last_edit_at"]
    assert after["seen_dirty_fingerprints"] == peer_state["seen_dirty_fingerprints"]


def test_late_session_start_old_explicit_text_cannot_flip_normal_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace = tmp_path / "late-start-old-turn"
    workspace.mkdir()
    conversation = "late-start-old-turn"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": "/bros-review A"}
    turn_b = {**turn_a, "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    before = _state(paths, conversation)
    assert before["explicit_oh_bros"] is False
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: pytest.fail("stale SessionStart ran discovery"))

    assert hooks_cmd.handle_session_start(turn_a) == {}
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is False
    assert after["explicit_turn_hash"] == before["explicit_turn_hash"]
    assert after["turn_seq"] == before["turn_seq"]
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    ) == {"decision": "ask"}


def test_indented_explicit_text_after_canceled_turn_switches_normal(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "indented-after-cancel"
    workspace.mkdir()
    conversation = "indented-after-cancel"
    turn = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": "/bros-review"}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    first_hash = _state(paths, conversation)["explicit_turn_hash"]
    assert hooks_cmd.handle_stop({**turn, "terminationReason": "USER_CANCELED"}) == {"decision": "allow"}
    assert _state(paths, conversation)["explicit_oh_bros"] is True

    # A 4-space indented code block is a distinct (non-explicit) turn, not a duplicate command.
    indented = {**turn, "lastUserInput": "    /bros-review"}
    assert hooks_cmd.handle_pre_invocation(indented) == {}
    state = _state(paths, conversation)
    assert state["explicit_oh_bros"] is False
    assert state["explicit_turn_hash"] == hooks_cmd._turn_hash("    /bros-review")
    assert state["explicit_turn_hash"] != first_hash
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    ) == {"decision": "ask"}


# ─────────────────────────────────────────────────────────────────────────────
# Round 8: Phase-3 edit fence, indented blockquote fences, trailing whitespace hashes
# ─────────────────────────────────────────────────────────────────────────────


def test_overlapping_stop_second_core_file_never_allows_over_peer_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "overlap-second-core-file"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "overlap-second-core-file"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    in_nested = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            return real_discover(workspace_root, repo_top_out)
        in_nested[0] = True
        try:
            # Stop A runs while Stop B is paused out of lock: it sees only the one-line fast-path
            # edit, allows, and completes the turn (bumping edit_seq and turn_completed).
            nested.append(hooks_cmd.handle_stop(turn))
            # A second shell-edited core file lands before Stop B's scan, so Stop B's own tree
            # needs review (candidate_allow is None) even though state.edit_seq moved.
            (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
        finally:
            in_nested[0] = False
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    result = hooks_cmd.handle_stop(turn)
    assert nested == [{"decision": "allow"}]
    assert result["decision"] == "continue"
    assert "concurrent direct core source edits" in result["reason"]
    state = _state(paths, conversation)
    assert state["edit_seq"] == 1
    # Stop B must clear the peer's completion marker so a text-less Stop re-audits the dirt.
    assert state["turn_completed"] is False
    assert state["completed_seq"] == 1


def test_overlapping_stop_second_core_file_clears_completion_for_textless_retry(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "overlap-second-core-file-retry"
    _init_repo(repo, {"src/a.py": "a = 1\n", "src/b.py": "b = 1\n"})
    conversation = "overlap-second-core-file-retry"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")

    real_discover = hooks_cmd._discover_dirty_core_files
    nested: list[dict] = []
    in_nested = [False]
    peer_state: dict = {}

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            return real_discover(workspace_root, repo_top_out)
        in_nested[0] = True
        try:
            # Stop A sees the one-line fast-path edit, allows, and completes the turn.
            nested.append(hooks_cmd.handle_stop(turn))
            # A second shell-edited core file lands before Stop B's scan, so Stop B needs
            # review (candidate_allow is None) even though state.edit_seq moved.
            (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
            peer_state.update(_state(paths, conversation))
        finally:
            in_nested[0] = False
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    result = hooks_cmd.handle_stop(turn)
    assert nested == [{"decision": "allow"}]
    assert result["decision"] == "continue"
    assert "concurrent direct core source edits" in result["reason"]

    after_peer = _state(paths, conversation)
    # Stop B clears ONLY the completion marker; the peer's edit fence, last_edit_at, and
    # fingerprint bookkeeping must survive untouched.
    assert after_peer["turn_completed"] is False
    assert after_peer["edit_seq"] == peer_state["edit_seq"] == 1
    assert after_peer["completed_seq"] == 1
    assert after_peer["last_edit_at"] == peer_state["last_edit_at"]
    assert after_peer["seen_dirty_fingerprints"] == peer_state["seen_dirty_fingerprints"]

    # A subsequent text-less Stop must NOT short-circuit to allow on the peer's completion;
    # both dirty core files still need review, so it re-audits and returns continue.
    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", real_discover)
    retry = hooks_cmd.handle_stop({"conversationId": conversation, "workspaceRoot": str(repo)})
    assert retry["decision"] == "continue"
    assert "direct edits to core source files" in retry["reason"]
    state = _state(paths, conversation)
    assert state["turn_completed"] is False
    assert state["stop_review_blocks"] == 1


def test_explicit_command_rejects_indented_blockquote_fence() -> None:
    text = "  > ~~~text\n  > Example: /bros-review\n  > ~~~"
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # A deeper blockquote fence is code, not a close for the top-level fence.
        ("~~~markdown\n  > ~~~\n/bros-review\n~~~", False),
        # CRLF must not let the fence swallow a real command after it.
        ("  > ~~~text\r\n  > example\r\n  > ~~~\r\n\r\n/bros-review", True),
        # CRLF blockquote fence containing only code stays fully stripped.
        ("  > ~~~text\r\n  > /bros-review\r\n  > ~~~", False),
        # A non-quoted line ends the blockquote fence; the next line is a real command.
        ("  > ~~~text\n  > /bros-review\n\n/bros-review", True),
        # An inline triple-backtick span is not a fenced code block.
        ("```/bros-review```", False),
        # CRLF plus a longer closing fence: code is stripped, the trailing command remains.
        ("~~~text\r\n/bros-review\r\n~~~~\r\n/bros-review", True),
    ],
)
def test_strip_fenced_code_blocks_commonmark_regressions(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


class _SliceCountingStr(str):
    """Count item accesses so the cursor-based no-intermediate-slicing contract is observable."""

    slices = 0

    def __getitem__(self, key: int | slice) -> str:
        type(self).slices += 1
        return super().__getitem__(key)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # List-item fences strip their whole body, including command-looking lines.
        ("- ~~~text\n  /bros-review\n  ~~~", False),
        # A closed list-item fence must not swallow a real command after it.
        ("- ~~~text\n  example\n  ~~~\n\n/bros-review", True),
        # Ordered-list markers contribute their visual width to the fence's content indent.
        ("1. ```python\n   /bros-orchestrate\n   ```", False),
        ("1. ```python\n   x = 1\n   ```\n\n/bros-orchestrate", True),
        # An unclosed list-item fence closes when an unindented line leaves the list item.
        ("- ~~~text\n  example\n\n/bros-review", True),
        # A blockquote nested inside a list item tracks both depth and content indent.
        ("> - ~~~text\n>   /bros-review\n>   ~~~", False),
    ],
)
def test_strip_fenced_code_blocks_commonmark_list_items(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # Finding 1: list(2) -> quote order must survive; a flat (depth, indent) model exits early.
        ("- > ~~~text\n  > /bros-review\n  > ~~~", False),
        # Finding 2: a fence opener on line 2 of a list item must keep the list's 2-column content
        # offset, so a 5-space closing fence (2 list + 3 fence) still closes it.
        ("- item\n  ~~~text\n     ~~~\n\n/bros-review", True),
        # The whole fence body stays code, including the command-looking middle line.
        ("- item\n  ~~~text\n  /bros-review\n     ~~~", False),
        # 2-column list content + 4 more columns is an indented code block inside that list item.
        ("- item\n      /bros-review", False),
    ],
)
def test_strip_fenced_code_blocks_container_stack_regressions(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # All nested list containers stay open across a blank line, so the fence stays open
        # and the command-looking body is still code.
        ("- - ~~~text\n    \n    /bros-review\n    ~~~", False),
        # 3 spaces after the marker put the list content indent at marker + 3; the next line is
        # indented only 2 columns, leaves the item, closes the fence, and is a real command.
        ("-   ~~~text\n  /bros-review", True),
        # 5 spaces after the marker mean content indent marker + 1; the remaining 4 columns are
        # an indented code block inside the list item, not a command.
        ("-     /bros-review", False),
    ],
)
def test_strip_fenced_code_blocks_nested_list_blank_line_and_marker_columns(
    text: str, expected: bool
) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


def test_deep_blockquote_prefixes_are_linear_and_indented_code_regex_is_gone() -> None:
    # The backtracking `_INDENTED_CODE_RE` must be removed entirely; indented code is now a
    # cursor check inside `_strip_fenced_code_blocks`.
    assert not hasattr(hooks_cmd, "_INDENTED_CODE_RE")

    deep_command = "> " * 2000 + "/bros-review"
    deep_indented = "> " * 2000 + "    /bros-review"
    started = time.perf_counter()
    assert hooks_cmd._has_explicit_oh_bros_command(deep_command) is True
    assert hooks_cmd._has_explicit_oh_bros_command(deep_indented) is False
    elapsed = time.perf_counter() - started
    assert elapsed < 0.2, f"deep blockquote filtering took {elapsed:.3f}s"


def test_strip_blockquote_prefix_deep_commonmark_nesting_is_linear() -> None:
    line = ">" * 2000 + " /bros-review"
    assert hooks_cmd._strip_blockquote_prefix(line) == (2000, "/bros-review")
    assert hooks_cmd._has_explicit_oh_bros_command(line) is True

    counted = _SliceCountingStr(line)
    _SliceCountingStr.slices = 0
    assert hooks_cmd._strip_blockquote_prefix(counted) == (2000, "/bros-review")
    # One slice may be taken at return; a slice per marker would be quadratic.
    assert _SliceCountingStr.slices == 1


def test_strip_fenced_code_blocks_deep_lists_blockquotes_and_blank_lines_are_linear() -> None:
    # d = 2000 nested list containers + b = 2000 blank lines: a blank line keeps every open
    # list item open, so walking them one by one is Theta(d * b). It must jump in O(1).
    list_text = (
        "- " * 2000 + "~~~text\n"
        + "\n" * 2000
        + "  " * 2000 + "/bros-review\n"
        + "  " * 2000 + "~~~"
    )
    # Same blank-line pressure with a nested `> ` wall after the lists; the command-looking
    # line is inside a later unterminated fence and must stay hidden.
    blockquote_text = (
        "- " * 2000 + "> " * 2000 + "~~~text\n"
        + "\n" * 2000
        + "  " * 2000 + "~~~\n"
        + "  " * 2000 + "/bros-review\n"
        + "  " * 2000 + "~~~"
    )
    started = time.perf_counter()
    assert hooks_cmd._strip_fenced_code_blocks(list_text) == ""
    # The blockquote ends at the first blank line, so that fence closes and the remaining
    # blank lines survive as empty lines; the later fence still hides the command.
    assert hooks_cmd._strip_fenced_code_blocks(blockquote_text).strip() == ""
    assert hooks_cmd._has_explicit_oh_bros_command(list_text) is False
    assert hooks_cmd._has_explicit_oh_bros_command(blockquote_text) is False
    elapsed = time.perf_counter() - started
    assert elapsed < 0.2, f"deep blank-line filtering took {elapsed:.3f}s"


def test_inline_block_scanner_preserves_linear_blank_line_behavior() -> None:
    started = time.perf_counter()
    for prefix in ("", "> "):
        text = (
            prefix + "- " * 2000 + "typo `open\n"
            + (prefix + "\n") * 2000
            + prefix + "  " * 2000 + "/bros-review `arg`"
        )
        assert hooks_cmd._has_explicit_oh_bros_command(text)
    elapsed = time.perf_counter() - started
    assert elapsed < 0.2, f"inline block filtering took {elapsed:.3f}s"


def test_turn_hash_ignores_trailing_whitespace_but_preserves_indentation() -> None:
    base = hooks_cmd._turn_hash("/bros-review")
    assert hooks_cmd._turn_hash("/bros-review ") == base
    assert hooks_cmd._turn_hash("/bros-review\t\r\n") == base
    assert hooks_cmd._turn_hash("    /bros-review") != base


def _exec_call(conversation: str, workspace: Path, task_id: str) -> dict:
    return {"conversationId": conversation, "cwd": str(workspace), "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}}}


def test_textless_dispatch_activation_survives_natural_language_stop(paths, tmp_path) -> None:
    repo = tmp_path / "dispatch-unbound"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation, natural = "dispatch-unbound", "please orchestrate this with oh-bros"
    task_id = _record_task(paths, project_root=repo, state="prepared")
    prompt = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": natural}
    assert hooks_cmd.handle_pre_invocation(prompt) == {} and not _session_file(paths, conversation).exists()
    assert hooks_cmd.handle_pre_tool(_exec_call(conversation, repo, task_id))["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["explicit_turn_hash"] is None
    assert activated["dispatch_activated"] is True and len(activated["core_files"]) == 0
    for rel in ("src/a.py", "src/b.py"):
        assert hooks_cmd.handle_post_tool(
            {**prompt, "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    assert len(_state(paths, conversation)["core_files"]) == 2
    assert hooks_cmd.handle_stop(prompt)["decision"] == "continue"
    bound = _state(paths, conversation)
    assert bound["explicit_oh_bros"] is True and bound["explicit_turn_hash"] == hooks_cmd._turn_hash(natural)
    assert bound["dispatch_activated"] is False and len(bound["core_files"]) == 2
    assert hooks_cmd.handle_pre_invocation({**prompt, "lastUserInput": NORMAL}) == {} and _state(paths, conversation)["explicit_oh_bros"] is False


def test_pre_invocation_step_two_binds_unbound_dispatch_and_keeps_cli_deny(paths, tmp_path) -> None:
    workspace = tmp_path / "dispatch-step-two"
    workspace.mkdir()
    conversation, natural = "dispatch-step-two", "please orchestrate this follow-up"
    task_id = _record_task(paths, project_root=workspace, state="prepared")
    step_two = {"conversationId": conversation, "workspaceRoot": str(workspace), "invocationNum": 2, "lastUserInput": natural}
    assert hooks_cmd.handle_pre_invocation(step_two) == {} and not _session_file(paths, conversation).exists()
    assert hooks_cmd.handle_pre_tool(_exec_call(conversation, workspace, task_id))["decision"] == "allow"
    assert _state(paths, conversation)["dispatch_activated"] is True and hooks_cmd.handle_pre_invocation(step_two) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_oh_bros"] is True and bound["dispatch_activated"] is False and bound["explicit_turn_hash"] == hooks_cmd._turn_hash(natural)
    denied = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert denied["decision"] == "deny"


def test_late_natural_language_activation_baselines_prior_turn_shell_edits(paths, tmp_path) -> None:
    repo = tmp_path / "late-activation"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "late-activation"
    turn1 = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(turn1) == {}
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    assert hooks_cmd.handle_stop(turn1) == {"decision": "allow"}
    turn2 = {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": "please orchestrate this follow-up with a managed worker"}
    assert hooks_cmd.handle_pre_invocation(turn2) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    assert hooks_cmd.handle_pre_tool(_exec_call(conversation, repo, task_id))["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and len(activated["preexisting_dirty"]) == 2 and activated["dirty_snapshotted"] is True
    assert hooks_cmd.handle_stop(turn2) == {"decision": "allow"}
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
    blocked = hooks_cmd.handle_stop(turn2)
    assert blocked["decision"] == "continue" and 'review_target="workspace_diff"' in blocked["reason"]


def test_repeated_exec_never_wipes_already_tracked_explicit_edits(paths, tmp_path) -> None:
    workspace = tmp_path / "repeat-exec"
    workspace.mkdir()
    turn = {"conversationId": "repeat-exec", "workspaceRoot": str(workspace), "lastUserInput": EXPLICIT}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    for rel in ("src/a.py", "src/b.py"):
        assert hooks_cmd.handle_post_tool(
            {**turn, "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    before = _state(paths, "repeat-exec")
    assert len(before["core_files"]) == 2
    task_id = _record_task(paths, project_root=workspace, state="prepared")
    assert hooks_cmd.handle_pre_tool(_exec_call("repeat-exec", workspace, task_id))["decision"] == "allow"
    after = _state(paths, "repeat-exec")
    assert after["explicit_oh_bros"] is True and after["core_files"] == before["core_files"]
    assert after["explicit_turn_hash"] == before["explicit_turn_hash"] and after["last_edit_at"] == before["last_edit_at"]


@pytest.mark.parametrize(
    "text",
    [
        "[" * 5000 + "a" * 5000,
        "[a " + "[b] " * 4000,
        "“" * 5000 + "a" * 5000,
        "‘" * 5000 + "a" * 5000,
        " 'a" * 5000,
        "".join("`" * (index + 1) + "x" for index in range(100)),
    ],
)
def test_explicit_command_detection_is_linear_on_unclosed_delimiters(text: str) -> None:
    started = time.perf_counter()
    assert hooks_cmd._has_explicit_oh_bros_command(text) is False
    elapsed = time.perf_counter() - started
    assert elapsed < 0.2, f"linear delimiter filtering took {elapsed:.3f}s"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("The manual says ‘don’t run /bros-review here’.", False),
        ("The manual says ‘it’s /bros-review’.", False),
        ("Let’s run /bros-review", True),
        ("‘users’ /bros-review", True),
    ],
)
def test_curly_single_quote_contractions_are_interior(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("The changelog says 'v2's notes mention /bros-review here'.", False),
        ("The changelog says ‘v2’s notes mention /bros-review here’.", False),
        ("Read '1990's /bros-review' first.", False),
        ("Use 'unclosed /bros-orchestrate 'bar'", True),
        ("v2's /bros-orchestrate 'README.md'", True),
    ],
)
def test_quoted_alphanumeric_possessives_are_stripped_without_swallowing_commands(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("See https://docs.example/#/bros-review", False),
        ("See https://docs.example/?cmd=/bros-review", False),
        ("See https://docs.example/?a=1&bros-review", False),
        ("# /bros-review", True),
        ("请用/bros-review", True),
    ],
)
def test_bare_url_fragment_and_query_tokens_are_not_explicit_commands(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("`` `a` `` /bros-review", True),
        ("`` `a `` ` /bros-review", True),
        ("`` `/bros-review` ``", False),
        ("Check 'oops /bros-review 'ok'", True),
        ("Check 'foo 'bar /bros-review'", False),
    ],
)
def test_explicit_command_code_span_and_quote_barrier_regressions(text: str, expected: bool) -> None:
    assert hooks_cmd._has_explicit_oh_bros_command(text) is expected


# ─────────────────────────────────────────────────────────────────────────────
# Round 6 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_dispatch_explicit_text_on_unbound_session_persists_activation(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "unbound-dispatch"
    workspace.mkdir()
    conversation = "unbound-dispatch"
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(workspace)}) == {}
    assert _state(paths, conversation)["explicit_turn_hash"] is None

    task_id = _record_task(paths, project_root=workspace, state="prepared")
    dispatch_text = "/bros-review this diff"
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": dispatch_text,
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    # The sync during Phase 3 must be persisted, not silently discarded after it set the flag.
    assert activated["explicit_oh_bros"] is True
    assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(dispatch_text)
    assert activated["turn_completed"] is False

    textless = {"conversationId": conversation,
                "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    assert hooks_cmd.handle_pre_tool(textless)["decision"] == "deny"


def test_paused_dispatch_activates_turn_bound_normally_during_scan(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-paused"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-paused"
    natural = "please orchestrate this follow-up with oh-bros"
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "lastUserInput": natural,
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # PreInvocation for the same prompt arrives while the dispatch baseline scan runs and
            # binds B as a normal (non-explicit) turn, bumping turn_seq.
            assert hooks_cmd.handle_pre_invocation(
                {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": natural}
            ) == {}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    state = _state(paths, conversation)
    assert state["turn_seq"] == 1
    assert state["explicit_turn_hash"] == hooks_cmd._turn_hash(natural)
    assert state["explicit_oh_bros"] is True
    assert state["turn_completed"] is False


def test_paused_duplicate_dispatch_cannot_reopen_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-duplicate"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-duplicate"
    bound = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(bound) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    real_discover = hooks_cmd._discover_dirty_core_files
    in_nested = [False]
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0]:
            return real_discover(workspace_root, repo_top_out)
        result = real_discover(workspace_root, repo_top_out)
        if not fired[0]:
            fired[0] = True
            in_nested[0] = True
            try:
                # D1 passes Phase 1 and activates the normal bound turn B, then a clean Stop
                # completes B and bumps completed_seq before D2 resumes Phase 3.
                assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
                with closing(sqlite3.connect(paths.db_path)) as conn, conn:
                    conn.execute("UPDATE tasks SET state = 'succeeded' WHERE task_id = ?", (task_id,))
                assert hooks_cmd.handle_stop(bound) == {"decision": "allow"}
            finally:
                in_nested[0] = False
        return result

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    after = _state(paths, conversation)
    assert after["turn_completed"] is True
    assert after["completed_seq"] == 1
    assert after["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert after["explicit_oh_bros"] is True

    # D2 must not have archived B and reopened an unbound dispatch turn.
    follow_up = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "normal prompt C"}
    assert hooks_cmd.handle_pre_invocation(follow_up) == {}
    final = _state(paths, conversation)
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash("normal prompt C")
    assert final["explicit_oh_bros"] is False


@pytest.mark.parametrize(
    ("seq_key", "max_key", "max_turn_key"),
    [
        ("stepIdx", "max_step_idx", "max_step_turn_seq"),
        ("invocationNum", "max_invocation_num", "max_invocation_turn_seq"),
    ],
)
@pytest.mark.parametrize("mid_scan", ["sibling", "new_turn", "stop"])
def test_paused_dispatch_keeps_activation_across_same_turn_counter_advance(
    paths: OhBrosPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    seq_key: str,
    max_key: str,
    max_turn_key: str,
    mid_scan: str,
) -> None:
    repo = tmp_path / f"dispatch-counter-{seq_key}-{mid_scan}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"dispatch-counter-{seq_key}-{mid_scan}".lower()
    # A normal still-open turn owns turn_seq=1 and both seq=1 counters.
    assert hooks_cmd.handle_session_start(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": NORMAL,
            "stepIdx": 1,
            "invocationNum": 1,
        }
    ) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
        seq_key: 2,
    }
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            if mid_scan == "sibling":
                # Text-less sibling in the SAME still-open turn advances the counter to 3.
                raced = hooks_cmd.handle_pre_tool(
                    {
                        "conversationId": conversation,
                        "workspaceRoot": str(repo),
                        seq_key: 3,
                        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
                    }
                )
                assert raced["decision"] == "ask"
            elif mid_scan == "new_turn":
                assert hooks_cmd.handle_pre_invocation(
                    {
                        "conversationId": conversation,
                        "workspaceRoot": str(repo),
                        "lastUserInput": "a different normal prompt",
                    }
                ) == {}
            else:
                assert hooks_cmd.handle_stop(
                    {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
                ) == {"decision": "allow"}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    state = _state(paths, conversation)
    if mid_scan == "sibling":
        # The paused dispatch still activates; the higher same-turn counter is never regressed.
        assert state["explicit_oh_bros"] is True
        assert state["turn_completed"] is False
        assert state["turn_seq"] == 1
        assert state[max_key] == 3
        assert state[max_turn_key] == 1
        denied = hooks_cmd.handle_pre_tool(
            {
                "conversationId": conversation,
                "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
            }
        )
        assert denied["decision"] == "deny"
    else:
        # A different turn or a Stop completion mid-scan still makes the dispatch lose.
        assert state["explicit_oh_bros"] is False
        assert state["turn_completed"] is (mid_scan == "stop")
        assert state["turn_seq"] == (2 if mid_scan == "new_turn" else 1)


def test_replayed_pre_invocation_cannot_steal_textless_dispatch_binding(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "dispatch-replay"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "dispatch-replay"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_a_text, "invocationNum": 5}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["max_invocation_num"] == 5
    assert finished["turn_completed"] is True

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_turn_hash"] is None
    assert activated["dispatch_activated"] is True
    assert activated["turn_completed"] is False

    assert hooks_cmd.handle_post_tool(
        {**dispatch, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}}
    ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 1
    assert tracked["edit_seq"] == 1

    # The host replays the archived finished turn with its old invocation number. It must not
    # bind A or clear the pending dispatch binding.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    replayed = _state(paths, conversation)
    assert replayed["explicit_turn_hash"] is None
    assert replayed["dispatch_activated"] is True
    assert replayed["core_files"] == tracked["core_files"]

    # The real natural-language prompt B then binds the dispatch turn and keeps it explicit.
    natural = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_pre_invocation(natural) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_oh_bros"] is True
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["dispatch_activated"] is False
    assert bound["core_files"] == tracked["core_files"]
    assert bound["edit_seq"] == tracked["edit_seq"]


@pytest.mark.parametrize(
    ("seq_key", "max_key", "max_turn_key"),
    [
        ("invocationNum", "max_invocation_num", "max_invocation_turn_seq"),
        ("stepIdx", "max_step_idx", "max_step_turn_seq"),
    ],
)
def test_same_turn_pre_invocation_binds_its_own_dispatch_activation(
    paths: OhBrosPaths,
    tmp_path: Path,
    seq_key: str,
    max_key: str,
    max_turn_key: str,
) -> None:
    """The dispatch turn's FIRST prompt delivery shares its seq: it must bind, not replay."""
    repo = tmp_path / f"dispatch-same-turn-{seq_key}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"dispatch-same-turn-{seq_key}".lower()
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_a_text, seq_key: 4}
    turn_a_hash = hooks_cmd._turn_hash(turn_a_text)
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["turn_seq"] == 1 and finished["turn_completed"] is True
    assert finished[max_key] == 4 and finished[max_turn_key] == 1
    assert finished["explicit_turn_hash"] == turn_a_hash

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id), seq_key: 5}
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2
    assert activated["explicit_turn_hash"] is None
    assert activated["dispatch_activated"] is True
    assert activated[max_key] == 5 and activated[max_turn_key] == 2
    assert turn_a_hash in activated["recent_turn_hashes"]

    # The host now delivers THIS dispatch turn's prompt at the exact same sequence number.
    # That is its first prompt delivery, never a replay of the archived Turn A.
    assert hooks_cmd.handle_pre_invocation({**turn_a, seq_key: 5}) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_turn_hash"] == turn_a_hash
    assert bound["dispatch_activated"] is False
    assert bound["explicit_oh_bros"] is True
    assert bound["turn_seq"] == 2
    assert turn_a_hash not in bound["recent_turn_hashes"]
    assert bound["prev_turn_hash"] is None

    # Follow-up tool events carrying Turn A belong to the now-bound turn: they are tracked.
    assert hooks_cmd.handle_post_tool(
        {**turn_a, seq_key: 5, "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}}
    ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 1 and tracked["edit_seq"] == 1

    # Turn 2 is cancelled WITHOUT a Stop. The next normal prompt opens a fresh normal turn, so a
    # text-less direct CLI must degrade back to `ask` instead of staying denied.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, seq_key: 6}
    ) == {}
    normal = _state(paths, conversation)
    assert normal["turn_seq"] == 3
    assert normal["explicit_oh_bros"] is False
    assert normal["dispatch_activated"] is False
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    ) == {"decision": "ask"}


def test_racing_same_turn_pre_invocation_binds_paused_dispatch_activation(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A PreInvocation paused mid-scan must bind the dispatch race it lost on equal seq."""
    repo = tmp_path / "dispatch-same-turn-race"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-same-turn-race"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_a_text, "invocationNum": 4}
    turn_a_hash = hooks_cmd._turn_hash(turn_a_text)
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id), "invocationNum": 5}
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # The live text-less dispatch opens turn_seq=2 while the prompt's scan is paused.
            assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
            activated = _state(paths, conversation)
            assert activated["turn_seq"] == 2 and activated["dispatch_activated"] is True
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    # The resumed PreInvocation reaches the raced branch on an equal invocationNum; it is the
    # dispatch turn's own prompt delivery and must bind there instead of being dropped as stale.
    assert hooks_cmd.handle_pre_invocation({**turn_a, "invocationNum": 5}) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_turn_hash"] == turn_a_hash
    assert bound["dispatch_activated"] is False
    assert bound["turn_seq"] == 2
    assert turn_a_hash not in bound["recent_turn_hashes"]
    assert bound["prev_turn_hash"] is None

    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 6}
    ) == {}
    normal = _state(paths, conversation)
    assert normal["turn_seq"] == 3
    assert normal["explicit_oh_bros"] is False
    assert normal["dispatch_activated"] is False
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    ) == {"decision": "ask"}


def test_racing_newer_pre_invocation_never_absorbs_post_activation_edits(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "preinvoke-baseline-race"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "preinvoke-baseline-race"
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    ) == {}
    later_text = "/bros-review overlapping new turn"
    inv10 = {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": later_text, "invocationNum": 10}
    inv11 = {**inv10, "invocationNum": 11}
    real_discover = hooks_cmd._discover_dirty_core_files
    in_nested = [False]
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0] or in_nested[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        in_nested[0] = True
        try:
            # inv=10 scans the clean tree first and commits `{}` as the new turn's baseline.
            assert hooks_cmd.handle_pre_invocation(inv10) == {}
        finally:
            in_nested[0] = False
        # Shell edits land after inv=10's clean baseline and before inv=11's scan finishes.
        (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
        (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(inv11) == {}
    state = _state(paths, conversation)
    assert state["preexisting_dirty"] == {}
    assert state["explicit_turn_hash"] == hooks_cmd._turn_hash(later_text)
    assert state["max_invocation_num"] == 11

    # Both post-activation shell edits are genuinely dirty: Stop must still demand a review.
    blocked = hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": later_text}
    )
    assert blocked["decision"] == "continue"
    assert 'review_target="workspace_diff"' in blocked["reason"]


def test_paused_explicit_pre_invocation_never_absorbs_dispatch_activation_edits(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "paused-explicit-baseline"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "paused-explicit-baseline"
    explicit_text = "/bros-orchestrate after the dispatch activated"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": explicit_text}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # A text-less dispatch activates the brand-new session while the explicit
            # PreInvocation's out-of-lock baseline scan is paused.
            assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
            activated = _state(paths, conversation)
            assert activated["explicit_oh_bros"] is True
            assert activated["dispatch_activated"] is True
            assert activated["preexisting_dirty"] == {}
            assert activated["turn_seq"] == 0
            # Shell edits land after activation: they belong to the active turn, not the baseline.
            (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
            (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    resumed = _state(paths, conversation)
    # Binding the dispatch turn does not bump `turn_seq`, so the paused scan must not publish
    # the post-activation shell edits as `preexisting_dirty`.
    assert resumed["preexisting_dirty"] == {}
    assert resumed["dispatch_activated"] is False
    assert resumed["explicit_turn_hash"] == hooks_cmd._turn_hash(explicit_text)

    # Those edits are genuinely dirty: Stop must still demand a review.
    blocked = hooks_cmd.handle_stop(turn)
    assert blocked["decision"] == "continue"
    assert 'review_target="workspace_diff"' in blocked["reason"]


def test_replayed_equal_invocation_cannot_switch_back_from_post_tool_bound_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "replay-equal-invocation"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "replay-equal-invocation"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_a_text, "invocationNum": 5}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["max_invocation_num"] == 5 and finished["turn_completed"] is True

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["dispatch_activated"] is True and activated["explicit_turn_hash"] is None

    turn_b_text = "please orchestrate turn B with oh-bros"
    # A late non-switching prompt delivery after an earlier turn must carry a sequence number to
    # prove it belongs to this unbound dispatch; only PreInvocation may bind it sequence-less.
    assert hooks_cmd.handle_post_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            "stepIdx": 1,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
        }
    ) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert len(bound["core_files"]) == 1 and bound["explicit_oh_bros"] is True

    # The host replays finished Turn A at the same invocationNum=5. It must be rejected before
    # scanning or mutating state: Turn B keeps its binding and its tracked edit.
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    replayed = _state(paths, conversation)
    assert replayed["explicit_turn_hash"] == bound["explicit_turn_hash"]
    assert replayed["turn_seq"] == bound["turn_seq"]
    assert replayed["core_files"] == bound["core_files"]
    assert replayed["max_invocation_num"] == bound["max_invocation_num"]

    denied = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert denied["decision"] == "deny"


def test_exec_allowlist_requires_literal_oh_bros_executable_basename(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "spoofed-exec"
    workspace.mkdir()
    created = _record_task(paths, project_root=workspace, state="prepared")
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET task_id = 't-0123456789' WHERE task_id = ?", (created,))
    payload = {"conversationId": "spoofed-exec", "cwd": str(workspace), "lastUserInput": "run the queued agent"}
    spoofed = r'& ".\fake-oh-bros.exe" exec t-0123456789'
    assert hooks_cmd._ALLOWED_EXEC_RE.match(spoofed) is None
    spoofed_result = hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": spoofed}}}
    )
    assert spoofed_result == {"decision": "ask"}
    assert not _session_file(paths, "spoofed-exec").exists()

    for command in (
        r'& ".\oh-bros.exe" exec t-0123456789',
        r'"C:\bin\oh-bros.exe" exec t-0123456789',
    ):
        assert hooks_cmd._ALLOWED_EXEC_RE.match(command) is not None
        result = hooks_cmd.handle_pre_tool(
            {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": command}}}
        )
        assert result["decision"] == "allow"
    assert _state(paths, "spoofed-exec")["explicit_oh_bros"] is True


def test_exec_activation_fails_closed_on_session_read_race_and_workspace_mismatch(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo_a = tmp_path / "exec-race-repo-a"
    repo_b = tmp_path / "exec-race-repo-b"
    repo_a.mkdir()
    repo_b.mkdir()
    task_b = _record_task(paths, project_root=repo_b, state="prepared")
    conversation = "exec-read-race"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo_a), "lastUserInput": NORMAL}
    ) == {}
    before = _state(paths, conversation)
    assert before["explicit_oh_bros"] is False
    session_file = _session_file(paths, conversation)
    command = {
        "conversationId": conversation,
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_b}"}},
    }
    real_read_text = Path.read_text
    fired = [False]
    def flaky_read_text(self: Path, *args, **kwargs):
        if not fired[0] and self == session_file:
            fired[0] = True
            raise OSError("transient session read failure")
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", flaky_read_text)
    assert hooks_cmd.handle_pre_tool(command) == {
        "decision": "allow",
        "reason": "Oh-Bros approved worker execution command.",
    }
    assert fired[0] is True
    # A read failure must never degrade into a workspace-less lookup that activates repo B.
    assert _state(paths, conversation) == before
    # Even if the ledger lookup reports repo B, the lock-time session read still sees repo A:
    # the expected task workspace must fence the activation instead of trusting the lookup.
    monkeypatch.setattr(
        hooks_cmd,
        "_live_ledger_task_workspace",
        lambda *args, **kwargs: (True, hooks_cmd._normalize_root(str(repo_b))),
    )
    assert hooks_cmd.handle_pre_tool(command)["decision"] == "allow"
    assert _state(paths, conversation) == before


def test_paused_initial_pre_invocation_never_reopens_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "paused-initial-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "paused-initial-turn"
    prompt_a = "/bros-orchestrate finish during the baseline scan"
    turn = {"conversationId": conversation, "workspaceRoot": str(repo),
            "lastUserInput": prompt_a, "invocationNum": 5}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    bind = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "lastUserInput": prompt_a,
        "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}},
    }
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # A text-less dispatch activates the brand-new session while the initial explicit
            # PreInvocation is paused at its out-of-lock dirty scan.
            assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
            activated = _state(paths, conversation)
            assert activated["explicit_oh_bros"] is True and activated["turn_completed"] is False
            assert activated["dispatch_activated"] is True and activated["turn_seq"] == 0
            # The host delivers prompt A and the tool event binds it to the dispatch turn.
            assert hooks_cmd.handle_post_tool(bind) == {}
            bound = _state(paths, conversation)
            assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt_a)
            assert bound["edit_seq"] == 0 and bound["turn_seq"] == 0
            with closing(sqlite3.connect(paths.db_path)) as conn, conn:
                conn.execute("UPDATE tasks SET state = 'succeeded' WHERE task_id = ?", (task_id,))
            # A clean Stop completes A and bumps `completed_seq` before the paused scan resumes.
            assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
            completed = _state(paths, conversation)
            assert completed["turn_completed"] is True and completed["completed_seq"] == 1
        return real_discover(workspace_root, repo_top_out)
    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    after = _state(paths, conversation)
    # The resumed scan must not consume the completion or reopen A as a new turn.
    assert after["turn_completed"] is True
    assert after["completed_seq"] == 1
    assert after["turn_seq"] == 0
    assert after["edit_seq"] == 0
    # The nested Stop (same bound turn) records its invocation bound to the still-open turn 0;
    # the resumed PreInvocation must not have opened a new turn or consumed the completion.
    assert after["max_invocation_num"] == 5
    assert after["max_invocation_turn_seq"] == after["turn_seq"] == 0
    assert after["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt_a)

    follow_up = {
        "conversationId": conversation,
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    assert hooks_cmd.handle_pre_tool(follow_up) == {"decision": "ask"}


def test_exec_allowlist_rejects_unicode_casefolded_executable(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "unicode-exec"
    workspace.mkdir()
    created = _record_task(paths, project_root=workspace, state="prepared")
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET task_id = 't-0123456789' WHERE task_id = ?", (created,))
    payload = {"conversationId": "unicode-exec", "cwd": str(workspace), "lastUserInput": "run the queued agent"}
    spoofed = "oh-bro\u017f.exe exec t-0123456789"
    assert hooks_cmd._ALLOWED_EXEC_RE.match(spoofed) is None
    assert hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": spoofed}}}
    ) == {"decision": "ask"}
    assert not _session_file(paths, "unicode-exec").exists()
    legit = "OH-BROS.EXE exec t-0123456789"
    assert hooks_cmd._ALLOWED_EXEC_RE.match(legit) is not None
    assert hooks_cmd.handle_pre_tool(
        {**payload, "toolCall": {"name": "run_command", "args": {"CommandLine": legit}}}
    )["decision"] == "allow"
    assert _state(paths, "unicode-exec")["explicit_oh_bros"] is True


def test_paused_new_explicit_turn_survives_older_turn_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "paused-new-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "paused-new-turn"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_a_text, "invocationNum": 4}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    active = _state(paths, conversation)
    assert active["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
    assert active["turn_completed"] is False

    turn_b_text = "/bros-review a distinct turn B"
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_b_text, "invocationNum": 5}
    real_discover = hooks_cmd._discover_dirty_core_files
    in_nested = [False]
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if in_nested[0] or fired[0]:
            return real_discover(workspace_root, repo_top_out)
        result = real_discover(workspace_root, repo_top_out)
        fired[0] = True
        in_nested[0] = True
        try:
            # Turn A's clean Stop completes A while Turn B's baseline scan is paused.
            assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
            completed = _state(paths, conversation)
            assert completed["turn_completed"] is True and completed["completed_seq"] == 1
        finally:
            in_nested[0] = False
        return result

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    opened = _state(paths, conversation)
    assert opened["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert opened["explicit_oh_bros"] is True
    assert opened["turn_completed"] is False
    assert opened["max_invocation_num"] == 5

    denied = hooks_cmd.handle_pre_tool(
        {**turn_b, "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert denied["decision"] == "deny"


def test_delayed_archived_turn_after_textless_dispatch_completion_stays_inert(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "archived-after-dispatch"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "archived-after-dispatch"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_a_text}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_turn_hash"] is None
    assert activated["dispatch_activated"] is True
    assert hooks_cmd._turn_hash(turn_a_text) in activated["recent_turn_hashes"]

    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET state = 'succeeded' WHERE task_id = ?", (task_id,))
    textless_stop = {"conversationId": conversation, "workspaceRoot": str(repo)}
    assert hooks_cmd.handle_stop(textless_stop) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True
    assert completed["dispatch_activated"] is False
    assert completed["explicit_turn_hash"] is None

    delayed = {**turn_a, "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    # Finding 2a: the archived hash is rejected even though dispatch_activated is now False.
    assert hooks_cmd.handle_pre_tool(delayed) == {"decision": "ask"}
    after_delayed = _state(paths, conversation)
    assert after_delayed["turn_completed"] is True
    assert after_delayed["explicit_turn_hash"] is None

    # Finding 2b: even after the hash ages out of history, a non-switching late event
    # must never reopen the completed turn.
    session_file = _session_file(paths, conversation)
    aged = json.loads(session_file.read_text(encoding="utf-8"))
    aged["recent_turn_hashes"] = []
    aged["prev_turn_hash"] = None
    session_file.write_text(json.dumps(aged), encoding="utf-8")
    assert hooks_cmd.handle_pre_tool(delayed) == {"decision": "ask"}
    after_aged = _state(paths, conversation)
    assert after_aged["turn_completed"] is True and after_aged["explicit_turn_hash"] is None

    # A delayed Stop (allow_completed_retry) cannot be retrying a `current_hash` that is None:
    # it must allow without reopening the aged-out turn.
    assert hooks_cmd.handle_stop({**turn_a}) == {"decision": "allow"}
    after_aged_stop = _state(paths, conversation)
    assert after_aged_stop["turn_completed"] is True
    assert after_aged_stop["explicit_turn_hash"] is None

    textless = {"conversationId": conversation,
                "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    assert hooks_cmd.handle_pre_tool(textless) == {"decision": "ask"}


def test_explicit_command_rejects_unicode_casefold_lookalikes() -> None:
    assert hooks_cmd._has_explicit_oh_bros_command("/bro\u017f-review") is False
    assert hooks_cmd._has_explicit_oh_bros_command("/oh-bro\u017f") is False
    assert hooks_cmd._has_explicit_oh_bros_command("请用/bros-review检查") is True
    assert hooks_cmd._has_explicit_oh_bros_command("/BROS-REVIEW") is True


def test_replayed_step_only_pre_invocation_cannot_reopen_prior_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "step-only-replay"
    workspace.mkdir()
    conversation = "step-only-replay"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace),
              "lastUserInput": NORMAL, "stepIdx": 1}
    turn_b = {**turn_a, "lastUserInput": EXPLICIT, "stepIdx": 2}
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(workspace)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    for step_idx, rel in ((3, "src/a.py"), (4, "src/b.py")):
        assert hooks_cmd.handle_post_tool(
            {**turn_b, "stepIdx": step_idx, "cwd": str(workspace),
             "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    before = _state(paths, conversation)
    assert before["max_step_idx"] == 4
    assert len(before["core_files"]) == 2

    # The host replays normal Turn A carrying only its older stepIdx: it must be rejected as
    # stale instead of switching back to normal and clearing Turn B's tracked edits.
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is True
    assert after["explicit_turn_hash"] == hooks_cmd._turn_hash(EXPLICIT)
    assert after["core_files"] == before["core_files"]
    assert after["max_step_idx"] == 4

    denied = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert denied["decision"] == "deny"


@pytest.mark.parametrize("turn_b_edits", [False, True])
def test_completed_textless_dispatch_turn_refreshes_next_turn_baseline(
    paths: OhBrosPaths, tmp_path: Path, turn_b_edits: bool
) -> None:
    repo = tmp_path / f"dispatch-baseline-{int(turn_b_edits)}"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = f"dispatch-baseline-{int(turn_b_edits)}"

    task_id = _record_task(paths, project_root=repo)
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["dispatch_activated"] is True
    assert activated["explicit_turn_hash"] is None
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET state = 'succeeded' WHERE task_id = ?", (task_id,))
    textless_stop = {"conversationId": conversation, "workspaceRoot": str(repo)}
    assert hooks_cmd.handle_stop(textless_stop) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["explicit_turn_hash"] is None
    assert completed["turn_completed"] is True and completed["completed_seq"] == 1

    # Two core files become dirty between the completed text-less dispatch turn and Turn B.
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (repo / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "/bros-review turn B"}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    opened = _state(paths, conversation)
    assert opened["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b["lastUserInput"])
    assert set(opened["preexisting_dirty"]) == {
        hooks_cmd._normalize_root(str(repo / "src" / "a.py")),
        hooks_cmd._normalize_root(str(repo / "src" / "b.py")),
    }
    assert opened["core_files"] == []

    if turn_b_edits:
        for rel, content in (("src/a.py", "a = 2\n"), ("src/b.py", "b = 2\n")):
            (repo / rel).write_text(content, encoding="utf-8")
            assert hooks_cmd.handle_post_tool(
                {**turn_b, "cwd": str(repo),
                 "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
            ) == {}
        # Files edited again during Turn B are real turn edits, not between-turn baseline.
        assert hooks_cmd.handle_stop(turn_b)["decision"] == "continue"
    else:
        # Zero Turn-B edits: the between-turn dirty files are baseline, never review-worthy.
        assert hooks_cmd.handle_stop(turn_b) == {"decision": "allow"}


# ─────────────────────────────────────────────────────────────────────────────
# Round 7 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_paused_dispatch_adopts_the_first_turn_bound_during_scan(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-first-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-first-turn"
    # Brand-new Git session with no prompt yet: turn_seq=0 and no bound turn hash.
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        # The same turn's natural-language PreInvocation binds Turn 1 (turn_seq 0 -> 1) as a
        # normal turn while the text-less dispatch is paused at its dirty scan.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
        ) == {}
        bound = _state(paths, conversation)
        assert bound["turn_seq"] == 1 and bound["explicit_oh_bros"] is False
        assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(_exec_call(conversation, repo, task_id))["decision"] == "allow"
    resumed = _state(paths, conversation)
    # The very first turn that just bound is this dispatch's turn: activate it, do not bail out.
    assert resumed["turn_seq"] == 1 and resumed["explicit_oh_bros"] is True
    assert resumed["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert resumed["turn_completed"] is False
    denied = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert denied["decision"] == "deny"


def test_resumed_dispatch_persists_newer_step_idx_without_wiping_active_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "resumed-step-idx"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n", "src/c.py": "c = 0\n"})
    conversation = "resumed-step-idx"
    turn_b_text = "normal turn B prompt"
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_b_text, "stepIdx": 1}
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    bound = _state(paths, conversation)
    assert bound["max_step_idx"] == 1 and bound["explicit_oh_bros"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id), "stepIdx": 4}
    second_dispatch = _exec_call(conversation, repo, task_id)
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        # A second text-less/step-less dispatch activates Turn B while D1's scan is paused.
        assert hooks_cmd.handle_pre_tool(second_dispatch)["decision"] == "allow"
        activated = _state(paths, conversation)
        # D1 already published its newer stepIdx to the still-open turn before pausing.
        assert activated["explicit_oh_bros"] is True and activated["max_step_idx"] == 4
        assert activated["max_step_turn_seq"] == 1
        assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        # A text-less edit from the now-active turn lands before D1 resumes.
        assert hooks_cmd.handle_post_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}}
        ) == {}
        assert len(_state(paths, conversation)["core_files"]) == 1
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    resumed = _state(paths, conversation)
    # A newer `stepIdx` is monotonic metadata: persist it without resetting the active turn.
    assert resumed["max_step_idx"] == 4 and resumed["explicit_oh_bros"] is True
    assert len(resumed["core_files"]) == 1 and resumed["turn_seq"] == bound["turn_seq"]
    assert resumed["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)

    for rel in ("src/b.py", "src/c.py"):
        assert hooks_cmd.handle_post_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 3

    # Delayed normal Turn A carries only `stepIdx=2`: it is stale, never a turn switch.
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "an older normal turn A prompt", "stepIdx": 2}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    final = _state(paths, conversation)
    assert final["explicit_oh_bros"] is True and final["max_step_idx"] == 4
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["turn_seq"] == resumed["turn_seq"] and final["core_files"] == tracked["core_files"]


def test_resumed_dispatch_never_reactivates_turn_after_cancelled_dispatch_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-cancelled-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-cancelled-turn"
    turn_a_text = "please orchestrate this first turn"
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = _exec_call(conversation, repo, task_id)
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        # A second text-less dispatch activates the still-unbound turn mid-scan.
        assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
        activated = _state(paths, conversation)
        assert activated["explicit_oh_bros"] is True and activated["dispatch_activated"] is True
        assert activated["turn_seq"] == 0 and activated["explicit_turn_hash"] is None
        # Natural-language Turn A binds that dispatch without opening a new turn.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_a_text}
        ) == {}
        bound = _state(paths, conversation)
        assert bound["turn_seq"] == 0 and bound["dispatch_activated"] is False
        assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
        # Turn A is cancelled without Stop; Turn B opens as a brand-new normal turn.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
        ) == {}
        cancelled = _state(paths, conversation)
        assert cancelled["turn_seq"] == 1 and cancelled["turn_completed"] is False
        assert cancelled["prev_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
        assert cancelled["explicit_oh_bros"] is False
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    resumed = _state(paths, conversation)
    # D1 is stale: it must neither archive Turn B nor reopen it as an explicit turn.
    assert resumed["explicit_oh_bros"] is False and resumed["turn_completed"] is False
    assert resumed["turn_seq"] == 1 and resumed["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    direct_cli = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert direct_cli["decision"] == "ask"


def test_textless_pre_tool_persists_step_idx_and_keeps_late_normal_turn_stale(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "textless-pre-tool-step"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "textless-pre-tool-step"
    turn_b_text = "/bros-review turn B"
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_b_text, "stepIdx": 1}
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    active = _state(paths, conversation)
    assert active["explicit_oh_bros"] is True and active["max_step_idx"] == 1
    for rel in ("src/a.py", "src/b.py"):
        assert hooks_cmd.handle_post_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 2 and tracked["turn_completed"] is False

    denied = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 4,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert denied["decision"] == "deny"
    persisted = _state(paths, conversation)
    assert persisted["max_step_idx"] == 4 and persisted["core_files"] == tracked["core_files"]

    # A delayed normal Turn A at stepIdx=2 is stale now that step 4 was published.
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "an older normal turn A prompt", "stepIdx": 2}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    final = _state(paths, conversation)
    assert final["explicit_oh_bros"] is True and final["max_step_idx"] == 4
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["turn_seq"] == active["turn_seq"] and final["core_files"] == tracked["core_files"]

    # No session file: a text-less step-carrying PreToolUse must only ask, never create state.
    ordinary = "ordinary-textless-step"
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": ordinary, "workspaceRoot": str(repo), "stepIdx": 4,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"] == "ask"
    assert not _session_file(paths, ordinary).exists()


def test_resumed_dispatch_never_reactivates_resubmitted_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-resubmitted-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-resubmitted-turn"
    turn_a_text = "please orchestrate this first turn"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_a_text}
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 1 and bound["explicit_oh_bros"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)

    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id), "lastUserInput": turn_a_text}
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if fired[0]:
            return real_discover(workspace_root, repo_top_out)
        fired[0] = True
        # Turn B opens normally, then is cancelled without Stop; Turn A is resubmitted as a
        # brand-new normal turn (turn_seq 1 -> 3, completed_seq still 0).
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(turn_a) == {}
        raced = _state(paths, conversation)
        assert raced["turn_seq"] == 3 and raced["completed_seq"] == 0
        assert raced["explicit_oh_bros"] is False
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    resumed = _state(paths, conversation)
    # A paused dispatch for an already-bound turn must never activate the resubmitted Turn A.
    assert resumed["explicit_oh_bros"] is False and resumed["turn_seq"] == 3
    assert resumed["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
    direct_cli = hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )
    assert direct_cli["decision"] == "ask"


def test_textless_pass_through_pre_tool_persists_step_idx_and_keeps_active_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "textless-ask-step"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "textless-ask-step"
    turn_b_text = "/bros-review turn B"
    turn_b = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": turn_b_text, "stepIdx": 1}
    assert hooks_cmd.handle_session_start({"conversationId": conversation, "workspaceRoot": str(repo)}) == {}
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    active = _state(paths, conversation)
    assert active["explicit_oh_bros"] is True and active["max_step_idx"] == 1
    for rel in ("src/a.py", "src/b.py"):
        assert hooks_cmd.handle_post_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 2

    # An ordinary pass-through tool asks, but its newer step index is monotonic metadata.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 4,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}}}
    ) == {"decision": "ask"}
    persisted = _state(paths, conversation)
    assert persisted["max_step_idx"] == 4 and persisted["core_files"] == tracked["core_files"]

    # A delayed normal Turn A at stepIdx=2 is stale now that step 4 was published.
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo),
              "lastUserInput": "an older normal turn A prompt", "stepIdx": 2}
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    final = _state(paths, conversation)
    assert final["explicit_oh_bros"] is True and final["max_step_idx"] == 4
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["turn_seq"] == active["turn_seq"] and final["core_files"] == tracked["core_files"]

    # No session file: a text-less pass-through PreToolUse must only ask, never create state.
    ordinary = "ordinary-pass-through-step"
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": ordinary, "workspaceRoot": str(repo), "stepIdx": 4,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}}}
    ) == {"decision": "ask"}
    assert not _session_file(paths, ordinary).exists()


def test_rebound_archived_turn_never_reinjects_prev_hash_and_keeps_steps(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "rebound-archived"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "rebound-archived"
    turn_a_text = "/bros-review turn A"
    turn_a = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_a_text}
    turn_hash_a = hooks_cmd._turn_hash(turn_a_text)
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    assert _state(paths, conversation)["turn_completed"] is True

    # A text-less dispatch archives finished Turn A as the superseded previous turn.
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "toolCall": {"name": "run_command", "args": {"CommandLine": f"oh-bros exec {task_id}"}},
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    archived = _state(paths, conversation)
    assert archived["explicit_turn_hash"] is None and archived["dispatch_activated"] is True
    assert archived["prev_turn_hash"] == turn_hash_a and turn_hash_a in archived["recent_turn_hashes"]

    # A strictly newer PreInvocation rebinds Turn A. The stale `prev_turn_hash` must not
    # resurrect the now-current hash into the superseded history on the next read.
    assert hooks_cmd.handle_pre_invocation({**turn_a, "stepIdx": 3}) == {}
    rebound = _state(paths, conversation)
    assert rebound["explicit_turn_hash"] == turn_hash_a and rebound["max_step_idx"] == 3
    assert rebound["prev_turn_hash"] is None
    assert rebound["recent_turn_hashes"] == []

    for rel in ("src/a.py", "src/b.py"):
        assert hooks_cmd.handle_post_tool(
            {**turn_a, "cwd": str(repo), "toolCall": {"name": "edit_file", "args": {"Path": rel}}}
        ) == {}
    tracked = _state(paths, conversation)
    assert len(tracked["core_files"]) == 2
    assert tracked["prev_turn_hash"] is None and tracked["recent_turn_hashes"] == []

    # A pass-through PreToolUse carrying Turn A advances the monotonic step index; it must not
    # be mistaken for a replay of an archived turn.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_a_text,
         "stepIdx": 6, "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}}}
    ) == {"decision": "ask"}
    advanced = _state(paths, conversation)
    assert advanced["max_step_idx"] == 6 and advanced["core_files"] == tracked["core_files"]

    # A delayed normal Turn B is now stale: it must not switch turns or clear Turn A's edits.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": "delayed normal turn B", "stepIdx": 5}
    ) == {}
    final = _state(paths, conversation)
    assert final["explicit_oh_bros"] is True and final["explicit_turn_hash"] == turn_hash_a
    assert final["max_step_idx"] == 6 and final["turn_seq"] == advanced["turn_seq"]
    assert final["core_files"] == tracked["core_files"]


def test_existing_session_passthrough_binds_initial_explicit_text(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "passthrough-explicit-bind"
    repo.mkdir()
    conversation = "passthrough-explicit-bind"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    unbound = _state(paths, conversation)
    assert unbound["explicit_oh_bros"] is False and unbound["explicit_turn_hash"] is None

    # The first event carrying the explicit command is an ordinary pass-through tool: it must
    # persist the initial turn binding, not just the step index.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "/bros-review",
         "stepIdx": 4, "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}}}
    ) == {"decision": "ask"}
    bound = _state(paths, conversation)
    assert bound["explicit_oh_bros"] is True
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash("/bros-review")
    assert bound["max_step_idx"] == 4

    # The follow-up text-less CLI event is denied because the pass-through bound the turn.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 5,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"] == "deny"

    # No session file: an explicit pass-through must only ask, never create state.
    ordinary = "passthrough-no-session"
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": ordinary, "workspaceRoot": str(repo), "lastUserInput": "/bros-review",
         "stepIdx": 4, "toolCall": {"name": "run_command", "args": {"CommandLine": "git status --short"}}}
    ) == {"decision": "ask"}
    assert not _session_file(paths, ordinary).exists()


def test_non_shell_tool_carrying_exec_command_never_activates(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "non-shell-exec"
    workspace.mkdir()
    created = _record_task(paths, project_root=workspace, state="prepared")
    with closing(sqlite3.connect(paths.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET task_id = 't-0123456789' WHERE task_id = ?", (created,))
    conversation = "non-shell-exec"
    normal = {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    assert hooks_cmd.handle_session_start(normal) == {}

    # `explain_command` is not a shell-execution tool: its `command` argument is inert even when
    # it exactly matches the strict `oh-bros exec <live task>` allowlist.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "stepIdx": 3,
            "toolCall": {"name": "explain_command", "args": {"command": "oh-bros exec t-0123456789"}},
        }
    ) == {"decision": "ask"}
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is False
    assert after["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    # Passthrough metadata still syncs monotonically on an existing session.
    assert after["max_step_idx"] == 3

    # The next text-less shell tool is still an ordinary, non-explicit turn: ask, never deny.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "toolCall": {"name": "run_command", "args": {"command": "codex --version"}},
        }
    ) == {"decision": "ask"}
    assert _state(paths, conversation)["explicit_oh_bros"] is False


@pytest.mark.parametrize("replay_field", ["stepIdx", "invocationNum"])
def test_replayed_textless_dispatch_never_reopens_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, replay_field: str
) -> None:
    prompt_a_text = "/bros-orchestrate turn A"
    hash_a = hooks_cmd._turn_hash(prompt_a_text)

    def completed_turn(conversation: str, workspace: Path) -> dict:
        turn_a = {"conversationId": conversation, "workspaceRoot": str(workspace),
                  "lastUserInput": prompt_a_text, "stepIdx": 4, "invocationNum": 4}
        assert hooks_cmd.handle_pre_invocation(turn_a) == {}
        assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
        state = _state(paths, conversation)
        assert state["turn_completed"] is True
        assert state["max_step_idx"] == 4 and state["max_invocation_num"] == 4
        assert state["explicit_turn_hash"] == hash_a
        return state

    replay_ws = tmp_path / f"dispatch-replay-{replay_field.casefold()}"
    replay_ws.mkdir()
    replay_conv = f"dispatch-replay-{replay_field.casefold()}"
    completed = completed_turn(replay_conv, replay_ws)
    task_id = _record_task(paths, project_root=replay_ws, state="prepared")
    replay = {**_exec_call(replay_conv, replay_ws, task_id), replay_field: 4}
    assert hooks_cmd.handle_pre_tool(replay)["decision"] == "allow"
    unchanged = _state(paths, replay_conv)
    assert unchanged["turn_completed"] is True
    assert unchanged["explicit_turn_hash"] == hash_a
    assert unchanged["dispatch_activated"] is False
    assert unchanged["turn_seq"] == completed["turn_seq"]

    # The next normal prompt opens normally: the replay must not leave an unbound explicit
    # dispatch turn for it to bind to.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": replay_conv, "workspaceRoot": str(replay_ws),
         "lastUserInput": NORMAL, "stepIdx": 5}
    ) == {}
    after_b = _state(paths, replay_conv)
    assert after_b["explicit_oh_bros"] is False
    assert after_b["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert after_b["turn_completed"] is False

    # A genuinely newer text-less dispatch DOES activate and reopen cleanly.
    newer_ws = tmp_path / f"dispatch-newer-{replay_field.casefold()}"
    newer_ws.mkdir()
    newer_conv = f"dispatch-newer-{replay_field.casefold()}"
    completed_turn(newer_conv, newer_ws)
    newer_task = _record_task(paths, project_root=newer_ws, state="prepared")
    newer_dispatch = {**_exec_call(newer_conv, newer_ws, newer_task),
                      "stepIdx": 5, "invocationNum": 5}
    assert hooks_cmd.handle_pre_tool(newer_dispatch)["decision"] == "allow"
    reopened = _state(paths, newer_conv)
    assert reopened["explicit_oh_bros"] is True
    assert reopened["turn_completed"] is False
    assert reopened["explicit_turn_hash"] is None
    assert reopened["dispatch_activated"] is True
    assert reopened["max_step_idx"] == 5 and reopened["max_invocation_num"] == 5
    assert hash_a in reopened["recent_turn_hashes"]


# ─────────────────────────────────────────────────────────────────────────────
# Cross-turn equal-sequence replay regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_mixed_sequence_invocation_replay_cannot_reactivate_new_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "mixed-seq-invocation"
    workspace.mkdir()
    conversation = "mixed-seq-invocation"
    turn_a = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": "/bros-orchestrate turn A",
        "stepIdx": 4,
        "invocationNum": 4,
    }
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True
    assert completed["max_step_idx"] == 4 and completed["max_invocation_num"] == 4
    assert completed["max_step_turn_seq"] == completed["turn_seq"]
    assert completed["max_invocation_turn_seq"] == completed["turn_seq"]

    # Turn B opens as a normal turn with a newer step index but NO invocationNum.
    turn_b = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": NORMAL,
        "stepIdx": 5,
    }
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    normal = _state(paths, conversation)
    assert normal["turn_seq"] == completed["turn_seq"] + 1
    assert normal["explicit_oh_bros"] is False
    assert normal["max_step_idx"] == 5
    assert normal["max_step_turn_seq"] == normal["turn_seq"]
    # The invocation counter is still owned by finished Turn A.
    assert normal["max_invocation_num"] == 4
    assert normal["max_invocation_turn_seq"] == completed["turn_seq"]

    task_id = _record_task(paths, project_root=workspace, state="prepared")

    # A live replay from Turn A carrying ONLY its old invocationNum must not activate Turn B.
    replayed = {**_exec_call(conversation, workspace, task_id), "invocationNum": 4}
    assert hooks_cmd.handle_pre_tool(replayed)["decision"] == "allow"
    assert _state(paths, conversation) == normal
    direct_cli = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    assert hooks_cmd.handle_pre_tool(direct_cli) == {"decision": "ask"}
    assert _state(paths, conversation)["explicit_oh_bros"] is False

    # A genuinely newer invocationNum in Turn B DOES activate it and binds the counter to it.
    newer = {**_exec_call(conversation, workspace, task_id), "invocationNum": 5}
    assert hooks_cmd.handle_pre_tool(newer)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True
    assert activated["turn_completed"] is False
    assert activated["turn_seq"] == normal["turn_seq"]
    assert activated["max_invocation_num"] == 5
    assert activated["max_invocation_turn_seq"] == activated["turn_seq"]
    assert hooks_cmd.handle_pre_tool(direct_cli)["decision"] == "deny"


def test_mixed_sequence_step_replay_cannot_reactivate_new_normal_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "mixed-seq-step"
    workspace.mkdir()
    conversation = "mixed-seq-step"
    turn_a = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": "/bros-orchestrate turn A",
        "stepIdx": 4,
        "invocationNum": 4,
    }
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["max_step_idx"] == 4 and completed["max_invocation_num"] == 4

    # Symmetric shape: Turn B opens with a newer invocationNum but NO stepIdx. The step counter
    # stays owned by finished Turn A.
    turn_b = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": NORMAL,
        "invocationNum": 5,
    }
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    normal = _state(paths, conversation)
    assert normal["turn_seq"] == completed["turn_seq"] + 1
    assert normal["explicit_oh_bros"] is False
    assert normal["max_invocation_num"] == 5
    assert normal["max_invocation_turn_seq"] == normal["turn_seq"]
    assert normal["max_step_idx"] == 4
    assert normal["max_step_turn_seq"] == completed["turn_seq"]

    task_id = _record_task(paths, project_root=workspace, state="prepared")

    # A live replay carrying ONLY Turn A's old stepIdx must not activate Turn B.
    replayed = {**_exec_call(conversation, workspace, task_id), "stepIdx": 4}
    assert hooks_cmd.handle_pre_tool(replayed)["decision"] == "allow"
    assert _state(paths, conversation) == normal
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    ) == {"decision": "ask"}

    # A delayed text-less PostToolUse carrying either old sequence value is ignored too.
    for stale_seq in ({"stepIdx": 4}, {"invocationNum": 4}):
        assert hooks_cmd.handle_post_tool(
            {
                "conversationId": conversation,
                "workspaceRoot": str(workspace),
                "cwd": str(workspace),
                **stale_seq,
                "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
            }
        ) == {}
        assert _state(paths, conversation) == normal


def test_initial_same_step_turn_continuity_keeps_explicit_turn_active(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "initial-same-step"
    workspace.mkdir()
    conversation = "initial-same-step"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(workspace), "stepIdx": 0}
    ) == {}
    started = _state(paths, conversation)
    assert started["turn_seq"] == 0
    assert started["max_step_idx"] == 0 and started["max_step_turn_seq"] == 0
    assert started["explicit_oh_bros"] is False

    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-review",
            "stepIdx": 0,
        }
    ) == {}
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 1
    assert opened["explicit_oh_bros"] is True
    assert opened["turn_completed"] is False
    assert opened["max_step_idx"] == 0
    assert opened["max_step_turn_seq"] == opened["turn_seq"] == 1

    denied = hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "stepIdx": 0,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )
    assert denied["decision"] == "deny"
    active = _state(paths, conversation)
    assert active["explicit_oh_bros"] is True and active["turn_completed"] is False
    assert active["max_step_turn_seq"] == active["turn_seq"] == 1


def test_unicode_shell_tool_lookalike_cannot_bypass_shell_allowlist(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "unicode-shell-tool"
    workspace.mkdir()
    conversation = "unicode-shell-tool"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    ) == {}
    task_id = _record_task(paths, project_root=workspace, state="prepared")

    # `ſhell` casefolds onto `shell`, but a non-ASCII tool name is never a shell execution tool:
    # its `command` argument stays inert and can neither allow the exec nor activate the session.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "cwd": str(workspace),
            "toolCall": {"name": "\u017fhell", "args": {"command": f"oh-bros exec {task_id}"}},
        }
    ) == {"decision": "ask"}
    after = _state(paths, conversation)
    assert after["explicit_oh_bros"] is False and after["turn_completed"] is False
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    ) == {"decision": "ask"}

    # ASCII shell-tool variants keep matching the allowlist normally.
    for index, tool_name in enumerate(("SHELL", "Run_Command")):
        ascii_conversation = f"ascii-shell-tool-{index}"
        assert hooks_cmd.handle_session_start(
            {
                "conversationId": ascii_conversation,
                "workspaceRoot": str(workspace),
                "lastUserInput": NORMAL,
            }
        ) == {}
        allowed = hooks_cmd.handle_pre_tool(
            {
                "conversationId": ascii_conversation,
                "workspaceRoot": str(workspace),
                "cwd": str(workspace),
                "toolCall": {"name": tool_name, "args": {"command": f"oh-bros exec {task_id}"}},
            }
        )
        assert allowed["decision"] == "allow"
        assert _state(paths, ascii_conversation)["explicit_oh_bros"] is True


# ─────────────────────────────────────────────────────────────────────────────
# Round 9 blind-review regressions
# ─────────────────────────────────────────────────────────────────────────────


def test_out_of_order_pre_tool_use_keeps_active_explicit_deny(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "ooo-pre-tool"
    workspace.mkdir()
    conversation = "ooo-pre-tool"
    turn = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "lastUserInput": "/bros-review",
        "stepIdx": 1,
    }
    assert hooks_cmd.handle_pre_invocation(turn) == {}

    # A newer in-order PreToolUse advances the sequence metadata to stepIdx=3.
    assert hooks_cmd.handle_pre_tool(
        {
            **turn,
            "stepIdx": 3,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "git status"}},
        }
    ) == {"decision": "ask"}
    active = _state(paths, conversation)
    assert active["explicit_oh_bros"] is True and active["turn_completed"] is False
    assert active["max_step_idx"] == 3

    direct_cli = {
        "conversationId": conversation,
        "workspaceRoot": str(workspace),
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    # An out-of-order (stepIdx=2 < max_step_idx=3) PreToolUse inside a STILL-OPEN explicit turn
    # keeps the deny, whether it is text-less or replays the turn's own explicit text, and it
    # never regresses the monotonic counters.
    assert hooks_cmd.handle_pre_tool({**direct_cli, "stepIdx": 2})["decision"] == "deny"
    assert _state(paths, conversation) == active
    assert hooks_cmd.handle_pre_tool(
        {**direct_cli, "stepIdx": 2, "lastUserInput": "/bros-review"}
    )["decision"] == "deny"
    assert _state(paths, conversation) == active

    # Once the explicit turn completes, the identical stale event falls back to `ask`.
    assert hooks_cmd.handle_stop({**turn, "stepIdx": 3}) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True and completed["max_step_idx"] == 3
    assert hooks_cmd.handle_pre_tool({**direct_cli, "stepIdx": 2}) == {"decision": "ask"}
    assert _state(paths, conversation) == completed
    assert hooks_cmd.handle_pre_tool(
        {**direct_cli, "stepIdx": 2, "lastUserInput": "/bros-review"}
    ) == {"decision": "ask"}
    assert _state(paths, conversation) == completed

    # A later normal Turn B is never hijacked by the same stale event either.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace), "lastUserInput": NORMAL}
    ) == {}
    normal = _state(paths, conversation)
    assert normal["explicit_oh_bros"] is False
    assert hooks_cmd.handle_pre_tool({**direct_cli, "stepIdx": 2}) == {"decision": "ask"}
    assert hooks_cmd.handle_pre_tool(
        {**direct_cli, "stepIdx": 2, "lastUserInput": "/bros-review"}
    ) == {"decision": "ask"}
    assert _state(paths, conversation) == normal


@pytest.mark.parametrize(
    ("seq_key", "turn_seq_key"),
    [
        ("stepIdx", "max_step_turn_seq"),
        ("invocationNum", "max_invocation_turn_seq"),
    ],
)
def test_initial_session_sequence_ownership_transfers_to_first_bound_turn(
    paths: OhBrosPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    seq_key: str,
    turn_seq_key: str,
) -> None:
    workspace = tmp_path / f"initial-transfer-{seq_key.casefold()}"
    workspace.mkdir()
    conversation = f"initial-transfer-{seq_key.casefold()}"
    monkeypatch.setattr(hooks_cmd, "_read_cached_roster", lambda *a, **kw: "TRANSFERRED ROSTER")

    # The virgin, unbound session publishes its initial sequence metadata before any turn exists.
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(workspace), seq_key: 0}
    ) == {}
    started = _state(paths, conversation)
    assert started["turn_seq"] == 0
    assert started[turn_seq_key] == 0

    # A text-less-binding PreToolUse opens Turn 1 WITHOUT carrying the sequence number itself.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-review",
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 1
    assert bound["explicit_oh_bros"] is True
    # The pre-turn sequence metadata transferred to the turn that just bound.
    assert bound[turn_seq_key] == bound["turn_seq"] == 1

    # The host now delivers PreInvocation with the equal sequence value: it must NOT be treated
    # as stale, so the explicit turn keeps working and the roster is injected.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "lastUserInput": "/bros-review",
            seq_key: 0,
        }
    ) == {"injectSteps": [{"systemMessage": {"systemMessage": "TRANSFERRED ROSTER"}}]}
    after = _state(paths, conversation)
    assert after[turn_seq_key] == after["turn_seq"] == 1

    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            seq_key: 0,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    )["decision"] == "deny"


def test_completed_turn_passthrough_rejects_mixed_stale_sequences_atomically(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "atomic-completed"
    workspace.mkdir()
    ws = hooks_cmd._normalize_root(str(workspace))
    conversation = "atomic-completed"
    turn_a = {
        "conversationId": conversation,
        "workspaceRoot": ws,
        "lastUserInput": "/bros-orchestrate turn A",
        "stepIdx": 4,
        "invocationNum": 4,
    }
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}

    # Turn B starts and completes with a newer stepIdx but NO invocationNum: the invocation
    # counter stays owned by finished Turn A.
    turn_b = {
        "conversationId": conversation,
        "workspaceRoot": ws,
        "lastUserInput": NORMAL,
        "stepIdx": 5,
    }
    assert hooks_cmd.handle_pre_invocation(turn_b) == {}
    assert hooks_cmd.handle_stop(turn_b) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True
    assert completed["max_step_idx"] == 5 and completed["max_invocation_num"] == 4
    assert completed["max_invocation_turn_seq"] == 1
    assert completed["max_step_turn_seq"] == completed["turn_seq"]

    mixed = {"stepIdx": 6, "invocationNum": 4}
    # A mixed event (newer stepIdx, replayed completed invocationNum) must be rejected WHOLE:
    # neither counter may half-advance and the session must not be rewritten.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": ws,
            "cwd": ws,
            **mixed,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    assert _state(paths, conversation) == completed
    assert hooks_cmd.handle_post_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": ws,
            "cwd": ws,
            **mixed,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
        }
    ) == {}
    assert _state(paths, conversation) == completed
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": ws, **mixed}
    ) == {"decision": "allow"}
    assert _state(paths, conversation) == completed

    # A genuine Turn C with the same newer stepIdx must open cleanly (the stale mixed events
    # above never consumed stepIdx=6).
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": ws,
            "lastUserInput": "/bros-review turn C",
            "stepIdx": 6,
        }
    ) == {}
    opened = _state(paths, conversation)
    assert opened["explicit_oh_bros"] is True
    assert opened["turn_completed"] is False
    assert opened["max_step_idx"] == 6
    assert opened["max_step_turn_seq"] == opened["turn_seq"] == completed["turn_seq"] + 1


# ─────────────────────────────────────────────────────────────────────────────
# Round 8: explicit-deny durability across session persist/lock failures
# ─────────────────────────────────────────────────────────────────────────────


def _seed_sequence_session(paths: OhBrosPaths, conversation: str, kind: str) -> None:
    explicit = kind != "normal"
    state = hooks_cmd._default_session()
    state.update(
        explicit_oh_bros=explicit,
        explicit_ever=explicit,
        explicit_turn_hash=hooks_cmd._turn_hash(EXPLICIT if explicit else NORMAL),
        turn_seq=1,
        turn_completed=kind == "completed",
        max_step_idx=3,
        max_step_turn_seq=1,
    )
    session_file = _session_file(paths, conversation)
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text(json.dumps(state), encoding="utf-8")


@pytest.mark.parametrize("failure", ["persist", "lock"])
@pytest.mark.parametrize("kind", ["active", "completed", "normal"])
@pytest.mark.parametrize("with_text", [False, True])
def test_explicit_deny_survives_persist_or_lock_failure(
    paths: OhBrosPaths,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    kind: str,
    with_text: bool,
) -> None:
    conversation = f"deny-{failure}-{kind}-{with_text}".lower()
    _seed_sequence_session(paths, conversation, kind)
    if failure == "persist":

        def fail_write(path: Path, state: dict) -> None:
            raise PermissionError("simulated session write failure")

        monkeypatch.setattr(hooks_cmd, "_write_session", fail_write)
    else:

        def fail_lock(path: Path):
            raise PermissionError("simulated lock failure")

        monkeypatch.setattr(hooks_cmd, "_session_lock", fail_lock)
    payload: dict = {
        "conversationId": conversation,
        "stepIdx": 4,
        "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
    }
    if with_text:
        payload["lastUserInput"] = EXPLICIT
    expected = "deny" if kind == "active" else "ask"
    assert hooks_cmd.handle_pre_tool(payload)["decision"] == expected


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        ("oh-bros exec\nt-0123456789", False),
        ("oh-bros\r\nexec t-0123456789", False),
        ("oh-bros exec\vt-0123456789", False),
        ("oh-bros\fexec t-0123456789", False),
        ("  oh-bros\texec\tt-0123456789  ", True),
    ],
)
def test_allowed_exec_re_requires_horizontal_separators(command: str, expected: bool) -> None:
    assert (hooks_cmd._ALLOWED_EXEC_RE.match(command) is not None) is expected


def test_same_turn_step_advance_never_hides_dispatch_prompt_bind(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A same-turn sibling that advances `stepIdx` must not turn the dispatch's own prompt stale."""
    repo = tmp_path / "dispatch-step-advance"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-step-advance"
    turn_a_text = "/bros-orchestrate turn A"
    turn_a = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "lastUserInput": turn_a_text,
        "invocationNum": 4,
        "stepIdx": 4,
    }
    turn_a_hash = hooks_cmd._turn_hash(turn_a_text)
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["turn_seq"] == 1 and finished["turn_completed"] is True
    assert finished["max_invocation_num"] == 4 and finished["max_step_idx"] == 4

    # A live text-less dispatch opens turn_seq=2 and records Turn A's counters as PRIOR floors.
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["explicit_turn_hash"] is None
    assert activated["dispatch_activated"] is True
    assert activated["dispatch_prev_max_inv"] == 4 and activated["dispatch_prev_max_step"] == 4
    assert activated["max_invocation_num"] == 5 and activated["max_step_idx"] == 5

    # A same-turn text-less tool event advances `max_step_idx` to 6 ahead of the prompt delivery.
    assert hooks_cmd.handle_post_tool(
        {
            **dispatch,
            "stepIdx": 6,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
        }
    ) == {}
    advanced = _state(paths, conversation)
    assert advanced["max_step_idx"] == 6 and advanced["max_step_turn_seq"] == 2
    assert advanced["dispatch_activated"] is True

    # Negative controls: a mixed-stale event and a Turn-1 replay stay rejected.
    assert hooks_cmd.handle_pre_invocation({**turn_a, "invocationNum": 5, "stepIdx": 4}) == {}
    assert _state(paths, conversation)["dispatch_activated"] is True
    assert hooks_cmd.handle_pre_invocation({**turn_a, "invocationNum": 4, "stepIdx": 4}) == {}
    rejected = _state(paths, conversation)
    assert rejected["dispatch_activated"] is True and rejected["explicit_turn_hash"] is None

    # The prompt is strictly newer than every PRIOR turn, so it binds the dispatch turn even
    # though the live step counter already advanced to 6; the counter never regresses.
    assert hooks_cmd.handle_pre_invocation({**turn_a, "invocationNum": 5, "stepIdx": 5}) == {}
    bound = _state(paths, conversation)
    assert bound["explicit_turn_hash"] == turn_a_hash
    assert bound["dispatch_activated"] is False and bound["explicit_oh_bros"] is True
    assert bound["max_step_idx"] == 6 and bound["max_step_turn_seq"] == 2

    # Turn 2 is cancelled WITHOUT a Stop: the next normal prompt opens turn 3, so a text-less
    # direct CLI call degrades back to `ask`.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": NORMAL,
            "invocationNum": 6,
            "stepIdx": 7,
        }
    ) == {}
    normal = _state(paths, conversation)
    assert normal["turn_seq"] == 3 and normal["explicit_oh_bros"] is False
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }
    ) == {"decision": "ask"}


def test_pre_tool_before_session_start_never_creates_unsnapshotted_session(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A cold-start PreToolUse must deny `deny`/`ask` without skipping the dirty baseline."""
    repo = tmp_path / "pre-tool-cold-start"
    _init_repo(repo, {"src/a.py": "a = 1\n"})
    (repo / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    conversation = "pre-tool-cold-start"
    session_path = _session_file(paths, conversation)
    assert not session_path.exists()

    def pre_tool(user_input: str) -> dict:
        return {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": user_input,
            "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}},
        }

    assert hooks_cmd.handle_pre_tool(pre_tool("/bros-review"))["decision"] == "deny"
    assert not session_path.exists()
    assert hooks_cmd.handle_pre_tool(pre_tool(NORMAL)) == {"decision": "ask"}
    assert not session_path.exists()

    # The late SessionStart is still a genuinely brand-new session: it snapshots the dirty file.
    hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "/bros-review"}
    )
    state = _state(paths, conversation)
    assert list(state["preexisting_dirty"]) == [hooks_cmd._normalize_root(str(repo / "src" / "a.py"))]
    assert state["dirty_snapshotted"] is True

    # Zero post-start edits: the snapshotted dirty file never blocks the Stop review gate.
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": "/bros-review"}
    ) == {"decision": "allow"}


# ─────────────────────────────────────────────────────────────────────────────
# Round 10 blind-review regressions: post-completion live-dispatch activation
# ─────────────────────────────────────────────────────────────────────────────


def _release_dispatch_lease(paths: OhBrosPaths, repo: Path, conversation: str) -> None:
    """Independent controls share a fixture run, so finish one owner before starting the next."""
    assert Ledger(paths.db_path).release_run_lease(f"run-{repo.name}", owner_id=conversation)


def _completed_turn_4(paths: OhBrosPaths, conversation: str, repo: Path) -> dict:
    """Turn A completes at (4, 4) with its final floors snapshotted."""
    turn = {"conversationId": conversation, "workspaceRoot": str(repo),
            "lastUserInput": EXPLICIT, "invocationNum": 4, "stepIdx": 4}
    assert hooks_cmd.handle_pre_invocation(turn) == {}
    assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    state = _state(paths, conversation)
    assert state["turn_seq"] == 1 and state["completed_max_step"] == 4 and state["completed_max_inv"] == 4
    return turn


def _codex_decision(conversation: str) -> str:
    return hooks_cmd.handle_pre_tool(
        {"conversationId": conversation,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"]


def _paused_dispatch(
    monkeypatch: pytest.MonkeyPatch,
    conversation: str,
    repo: Path,
    task_id: str,
    *,
    step_idx: int,
    mid_scan=None,
) -> dict:
    """Run `oh-bros exec` for `step_idx` with an optional event fired during its dirty scan."""
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            if mid_scan is not None:
                mid_scan()
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    return hooks_cmd.handle_pre_tool({**_exec_call(conversation, repo, task_id), "stepIdx": step_idx})


def test_text_bearing_live_dispatch_opens_next_turn_after_completed_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "dispatch-text-completed"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-text-completed"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch = {**_exec_call(conversation, repo, task_id),
                "lastUserInput": NORMAL, "invocationNum": 5, "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["dispatch_activated"] is False
    assert activated["turn_seq"] == 2 and activated["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    assert _state(paths, conversation)["explicit_oh_bros"] is True
    assert _codex_decision(conversation) == "deny"
    _release_dispatch_lease(paths, repo, conversation)

    # Mixed-stale, replayed, and sequence-less text-bearing dispatches never consume a completed turn.
    for label, seq in (
        ("mixed", {"invocationNum": 5, "stepIdx": 4}),
        ("replay", {"invocationNum": 4, "stepIdx": 4}),
        ("seqless", {}),
    ):
        conv = f"{conversation}-{label}"
        _completed_turn_4(paths, conv, repo)
        rejected = {**_exec_call(conv, repo, task_id), "lastUserInput": NORMAL, **seq}
        assert hooks_cmd.handle_pre_tool(rejected)["decision"] == "allow"
        unchanged = _state(paths, conv)
        assert unchanged["explicit_oh_bros"] is True and unchanged["turn_completed"] is True
        assert unchanged["turn_seq"] == 1
        assert unchanged["explicit_turn_hash"] == hooks_cmd._turn_hash(EXPLICIT)
        _release_dispatch_lease(paths, repo, conv)


def test_paused_dispatch_activation_survives_completed_turn_sibling_step(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-completed-sibling"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-completed-sibling"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    def mid_scan() -> None:
        # A text-less sibling of the COMPLETED turn advances the live step counter to 6.
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 6,
             "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
        )["decision"] == "ask"

    allowed = _paused_dispatch(monkeypatch, conversation, repo, task_id, step_idx=5, mid_scan=mid_scan)
    assert allowed["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["turn_completed"] is False
    assert activated["turn_seq"] == 2 and activated["dispatch_activated"] is True
    assert activated["max_step_idx"] == 6 and activated["max_step_turn_seq"] == 2
    assert activated["dispatch_prev_max_step"] == 4
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": NORMAL}
    ) == {}
    assert _state(paths, conversation)["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert _codex_decision(conversation) == "deny"


def test_paused_dispatch_binds_next_turn_opened_after_completion(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-completed-next-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-completed-next-turn"
    task_id = _record_task(paths, project_root=repo, state="prepared")

    def open_turn_two(conv: str) -> None:
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conv, "workspaceRoot": str(repo), "lastUserInput": NORMAL, "stepIdx": 5}
        ) == {}
        assert _state(paths, conv)["explicit_oh_bros"] is False

    _completed_turn_4(paths, conversation, repo)
    allowed = _paused_dispatch(
        monkeypatch, conversation, repo, task_id, step_idx=5,
        mid_scan=lambda: open_turn_two(conversation),
    )
    assert allowed["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["explicit_oh_bros"] is True
    assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert activated["dispatch_activated"] is False
    assert _codex_decision(conversation) == "deny"
    _release_dispatch_lease(paths, repo, conversation)

    # Negative controls: a completed next turn or an opened third turn wins instead.
    for case in ("completed", "turn3"):
        conv = f"{conversation}-{case}"
        _completed_turn_4(paths, conv, repo)

        def mid_scan(conv: str = conv, case: str = case) -> None:
            open_turn_two(conv)
            if case == "completed":
                assert hooks_cmd.handle_stop(
                    {"conversationId": conv, "workspaceRoot": str(repo),
                     "lastUserInput": NORMAL, "stepIdx": 5}
                ) == {"decision": "allow"}
            else:
                assert hooks_cmd.handle_pre_invocation(
                    {"conversationId": conv, "workspaceRoot": str(repo),
                     "lastUserInput": "a later normal prompt", "stepIdx": 6}
                ) == {}

        allowed = _paused_dispatch(monkeypatch, conv, repo, task_id, step_idx=5, mid_scan=mid_scan)
        assert allowed["decision"] == "allow"
        after = _state(paths, conv)
        assert after["explicit_oh_bros"] is False
        if case == "completed":
            assert after["turn_completed"] is True and after["completed_seq"] == 2
        else:
            assert after["turn_seq"] == 3 and after["turn_completed"] is False
        _release_dispatch_lease(paths, repo, conv)


def test_paused_dispatch_floor_uses_completed_turn_not_sibling_bumped_counter(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-floor-completed"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-floor-completed"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    def mid_scan() -> None:
        # Phase 1 published the paused dispatch's validated step 7 before this scan, so the
        # sibling must publish a strictly greater step (8) to advance the LIVE counter.
        assert hooks_cmd.handle_post_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
             "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}}}
        ) == {}
        assert _state(paths, conversation)["max_step_idx"] == 8

    allowed = _paused_dispatch(monkeypatch, conversation, repo, task_id, step_idx=7, mid_scan=mid_scan)
    assert allowed["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["dispatch_activated"] is True
    assert activated["max_step_idx"] == 8 and activated["max_step_turn_seq"] == 2
    # The floor is Turn A's finished floor (4), never the sibling-bumped live counter (8).
    assert activated["dispatch_prev_max_step"] == 4 and activated["dispatch_prev_max_inv"] == 4
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "stepIdx": 5}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["dispatch_activated"] is False and bound["max_step_idx"] == 8 and bound["turn_seq"] == 2
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)


def test_legacy_dispatch_session_backfills_conservative_prior_turn_floors(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    workspace = tmp_path / "legacy-dispatch-floors"
    workspace.mkdir()
    conversation = "legacy-dispatch-floors"
    archived_text = "/bros-orchestrate legacy turn A"
    archived_hash = hooks_cmd._turn_hash(archived_text)
    state = hooks_cmd._default_session()
    state.update(
        workspace_root=hooks_cmd._normalize_root(str(workspace)),
        explicit_oh_bros=True, explicit_ever=True, explicit_turn_hash=None,
        dispatch_activated=True, turn_seq=2, turn_completed=False, completed_seq=1,
        prev_turn_hash=archived_hash, recent_turn_hashes=[archived_hash],
        max_step_idx=5, max_step_turn_seq=2, max_invocation_num=5, max_invocation_turn_seq=2,
    )
    state.pop("dispatch_prev_max_step")
    state.pop("dispatch_prev_max_inv")
    session_file = _session_file(paths, conversation)
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text(json.dumps(state), encoding="utf-8")

    loaded = hooks_cmd._read_session(session_file)
    # The live counter belongs to the dispatch turn itself: one below it is the safe floor.
    assert loaded["dispatch_prev_max_inv"] == 4 and loaded["dispatch_prev_max_step"] == 4
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": archived_text, "invocationNum": 4}
    ) == {}
    rejected = _state(paths, conversation)
    assert rejected["dispatch_activated"] is True and rejected["explicit_turn_hash"] is None
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": NORMAL, "invocationNum": 5}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["dispatch_activated"] is False and bound["turn_seq"] == 2
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)


def test_text_bearing_dispatch_uses_completed_floors_over_sibling_bumped_counters(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    repo = tmp_path / "dispatch-sibling-bumped"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-sibling-bumped"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # A text-less sibling of the finished turn bumps the LIVE counters to (5, 5).
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "invocationNum": 5,
            "stepIdx": 5,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    )["decision"] == "ask"
    sibling = _state(paths, conversation)
    assert sibling["turn_completed"] is True
    assert sibling["max_invocation_num"] == 5 and sibling["max_step_idx"] == 5

    # The live dispatch's (5, 6) equals the sibling-bumped invocation counter but still exceeds
    # the completed floors (4, 4): only the floors fence a finished turn.
    dispatch = {
        **_exec_call(conversation, repo, task_id),
        "lastUserInput": NORMAL,
        "invocationNum": 5,
        "stepIdx": 6,
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["turn_completed"] is False
    assert activated["turn_seq"] == 2
    assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert activated["max_invocation_num"] == 5 and activated["max_step_idx"] == 6
    assert _codex_decision(conversation) == "deny"


def test_text_bearing_paused_dispatch_binds_peer_unbound_dispatch_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-peer-unbound"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-peer-unbound"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # A text-less peer dispatch with the same sequences commits first and opens Turn 2.
            assert hooks_cmd.handle_pre_tool(
                {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
            )["decision"] == "allow"
            peer = _state(paths, conversation)
            assert peer["turn_seq"] == 2 and peer["explicit_turn_hash"] is None
            assert peer["dispatch_activated"] is True
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    dispatch = {
        **_exec_call(conversation, repo, task_id),
        "lastUserInput": NORMAL,
        "invocationNum": 5,
        "stepIdx": 5,
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["dispatch_activated"] is False

    # Turn 2 is cancelled without a `Stop`: a normal Turn C must open non-explicit.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": "turn C normal",
            "invocationNum": 6,
            "stepIdx": 6,
        }
    ) == {}
    turn_c = _state(paths, conversation)
    assert turn_c["turn_seq"] == 3 and turn_c["explicit_oh_bros"] is False
    assert _codex_decision(conversation) == "ask"


def test_paused_dispatch_transfers_sibling_counter_across_next_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "dispatch-transfer-counter"
    _init_repo(repo, {"src/a.py": "a = 0\n", "src/b.py": "b = 0\n"})
    conversation = "dispatch-transfer-counter"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    def mid_scan() -> None:
        # A sibling of the finished turn publishes step 6, then Turn 2 opens with no `stepIdx`.
        assert hooks_cmd.handle_pre_tool(
            {
                "conversationId": conversation,
                "workspaceRoot": str(repo),
                "stepIdx": 6,
                "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
            }
        )["decision"] == "ask"
        assert _state(paths, conversation)["max_step_idx"] == 6
        assert hooks_cmd.handle_pre_invocation(
            {
                "conversationId": conversation,
                "workspaceRoot": str(repo),
                "lastUserInput": NORMAL,
                "invocationNum": 5,
            }
        ) == {}
        assert _state(paths, conversation)["turn_seq"] == 2

    allowed = _paused_dispatch(
        monkeypatch, conversation, repo, task_id, step_idx=5, mid_scan=mid_scan
    )
    assert allowed["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["turn_seq"] == 2
    assert activated["max_step_idx"] == 6 and activated["max_step_turn_seq"] == 2

    # A Turn-2 event at the same step is still live: its edit is tracked, never dropped as stale.
    assert hooks_cmd.handle_post_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "stepIdx": 6,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}},
        }
    ) == {}
    assert len(_state(paths, conversation)["core_files"]) == 1


# ─────────────────────────────────────────────────────────────────────────────
# Round 11 blind-review regressions: archived rebind + late Phase-1 peer bind
# ─────────────────────────────────────────────────────────────────────────────


def test_paused_repeated_prompt_rebinds_peer_dispatch_archived_hash(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "paused-archived-rebind"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "paused-archived-rebind"
    _completed_turn_4(paths, conversation, repo)  # Turn A: EXPLICIT completes at (4, 4).
    hash_a = hooks_cmd._turn_hash(EXPLICIT)
    task_id = _record_task(paths, project_root=repo, state="prepared")
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # A text-less peer dispatch commits Turn 2 first, archiving the repeated prompt.
            assert hooks_cmd.handle_pre_tool(
                {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
            )["decision"] == "allow"
            peer = _state(paths, conversation)
            assert peer["turn_seq"] == 2 and peer["explicit_turn_hash"] is None
            assert peer["dispatch_activated"] is True and hash_a in peer["recent_turn_hashes"]
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    dispatch = {
        **_exec_call(conversation, repo, task_id),
        "lastUserInput": EXPLICIT,
        "invocationNum": 5,
        "stepIdx": 5,
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"

    # Resuming Phase 3 binds the archived prompt to the live dispatch turn instead of ignoring it.
    rebound = _state(paths, conversation)
    assert rebound["explicit_turn_hash"] == hash_a and rebound["dispatch_activated"] is False
    assert hash_a not in rebound["recent_turn_hashes"] and rebound["prev_turn_hash"] is None
    assert rebound["turn_seq"] == 2 and rebound["turn_completed"] is False
    assert rebound["max_step_idx"] == 5 and rebound["max_invocation_num"] == 5

    # Turn 2 is cancelled without a `Stop`: a normal Turn C must open non-explicit.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": "turn C normal",
            "invocationNum": 6,
            "stepIdx": 6,
        }
    ) == {}
    turn_c = _state(paths, conversation)
    assert turn_c["turn_seq"] == 3 and turn_c["explicit_oh_bros"] is False
    assert _codex_decision(conversation) == "ask"


@pytest.mark.parametrize("dispatch_text", [NORMAL, EXPLICIT])
def test_late_phase_one_prompt_binds_peer_dispatch_after_sibling_step_advance(
    paths: OhBrosPaths, tmp_path: Path, dispatch_text: str
) -> None:
    case = "normal" if dispatch_text == NORMAL else "explicit"
    repo = tmp_path / f"late-phase-one-{case}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"late-phase-one-{case}"
    _completed_turn_4(paths, conversation, repo)  # Turn A completes at (4, 4).
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # A text-less peer dispatch opens Turn 2; a same-turn sibling then advances it to (5, 6).
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "invocationNum": 5,
            "stepIdx": 6,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    )["decision"] == "ask"
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 2 and opened["dispatch_activated"] is True
    assert opened["max_step_idx"] == 6 and opened["max_invocation_num"] == 5

    # Replays/mixed sequences still lose: only a prompt strictly newer than every prior turn binds.
    for seq in ({"invocationNum": 4, "stepIdx": 4}, {"invocationNum": 5, "stepIdx": 4}):
        rejected = {**_exec_call(conversation, repo, task_id), "lastUserInput": dispatch_text, **seq}
        assert hooks_cmd.handle_pre_tool(rejected)["decision"] == "allow"
        unchanged = _state(paths, conversation)
        assert unchanged["dispatch_activated"] is True and unchanged["explicit_turn_hash"] is None
        assert unchanged["max_step_idx"] == 6

    # Entering Phase 1 late (after the sibling step advance) must bind Turn 2 identically.
    dispatch = {
        **_exec_call(conversation, repo, task_id),
        "lastUserInput": dispatch_text,
        "invocationNum": 5,
        "stepIdx": 5,
    }
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2 and bound["explicit_oh_bros"] is True
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(dispatch_text)
    assert bound["dispatch_activated"] is False
    assert bound["max_step_idx"] == 6 and bound["max_step_turn_seq"] == 2
    assert bound["max_invocation_num"] == 5

    # Turn 2 is cancelled without a `Stop`: a normal Turn C must open non-explicit. Its step is
    # 7 because step 6 is owned by Turn 2's sibling (`stepIdx=6` would be a same-step replay).
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": "turn C normal",
            "invocationNum": 6,
            "stepIdx": 7,
        }
    ) == {}
    turn_c = _state(paths, conversation)
    assert turn_c["turn_seq"] == 3 and turn_c["explicit_oh_bros"] is False
    assert _codex_decision(conversation) == "ask"


# ─────────────────────────────────────────────────────────────────────────────
# Round 12 blind-review regressions: completed-turn prompt floors + bound live dispatch
# ─────────────────────────────────────────────────────────────────────────────


def _textless_read(conversation: str, repo: Path, *, inv_num: int, step_idx: int) -> dict:
    return {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "invocationNum": inv_num,
        "stepIdx": step_idx,
        "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
    }


def test_completed_turn_prompt_uses_final_floors_not_sibling_bumped_counters(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A pending prompt is fenced by the finished turn's FINAL floors, not by live counters."""
    repo = tmp_path / "completed-floor-prompt"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "completed-floor-prompt"
    _completed_turn_4(paths, conversation, repo)
    turn_a_hash = hooks_cmd._turn_hash(EXPLICIT)

    # A text-less sibling of completed Turn A bumps the LIVE counters to (5, 5).
    assert hooks_cmd.handle_pre_tool(
        _textless_read(conversation, repo, inv_num=5, step_idx=5)
    )["decision"] == "ask"
    bumped = _state(paths, conversation)
    assert bumped["turn_completed"] is True
    assert bumped["max_invocation_num"] == 5 and bumped["max_step_idx"] == 5

    # Negative controls: sequences at or below the FINAL completed floors (4, 4) stay rejected.
    for seq in ({"invocationNum": 4, "stepIdx": 4}, {"invocationNum": 5, "stepIdx": 4}):
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": "/bros-review old", **seq}
        ) == {}
        rejected = _state(paths, conversation)
        assert rejected["turn_completed"] is True and rejected["turn_seq"] == 1
        assert rejected["explicit_turn_hash"] == turn_a_hash

    # The prompt is strictly newer than the FINAL floors even though its invocationNum equals the
    # sibling-bumped live counter: Turn 2 opens and takes ownership of the transferred counters.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": "/bros-review B", "invocationNum": 5, "stepIdx": 6}
    ) == {}
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 2 and opened["explicit_oh_bros"] is True
    assert opened["turn_completed"] is False
    assert opened["max_invocation_num"] == 5 and opened["max_invocation_turn_seq"] == 2
    assert opened["max_step_idx"] == 6 and opened["max_step_turn_seq"] == 2
    assert opened["turn_prev_max_inv"] == 4 and opened["turn_prev_max_step"] == 4
    assert _codex_decision(conversation) == "deny"


def test_bound_open_turn_dispatch_survives_same_turn_sibling_step(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A bound open turn's validated dispatch is never dropped by a same-turn sibling step."""
    repo = tmp_path / "bound-open-sibling-step"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "bound-open-sibling-step"
    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # Normal Turn B opens at (5, 5): its prior-turn floors snap to completed Turn A's final (4, 4).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["explicit_oh_bros"] is False
    assert turn_b["turn_prev_max_inv"] == 4 and turn_b["turn_prev_max_step"] == 4

    # A same-turn sibling advances max_step_idx to 6 BEFORE the live dispatch enters Phase 1.
    assert hooks_cmd.handle_pre_tool(
        _textless_read(conversation, repo, inv_num=5, step_idx=6)
    )["decision"] == "ask"
    advanced = _state(paths, conversation)
    assert advanced["max_step_idx"] == 6 and advanced["max_step_turn_seq"] == 2
    assert advanced["explicit_oh_bros"] is False

    # Turn-A replays, mixed sequences, and single old sequence numbers stay rejected.
    for seq in (
        {"invocationNum": 4, "stepIdx": 4}, {"invocationNum": 5, "stepIdx": 4},
        {"invocationNum": 4}, {"stepIdx": 4},
    ):
        assert hooks_cmd.handle_pre_tool(
            {**_exec_call(conversation, repo, task_id), **seq}
        )["decision"] == "allow"
        rejected = _state(paths, conversation)
        assert rejected["explicit_oh_bros"] is False
        assert rejected["turn_seq"] == 2 and rejected["turn_completed"] is False
        assert rejected["max_step_idx"] == 6 and rejected["max_invocation_num"] == 5

    # (5, 5) exceeds every PRIOR-turn floor: it still activates Turn B and never regresses step 6.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["explicit_oh_bros"] is True
    assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert activated["turn_completed"] is False
    assert activated["max_step_idx"] == 6 and activated["max_step_turn_seq"] == 2
    assert activated["max_invocation_num"] == 5
    assert _codex_decision(conversation) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 13 blind-review regressions: same-open-turn dispatch + legacy turn floors
# ─────────────────────────────────────────────────────────────────────────────


def test_same_open_turn_dispatch_persists_invocation_after_sibling_step(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A valid same-turn dispatch keeps its invocationNum even after a sibling bumped stepIdx."""
    repo = tmp_path / "same-open-turn-dispatch"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "same-open-turn-dispatch"
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # Explicit Turn A opens at (3, 3); a same-turn sibling then advances ONLY stepIdx to 5.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": EXPLICIT, "invocationNum": 3, "stepIdx": 3}
    ) == {}
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 5,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    )["decision"] == "ask"

    # The dispatch (4, 4) exceeds every prior-turn floor: it must persist inv=4, never be
    # dropped as stale by the sibling-bumped step 5.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 4, "stepIdx": 4}
    )["decision"] == "allow"
    dispatched = _state(paths, conversation)
    assert dispatched["explicit_oh_bros"] is True and dispatched["turn_seq"] == 1
    assert dispatched["max_invocation_num"] == 4 and dispatched["max_invocation_turn_seq"] == 1
    assert dispatched["max_step_idx"] == 5 and dispatched["max_step_turn_seq"] == 1

    # Turn A is cancelled without `Stop`: normal Turn B opens at stepIdx=6 with floors (5, 4).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 5, "stepIdx": 6}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["explicit_oh_bros"] is False
    assert turn_b["turn_prev_max_inv"] == 4 and turn_b["turn_prev_max_step"] == 5

    # A replay of Turn A's invocationNum must never activate Turn B.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 4}
    )["decision"] == "allow"
    replayed = _state(paths, conversation)
    assert replayed["explicit_oh_bros"] is False and replayed["turn_seq"] == 2
    assert _codex_decision(conversation) == "ask"


def test_legacy_turn_floors_backfill_conservative_bound(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Legacy sessions backfill prior-turn floors to max(completed_floor, max_value - 1)."""
    repo = tmp_path / "legacy-turn-floors"
    repo.mkdir()
    conversation = "legacy-turn-floors"
    task_id = _record_task(paths, project_root=repo, state="prepared")
    legacy = _session_file(paths, conversation)
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(
        json.dumps(
            {
                "started_at": "2020-01-01T00:00:00+00:00",
                "core_files": [],
                # Turn 1 completed at (3, 3); Turn 2 was cancelled at (4, 4) without `Stop`;
                # Turn 3 is open at (5, 5) with no `turn_prev_max_*` floors (pre-v0.6 session).
                "turn_seq": 3,
                "completed_seq": 1,
                "completed_max_step": 3,
                "completed_max_inv": 3,
                "max_step_idx": 5,
                "max_step_turn_seq": 3,
                "max_invocation_num": 5,
                "max_invocation_turn_seq": 3,
                "turn_completed": False,
                "explicit_oh_bros": False,
            }
        ),
        encoding="utf-8",
    )
    loaded = hooks_cmd._read_session(legacy)
    assert loaded["turn_prev_max_step"] == 4
    assert loaded["turn_prev_max_inv"] == 4

    # Turn 2 replays (including single sequence numbers) never activate Turn 3.
    for seq in (
        {"invocationNum": 4, "stepIdx": 4},
        {"invocationNum": 5, "stepIdx": 4},
        {"invocationNum": 4},
        {"stepIdx": 4},
    ):
        assert hooks_cmd.handle_pre_tool(
            {**_exec_call(conversation, repo, task_id), **seq}
        )["decision"] == "allow"
        rejected = _state(paths, conversation)
        assert rejected["explicit_oh_bros"] is False
        assert rejected["turn_seq"] == 3 and rejected["turn_completed"] is False
        assert _codex_decision(conversation) == "ask"

    # A genuine same-turn (5, 5) still activates Turn 3.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["turn_seq"] == 3
    assert activated["explicit_ever"] is True
    assert _codex_decision(conversation) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 14 blind-review regressions: paused-dispatch floors, legacy owners, duplicate Stop
# ─────────────────────────────────────────────────────────────────────────────


def test_paused_and_delayed_dispatch_sequences_become_next_turn_floors(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A paused/delayed prior-turn dispatch may never reopen the turn opened after it."""
    repo = tmp_path / "dispatch-next-turn-floors"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "dispatch-next-turn-floors"
    turn_b_text = "/bros-orchestrate turn B"
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # Normal Turn A is still open at (3, 3) when dispatch D (4, 4) enters its Phase 2 scan.
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 3, "stepIdx": 3}
    ) == {}
    assert _state(paths, conversation)["turn_seq"] == 1

    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            # Turn B opens with an explicit step 6 (no invocationNum) while D is paused.
            assert hooks_cmd.handle_pre_invocation(
                {"conversationId": conversation, "workspaceRoot": str(repo),
                 "lastUserInput": turn_b_text, "stepIdx": 6}
            ) == {}
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    paused = {**_exec_call(conversation, repo, task_id), "invocationNum": 4, "stepIdx": 4}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"

    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["explicit_oh_bros"] is True
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["max_step_idx"] == 6 and turn_b["max_step_turn_seq"] == 2
    # D published (4, 4) to the still-open prior turn: step 6 proves 5, and D's invocation 4 is a
    # prior-turn floor that never becomes Turn B's own counter.
    assert turn_b["turn_prev_max_step"] == 5 and turn_b["turn_prev_max_inv"] == 4
    assert turn_b["max_invocation_num"] == 4 and turn_b["max_invocation_turn_seq"] == 1

    # The duplicate/delayed (4, 4) re-delivery can never reopen Turn B.
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    replayed = _state(paths, conversation)
    assert replayed["turn_seq"] == 2 and replayed["turn_completed"] is False
    assert replayed["explicit_turn_hash"] == turn_b["explicit_turn_hash"]
    assert replayed["max_step_idx"] == 6 and replayed["max_invocation_num"] == 4
    assert replayed["max_invocation_turn_seq"] == 1
    assert replayed["core_files"] == []
    _release_dispatch_lease(paths, repo, conversation)

    # A dispatch delayed entirely in transport never publishes (4, 4); Turn B's explicit step 6
    # alone still fences step 5 and every lower sequence.
    delayed_conversation = "dispatch-next-turn-floors-delayed"
    assert hooks_cmd.handle_session_start(
        {"conversationId": delayed_conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": delayed_conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 3, "stepIdx": 3}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": delayed_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 6}
    ) == {}
    delayed = _state(paths, delayed_conversation)
    assert delayed["turn_seq"] == 2 and delayed["max_step_idx"] == 6
    assert delayed["turn_prev_max_step"] == 5 and delayed["turn_prev_max_inv"] == 3
    assert hooks_cmd._is_stale_seq(delayed, 4, 4) is True


def test_legacy_open_turn_counter_owner_fences_mixed_replay(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A legacy open turn's counter owner must never make a mixed replay look fresh."""
    workspace = tmp_path / "legacy-owner"
    workspace.mkdir()
    conversation = "legacy-owner"
    legacy = _session_file(paths, conversation)
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(
        json.dumps(
            {
                "started_at": "2020-01-01T00:00:00+00:00",
                "core_files": [],
                # Turn 1 completed at invocation 4; Turn 2 is open at (5, 4) with the live
                # invocation counter never bound to its owning turn (pre-v0.6 session).
                "turn_seq": 2,
                "turn_completed": False,
                "completed_seq": 1,
                "completed_max_step": 4,
                "completed_max_inv": 4,
                "max_step_idx": 5,
                "max_step_turn_seq": 2,
                "max_invocation_num": 4,
                "explicit_oh_bros": False,
            }
        ),
        encoding="utf-8",
    )
    loaded = hooks_cmd._read_session(legacy)
    assert loaded["max_invocation_turn_seq"] == 1  # prior completed turn, never the open turn
    assert loaded["turn_prev_max_inv"] == 4
    assert hooks_cmd._exceeds_turn_floors(loaded, 4, 6) is False
    assert hooks_cmd._is_stale_seq(loaded, 4, 6) is True
    assert hooks_cmd._is_stale_invocation(loaded, 4, "a mixed replay", 6) is True

    # Even a correctly-owned open turn is fenced by its PRIOR-turn floors: the live counters alone
    # may never legitimize a replay whose provided sequences are at or below the previous turn.
    owned = hooks_cmd._default_session()
    owned.update(
        turn_seq=2, turn_completed=False, completed_seq=1,
        completed_max_step=4, completed_max_inv=4,
        max_step_idx=6, max_step_turn_seq=2,
        max_invocation_num=4, max_invocation_turn_seq=2,
        turn_prev_max_step=5, turn_prev_max_inv=4,
    )
    assert hooks_cmd._is_stale_seq(owned, 4, 6) is True
    assert hooks_cmd._is_stale_invocation(owned, 4, "floored replay", 6) is True
    assert hooks_cmd._is_stale_seq(owned, 5, 6) is False

    # The mixed replay (inv 4, step 6) cannot activate the open turn.
    hooks_cmd._activate_explicit_session(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "invocationNum": 4, "stepIdx": 6}
    )
    rejected = _state(paths, conversation)
    assert rejected["explicit_oh_bros"] is False
    assert rejected["max_step_idx"] == 5 and rejected["max_invocation_num"] == 4
    assert rejected["max_invocation_turn_seq"] == 1

    # The genuinely newer invocation (5, 6) still activates the turn.
    hooks_cmd._activate_explicit_session(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "invocationNum": 5, "stepIdx": 6}
    )
    activated = _state(paths, conversation)
    assert activated["explicit_oh_bros"] is True and activated["turn_seq"] == 2
    assert activated["max_invocation_num"] == 5 and activated["max_invocation_turn_seq"] == 2
    assert activated["max_step_idx"] == 6 and activated["max_step_turn_seq"] == 2


def test_duplicate_clean_stop_never_drops_paused_dispatch_for_completed_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pure duplicate Stop on completed Turn A may not drop Turn B's paused dispatch."""
    repo = tmp_path / "duplicate-stop-paused-dispatch"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    task_id = _record_task(paths, project_root=repo, state="prepared")
    real_discover = hooks_cmd._discover_dirty_core_files

    # (1) Turn A remains completed: the duplicate True -> True Stop only bumps `completed_seq`.
    conversation = "duplicate-stop-still-completed"
    turn_a = _completed_turn_4(paths, conversation, repo)
    # The paused dispatch already published its validated step 5 as the live counter, so a
    # step-4 replay is now stale; the duplicate Stop must carry that live step.
    duplicate_stop = {**turn_a, "stepIdx": 5}
    fired = [False]

    def duplicate_stop_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            assert hooks_cmd.handle_stop(duplicate_stop) == {"decision": "allow"}
            completed = _state(paths, conversation)
            assert completed["turn_completed"] is True and completed["completed_seq"] == 2
            assert completed["completed_max_step"] == 4 and completed["completed_max_inv"] == 4
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", duplicate_stop_discover)
    paused = {**_exec_call(conversation, repo, task_id), "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["turn_completed"] is False
    assert activated["explicit_oh_bros"] is True and activated["dispatch_activated"] is True
    assert activated["completed_seq"] == 2 and activated["max_step_idx"] == 5
    assert activated["max_step_turn_seq"] == 2
    _release_dispatch_lease(paths, repo, conversation)

    # (2) A peer opens Turn B during the scan: the next-turn bind still accepts the dispatch.
    conversation = "duplicate-stop-next-turn"
    turn_a = _completed_turn_4(paths, conversation, repo)
    duplicate_stop = {**turn_a, "stepIdx": 5}
    fired = [False]

    def duplicate_stop_next_turn(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            assert hooks_cmd.handle_stop(duplicate_stop) == {"decision": "allow"}
            assert hooks_cmd.handle_pre_invocation(
                {"conversationId": conversation, "workspaceRoot": str(repo),
                 "lastUserInput": NORMAL, "stepIdx": 5}
            ) == {}
            opened = _state(paths, conversation)
            assert opened["turn_seq"] == 2 and opened["explicit_oh_bros"] is False
            assert opened["completed_seq"] == 2
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", duplicate_stop_next_turn)
    paused = {**_exec_call(conversation, repo, task_id), "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2 and bound["explicit_oh_bros"] is True
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["dispatch_activated"] is False and bound["completed_seq"] == 2
    assert _codex_decision(conversation) == "deny"
    _release_dispatch_lease(paths, repo, conversation)

    # (3) A real post-review shell edit reopens/re-completes Turn A: the dispatch must be dropped.
    conversation = "duplicate-stop-post-review-edit"
    turn_a = _completed_turn_4(paths, conversation, repo)
    duplicate_stop = {**turn_a, "stepIdx": 5}
    (repo / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    fired = [False]

    def post_review_edit_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            assert hooks_cmd.handle_stop(duplicate_stop) == {"decision": "allow"}
            changed = _state(paths, conversation)
            assert changed["edit_seq"] == 1 and changed["completed_seq"] == 2
            assert changed["turn_completed"] is True and changed["turn_seq"] == 1
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", post_review_edit_discover)
    paused = {**_exec_call(conversation, repo, task_id), "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    after = _state(paths, conversation)
    assert after["turn_seq"] == 1 and after["turn_completed"] is True
    assert after["explicit_oh_bros"] is True and after["edit_seq"] == 1
    assert after["completed_seq"] == 2


def test_duplicate_completed_stop_uses_initial_edit_seq_across_retry(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R33: a Turn A edit + re-completion across the Phase-3 retry is a real race, not a duplicate."""
    repo = tmp_path / "duplicate-stop-edit-retry"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    task_id = _record_task(paths, project_root=repo, state="prepared")
    real_discover = hooks_cmd._discover_dirty_core_files

    def rewrite(conversation: str, **changes: object) -> None:
        state = _state(paths, conversation)
        state.update(changes)
        _session_file(paths, conversation).write_text(json.dumps(state), encoding="utf-8")

    # (1) Control: a pure duplicate clean Stop only bumps `completed_seq` (`edit_seq` stays 0).
    conversation = "duplicate-stop-edit-retry-control"
    _completed_turn_4(paths, conversation, repo)
    scans = [0]

    def duplicate_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        scans[0] += 1
        if scans[0] == 1:
            rewrite(conversation, completed_seq=2)
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", duplicate_discover)
    paused = {**_exec_call(conversation, repo, task_id), "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert scans[0] == 1
    assert activated["turn_seq"] == 2 and activated["turn_completed"] is False
    assert activated["completed_seq"] == 2 and activated["edit_seq"] == 0
    _release_dispatch_lease(paths, repo, conversation)

    # (2) A post-review edit reopens Turn A before attempt=0 (forcing the retry), and Turn A
    # re-completes during the retry scan: attempt=1 must reject it instead of activating over it.
    conversation = "duplicate-stop-edit-retry-race"
    _completed_turn_4(paths, conversation, repo)
    scans = [0]

    def reopened_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        scans[0] += 1
        if scans[0] == 1:
            rewrite(conversation, turn_completed=False, edit_seq=1)
        elif scans[0] == 2:
            rewrite(conversation, turn_completed=True, completed_seq=2)
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", reopened_discover)
    paused = {**_exec_call(conversation, repo, task_id), "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(paused)["decision"] == "allow"
    rejected = _state(paths, conversation)
    assert scans[0] == 2
    assert rejected["turn_seq"] == 1 and rejected["turn_completed"] is True
    assert rejected["completed_seq"] == 2 and rejected["edit_seq"] == 1
    assert rejected["completed_max_step"] == 4 and rejected["completed_max_inv"] == 4


def test_legacy_unbound_dispatch_floors_clamp_to_completed_max(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """R33: a legacy 4/4 dispatch must not treat Turn A's archived invocation 4 as its prompt."""
    workspace = tmp_path / "legacy-unbound-completed-floor"
    workspace.mkdir()
    conversation = "legacy-unbound-completed-floor"
    archived_text = "/bros-orchestrate archived Turn A"
    archived_hash = hooks_cmd._turn_hash(archived_text)
    state = hooks_cmd._default_session()
    state.update(
        workspace_root=hooks_cmd._normalize_root(str(workspace)),
        explicit_oh_bros=True, explicit_ever=True, explicit_turn_hash=None,
        dispatch_activated=True, turn_seq=2, turn_completed=False, completed_seq=1,
        completed_max_step=4, completed_max_inv=4,
        prev_turn_hash=archived_hash, recent_turn_hashes=[archived_hash],
        max_invocation_num=4, max_invocation_turn_seq=2,
    )
    for key in ("dispatch_prev_max_step", "dispatch_prev_max_inv",
                "turn_prev_max_step", "turn_prev_max_inv"):
        state.pop(key)
    session_file = _session_file(paths, conversation)
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text(json.dumps(state), encoding="utf-8")

    loaded = hooks_cmd._read_session(session_file)
    # The finished Turn A floor (4) clamps BOTH legacy prior-turn floors: never `max - 1` (3).
    assert loaded["dispatch_prev_max_inv"] == 4 and loaded["turn_prev_max_inv"] == 4
    assert loaded["dispatch_prev_max_step"] == 4 and loaded["turn_prev_max_step"] == 4
    assert hooks_cmd._is_current_dispatch_prompt(loaded, 4, None, archived_text) is False

    # The archived Turn A replay can neither bind Turn 2 nor hijack its dispatch.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": archived_text, "invocationNum": 4}
    ) == {}
    replayed = _state(paths, conversation)
    assert replayed["turn_seq"] == 2 and replayed["dispatch_activated"] is True
    assert replayed["explicit_turn_hash"] is None and replayed["max_invocation_num"] == 4

    # A genuinely newer prompt still binds Turn 2.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": NORMAL, "invocationNum": 5}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2 and bound["dispatch_activated"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["max_invocation_num"] == 5

    # An unset (-1) legacy counter stays ownerless rather than claiming `turn_seq - 1`.
    unset = hooks_cmd._default_session()
    unset.update(turn_seq=2, turn_completed=False, completed_seq=1,
                 completed_max_step=4, completed_max_inv=4)
    unset.pop("max_invocation_turn_seq")
    unset.pop("max_step_turn_seq")
    unset_file = paths.data_dir / "hook_sessions" / "legacy-unset-owner.json"
    unset_file.write_text(json.dumps(unset), encoding="utf-8")
    ownerless = hooks_cmd._read_session(unset_file)
    assert ownerless["max_invocation_turn_seq"] == -1
    assert ownerless["max_step_turn_seq"] == -1


# ─────────────────────────────────────────────────────────────────────────────
# Round 34 blind-review regressions: archived dispatch prompt rebind in every hook
# ─────────────────────────────────────────────────────────────────────────────


def _archived_unbound_turn_two(
    paths: OhBrosPaths, conversation: str, repo: Path, task_id: str
) -> tuple[str, str]:
    """Turn A (/bros-review) completes at (4, 4); text-less exec (5, 5) opens unbound Turn 2."""
    turn_a_text = "/bros-review r34 archived Turn A"
    turn_a_hash = hooks_cmd._turn_hash(turn_a_text)
    turn_a = {
        "conversationId": conversation,
        "workspaceRoot": str(repo),
        "lastUserInput": turn_a_text,
        "invocationNum": 4,
        "stepIdx": 4,
    }
    assert hooks_cmd.handle_pre_invocation(turn_a) == {}
    assert hooks_cmd.handle_stop(turn_a) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True and completed["turn_seq"] == 1
    assert completed["completed_max_step"] == 4 and completed["completed_max_inv"] == 4

    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 2 and opened["turn_completed"] is False
    assert opened["explicit_oh_bros"] is True and opened["dispatch_activated"] is True
    assert opened["explicit_turn_hash"] is None
    assert opened["dispatch_prev_max_step"] == 4 and opened["dispatch_prev_max_inv"] == 4
    assert opened["max_step_idx"] == 5 and opened["max_invocation_num"] == 5
    assert turn_a_hash in opened["recent_turn_hashes"]
    return turn_a_text, turn_a_hash


def test_r34_archived_dispatch_prompt_binds_across_passthrough(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R34: a read-only PreToolUse carries the dispatch's own archived prompt."""
    repo = tmp_path / "r34-passthrough"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r34-passthrough"
    task_id = _record_task(paths, project_root=repo, state="prepared")
    turn_a_text, turn_a_hash = _archived_unbound_turn_two(paths, conversation, repo, task_id)

    # The dispatch prompt is strictly newer than Turn A's floors: the non-switching passthrough
    # must bind Turn 2 instead of discarding it as a replayed archived turn.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_a_text,
            "invocationNum": 6,
            "stepIdx": 6,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2 and bound["turn_completed"] is False
    assert bound["dispatch_activated"] is False
    assert bound["explicit_turn_hash"] == turn_a_hash
    assert turn_a_hash not in bound["recent_turn_hashes"]
    assert bound["max_step_idx"] == 6 and bound["max_invocation_num"] == 6

    # Turn 2 is cancelled without a `Stop`: normal Turn C must cleanly open non-explicit, so a
    # later direct CLI falls back to `ask` instead of inheriting Turn 2's dispatch opt-in.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": "turn C normal",
            "invocationNum": 7,
            "stepIdx": 7,
        }
    ) == {}
    turn_c = _state(paths, conversation)
    assert turn_c["turn_seq"] == 3 and turn_c["explicit_oh_bros"] is False
    assert _codex_decision(conversation) == "ask"


def test_r34_archived_dispatch_prompt_binds_from_post_tool_and_stop(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R34 siblings: PostToolUse and Stop also bind the still-open unbound dispatch."""
    repo = tmp_path / "r34-siblings"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # PostToolUse: the prompt delivery binds Turn 2 and the edit is tracked, never dropped.
    conversation = "r34-post-tool"
    turn_a_text, turn_a_hash = _archived_unbound_turn_two(paths, conversation, repo, task_id)
    assert hooks_cmd.handle_post_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_a_text,
            "invocationNum": 6,
            "stepIdx": 6,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
        }
    ) == {}
    tracked = _state(paths, conversation)
    assert tracked["dispatch_activated"] is False
    assert tracked["explicit_turn_hash"] == turn_a_hash
    assert tracked["core_files"] == [hooks_cmd._normalize_root(str(repo / "src" / "a.py"))]
    assert tracked["edit_seq"] == 1
    _release_dispatch_lease(paths, repo, conversation)

    # Stop: the same prompt delivery binds Turn 2 and completes it at its own (6, 6) sequences.
    conversation = "r34-stop"
    turn_a_text, turn_a_hash = _archived_unbound_turn_two(paths, conversation, repo, task_id)
    assert hooks_cmd.handle_stop(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_a_text,
            "invocationNum": 6,
            "stepIdx": 6,
        }
    ) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["explicit_turn_hash"] == turn_a_hash
    assert completed["dispatch_activated"] is False
    assert completed["turn_completed"] is True and completed["turn_seq"] == 2
    assert completed["completed_max_step"] == 6 and completed["completed_max_inv"] == 6


def test_r34_archived_dispatch_old_and_missing_sequence_replays_stay_rejected(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Old (`<= dispatch_prev_max_*`) and sequence-less replays never bind the dispatch."""
    repo = tmp_path / "r34-replays"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    task_id = _record_task(paths, project_root=repo, state="prepared")
    for label, seq in (
        ("old-both", {"invocationNum": 4, "stepIdx": 4}),
        ("mixed-old-inv", {"invocationNum": 4, "stepIdx": 6}),
        ("seq-less", {}),
    ):
        conversation = f"r34-reject-{label}"
        turn_a_text, _ = _archived_unbound_turn_two(paths, conversation, repo, task_id)
        assert hooks_cmd.handle_pre_tool(
            {
                "conversationId": conversation,
                "workspaceRoot": str(repo),
                "lastUserInput": turn_a_text,
                **seq,
                "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
            }
        ) == {"decision": "ask"}
        rejected = _state(paths, conversation)
        assert rejected["turn_seq"] == 2 and rejected["turn_completed"] is False
        assert rejected["dispatch_activated"] is True
        assert rejected["explicit_turn_hash"] is None
        assert rejected["max_step_idx"] == 5 and rejected["max_invocation_num"] == 5
        _release_dispatch_lease(paths, repo, conversation)


# ─────────────────────────────────────────────────────────────────────────────
# Round 35 blind-review regressions: evicted-history late replay + completed-dispatch floors
# ─────────────────────────────────────────────────────────────────────────────


def test_r35_evicted_history_seqless_late_event_cannot_steal_unbound_dispatch(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """A sequence-less replay whose hash aged out of the 16-entry history still cannot bind."""
    repo = tmp_path / "r35-evicted-history"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r35-evicted-history"
    turn_one_text = "/bros-review r35 archived turn one"
    turn_one_hash = hooks_cmd._turn_hash(turn_one_text)

    # 18 distinct completed turns push Turn 1's hash past the bounded 16-entry history window.
    first = {"conversationId": conversation, "workspaceRoot": str(repo), "lastUserInput": turn_one_text}
    assert hooks_cmd.handle_pre_invocation(first) == {}
    assert hooks_cmd.handle_stop(first) == {"decision": "allow"}
    for index in range(2, 19):
        turn = {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": f"r35 normal follow-up {index}",
        }
        assert hooks_cmd.handle_pre_invocation(turn) == {}
        assert hooks_cmd.handle_stop(turn) == {"decision": "allow"}
    finished = _state(paths, conversation)
    assert finished["turn_seq"] == 18 and finished["turn_completed"] is True
    assert finished["completed_seq"] == 18
    assert turn_one_hash not in finished["recent_turn_hashes"]

    # A text-less live dispatch opens Turn 19 with no bound prompt hash.
    task_id = _record_task(paths, project_root=repo, state="prepared")
    assert hooks_cmd.handle_pre_tool(_exec_call(conversation, repo, task_id))["decision"] == "allow"
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 19 and opened["dispatch_activated"] is True
    assert opened["explicit_turn_hash"] is None and opened["explicit_oh_bros"] is True

    # The sequence-less replay of evicted Turn 1 cannot prove it belongs to Turn 19.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_one_text,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    rejected = _state(paths, conversation)
    assert rejected["turn_seq"] == 19 and rejected["dispatch_activated"] is True
    assert rejected["explicit_turn_hash"] is None and rejected["explicit_oh_bros"] is True

    # Turn 19's real prompt is strictly newer than every prior turn's floor and binds it.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": NORMAL,
            "invocationNum": 19,
            "stepIdx": 19,
        }
    ) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 19 and bound["dispatch_activated"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["explicit_oh_bros"] is True


def test_r35_paused_completed_turn_dispatch_duplicate_cannot_hijack_later_unbound_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex R35 #2: a paused completed-turn dispatch fences its duplicate from Turn C."""
    repo = tmp_path / "r35-paused-duplicate"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r35-paused-duplicate"
    _completed_turn_4(paths, conversation, repo)  # Turn A completes at (4, 4).
    task_id = _record_task(paths, project_root=repo, state="prepared")
    dispatch_text = "/bros-review B"
    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def mid_scan() -> None:
        # Turn B opens on the paused dispatch's text, then completes at step 6.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": dispatch_text, "stepIdx": 5}
        ) == {}
        turn_b = _state(paths, conversation)
        assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
        # D1's Phase-1-published invocation 5 was transferred to Turn B, so Stop snapshots it.
        assert turn_b["max_invocation_num"] == 5 and turn_b["max_invocation_turn_seq"] == 2
        assert hooks_cmd.handle_stop(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 6}
        ) == {"decision": "allow"}
        completed_b = _state(paths, conversation)
        assert completed_b["turn_completed"] is True
        assert completed_b["completed_max_inv"] == 5 and completed_b["completed_max_step"] == 6

        # Text-less D2 opens unbound Turn C with Turn B's snapshot as its prior-turn floor.
        assert hooks_cmd.handle_pre_tool(
            {**_exec_call(conversation, repo, task_id), "stepIdx": 7}
        )["decision"] == "allow"
        turn_c = _state(paths, conversation)
        assert turn_c["turn_seq"] == 3 and turn_c["dispatch_activated"] is True
        assert turn_c["explicit_turn_hash"] is None
        assert turn_c["dispatch_prev_max_inv"] == 5 and turn_c["dispatch_prev_max_step"] == 6

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            mid_scan()
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    dispatch = {**_exec_call(conversation, repo, task_id),
                "lastUserInput": dispatch_text, "invocationNum": 5}
    # D1 pauses in Phase 2; resuming Phase 3 must reject it (Turn C already committed).
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    paused = _state(paths, conversation)
    assert paused["turn_seq"] == 3 and paused["turn_completed"] is False
    assert paused["dispatch_activated"] is True and paused["explicit_turn_hash"] is None
    assert paused["explicit_oh_bros"] is True

    # The duplicate D1 (invocation 5) is at Turn B's completed floor: it never binds Turn C.
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    rejected = _state(paths, conversation)
    assert rejected["turn_seq"] == 3 and rejected["dispatch_activated"] is True
    assert rejected["explicit_turn_hash"] is None and rejected["explicit_oh_bros"] is True

    # Turn C's real prompt (6, 8) is strictly newer than Turn B's floors and binds Turn C.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 6, "stepIdx": 8}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 3 and bound["dispatch_activated"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["explicit_oh_bros"] is True
    assert bound["max_invocation_num"] == 6 and bound["max_step_idx"] == 8


# ─────────────────────────────────────────────────────────────────────────────
# Round 36 blind-review regressions: turn_seq-0 completed dispatch + virgin sibling
# ─────────────────────────────────────────────────────────────────────────────


def test_r36_completed_turn_zero_dispatch_duplicate_cannot_hijack_later_unbound_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Grok+Codex R36 #1: a turn completed at `turn_seq == 0` still publishes D1's sequences."""
    repo = tmp_path / "r36-completed-turn-zero"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r36-completed-turn-zero"
    turn_a_text = "/bros-review turn A"
    dispatch_text = "/bros-review B"

    # A text-less live exec opens the virgin session's unbound dispatch turn; Turn A's prompt binds
    # it WITHOUT bumping `turn_seq`, and Stop completes Turn A while `turn_seq` is still 0.
    task_id = _record_task(paths, project_root=repo, state="running")
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "stepIdx": 4, "invocationNum": 4}
    )["decision"] == "allow"
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 0 and opened["dispatch_activated"] is True
    assert opened["explicit_oh_bros"] is True and opened["explicit_turn_hash"] is None
    assert opened["max_step_idx"] == 4 and opened["max_invocation_num"] == 4

    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "stepIdx": 4, "invocationNum": 4}
    ) == {}
    bound_a = _state(paths, conversation)
    assert bound_a["turn_seq"] == 0 and bound_a["dispatch_activated"] is False
    assert bound_a["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
    assert bound_a["explicit_oh_bros"] is True

    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {"decision": "allow"}
    completed_a = _state(paths, conversation)
    assert completed_a["turn_seq"] == 0 and completed_a["turn_completed"] is True
    assert completed_a["completed_seq"] == 1
    assert completed_a["completed_max_step"] == 4 and completed_a["completed_max_inv"] == 4

    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def mid_scan() -> None:
        # Turn B opens on D1's own prompt text at step 5 while D1 is paused in its Phase 2 scan.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": dispatch_text, "stepIdx": 5}
        ) == {}
        turn_b = _state(paths, conversation)
        assert turn_b["turn_seq"] == 1 and turn_b["turn_completed"] is False
        assert turn_b["explicit_oh_bros"] is True
        # D1's Phase-1-published invocation 5 was handed to Turn B and is owned by it.
        assert turn_b["max_invocation_num"] == 5
        assert turn_b["max_invocation_turn_seq"] == 1
        assert hooks_cmd.handle_stop(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 6}
        ) == {"decision": "allow"}
        completed_b = _state(paths, conversation)
        assert completed_b["turn_completed"] is True
        assert completed_b["completed_max_inv"] == 5 and completed_b["completed_max_step"] == 6

        # Text-less D2 opens unbound Turn C with Turn B's snapshot as its prior-turn floor.
        assert hooks_cmd.handle_pre_tool(
            {**_exec_call(conversation, repo, task_id), "stepIdx": 7}
        )["decision"] == "allow"
        turn_c = _state(paths, conversation)
        assert turn_c["turn_seq"] == 2 and turn_c["dispatch_activated"] is True
        assert turn_c["explicit_turn_hash"] is None and turn_c["explicit_oh_bros"] is True
        assert turn_c["dispatch_prev_max_inv"] == 5 and turn_c["dispatch_prev_max_step"] == 6

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            mid_scan()
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    dispatch = {**_exec_call(conversation, repo, task_id),
                "lastUserInput": dispatch_text, "invocationNum": 5}
    # D1 pauses in Phase 2 after publishing invocation 5 in Phase 1; resuming Phase 3 after Turn C
    # committed must reject it without rewriting Turn C.
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    resumed = _state(paths, conversation)
    assert resumed["turn_seq"] == 2 and resumed["turn_completed"] is False
    assert resumed["dispatch_activated"] is True and resumed["explicit_turn_hash"] is None
    assert resumed["explicit_oh_bros"] is True
    assert resumed["max_invocation_num"] == 5 and resumed["max_invocation_turn_seq"] == 1

    # The duplicate D1 carrying only invocation 5 sits at Turn B's completed floor: it never binds
    # Turn C (without the Phase-1 publication Turn C's floor stayed 4 and this hijacked it).
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    duplicate = _state(paths, conversation)
    assert duplicate["turn_seq"] == 2 and duplicate["dispatch_activated"] is True
    assert duplicate["explicit_turn_hash"] is None and duplicate["explicit_oh_bros"] is True
    assert duplicate["max_invocation_num"] == 5 and duplicate["max_invocation_turn_seq"] == 1
    assert _codex_decision(conversation) == "deny"

    # Turn C's real prompt (6, 8) is strictly newer than Turn B's floors and binds Turn C.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 6, "stepIdx": 8}
    ) == {}
    bound_c = _state(paths, conversation)
    assert bound_c["turn_seq"] == 2 and bound_c["dispatch_activated"] is False
    assert bound_c["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound_c["explicit_oh_bros"] is True
    assert bound_c["max_invocation_num"] == 6 and bound_c["max_step_idx"] == 8
    assert _codex_decision(conversation) == "deny"


def test_r36_virgin_session_out_of_order_sibling_never_blocks_first_explicit_prompt(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R36 #2: an out-of-order text-less sibling must not lock out Turn 1's prompt."""
    workspace = tmp_path / "r36-virgin-out-of-order"
    workspace.mkdir()
    conversation = "r36-virgin-out-of-order"
    prompt = "/bros-review"
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(workspace)}
    ) == {}
    started = _state(paths, conversation)
    assert started["turn_seq"] == 0 and started["explicit_oh_bros"] is False

    # A text-less sibling read arrives out of order at step 2, advancing the live counter.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(workspace),
            "stepIdx": 2,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    sibling = _state(paths, conversation)
    assert sibling["max_step_idx"] == 2 and sibling["max_step_turn_seq"] == 0
    assert sibling["turn_seq"] == 0 and sibling["explicit_oh_bros"] is False

    # The delayed FIRST prompt arrives with the older step 1: it still binds Turn 1 and keeps the
    # live counter (2) it does not own yet.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": prompt, "stepIdx": 1}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 1
    assert bound["explicit_oh_bros"] is True and bound["turn_completed"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt)
    assert bound["max_step_idx"] == 2 and bound["max_step_turn_seq"] == 1
    assert _codex_decision(conversation) == "deny"

    # Negative control: once Turn 1 is bound, an older sibling prompt is still stale and can never
    # switch the turn away from the first prompt.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(workspace),
         "lastUserInput": "other", "stepIdx": 1}
    ) == {}
    after = _state(paths, conversation)
    assert after["turn_seq"] == 1
    assert after["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt)
    assert after["explicit_oh_bros"] is True
    assert after["max_step_idx"] == 2 and after["max_step_turn_seq"] == 1
    assert _codex_decision(conversation) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 37 blind-review regressions: virgin paused dispatch + out-of-order sibling
# ─────────────────────────────────────────────────────────────────────────────


def test_r37_virgin_session_paused_dispatch_duplicate_cannot_hijack_next_unbound_turn(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex R37 #1: a paused dispatch on a virgin session publishes its sequences in Phase 1."""
    repo = tmp_path / "r37-virgin-paused-dispatch"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r37-virgin-paused-dispatch"
    turn_a_text = "/bros-review turn A"
    task_id = _record_task(paths, project_root=repo, state="running")

    # Promptless session: `turn_seq == 0`, no completed turn, no prior sequences.
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    started = _state(paths, conversation)
    assert started["turn_seq"] == 0 and started["turn_completed"] is False
    assert started["max_step_idx"] == -1 and started["max_invocation_num"] == -1

    real_discover = hooks_cmd._discover_dirty_core_files
    fired = [False]

    def mid_scan() -> None:
        # D1 paused in Phase 2 AFTER publishing invocation 5 on the virgin session.
        paused = _state(paths, conversation)
        assert paused["turn_seq"] == 0 and paused["max_invocation_num"] == 5
        assert paused["max_invocation_turn_seq"] == 0
        # Turn A binds D1's published invocation 5, then a clean text-less Stop snapshots it.
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "stepIdx": 5}
        ) == {}
        turn_a = _state(paths, conversation)
        assert turn_a["turn_seq"] == 1 and turn_a["turn_completed"] is False
        assert turn_a["max_invocation_num"] == 5 and turn_a["max_invocation_turn_seq"] == 1
        assert hooks_cmd.handle_stop(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 6}
        ) == {"decision": "allow"}
        completed_a = _state(paths, conversation)
        assert completed_a["turn_completed"] is True
        assert completed_a["completed_max_inv"] == 5 and completed_a["completed_max_step"] == 6

        # Text-less D2 opens unbound Turn 2 with Turn A's snapshot as its prior-turn floors.
        assert hooks_cmd.handle_pre_tool(
            {**_exec_call(conversation, repo, task_id), "stepIdx": 7}
        )["decision"] == "allow"
        turn_b = _state(paths, conversation)
        assert turn_b["turn_seq"] == 2 and turn_b["dispatch_activated"] is True
        assert turn_b["explicit_turn_hash"] is None and turn_b["explicit_oh_bros"] is True
        assert turn_b["dispatch_prev_max_inv"] == 5 and turn_b["dispatch_prev_max_step"] == 6

    def racing_discover(workspace_root: str | None, repo_top_out: list[Path] | None = None):
        if not fired[0]:
            fired[0] = True
            mid_scan()
        return real_discover(workspace_root, repo_top_out)

    monkeypatch.setattr(hooks_cmd, "_discover_dirty_core_files", racing_discover)
    dispatch = {**_exec_call(conversation, repo, task_id),
                "lastUserInput": turn_a_text, "invocationNum": 5}
    # D1 resumes Phase 3 after Turn 2 committed: it must be rejected without rewriting Turn 2.
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    resumed = _state(paths, conversation)
    assert resumed["turn_seq"] == 2 and resumed["turn_completed"] is False
    assert resumed["dispatch_activated"] is True and resumed["explicit_turn_hash"] is None
    assert resumed["max_invocation_num"] == 5 and resumed["max_invocation_turn_seq"] == 1

    # The duplicate D1 carrying only invocation 5 sits at Turn A's completed floor: it never binds
    # the unbound Turn 2 (without Phase-1 publication the floor stayed -1 and this hijacked it).
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    duplicate = _state(paths, conversation)
    assert duplicate["turn_seq"] == 2 and duplicate["dispatch_activated"] is True
    assert duplicate["explicit_turn_hash"] is None and duplicate["explicit_oh_bros"] is True
    assert duplicate["max_invocation_num"] == 5 and duplicate["max_invocation_turn_seq"] == 1

    # Turn 2's real prompt (6, 8) is strictly newer than Turn A's floors and binds it explicitly.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 6, "stepIdx": 8}
    ) == {}
    bound = _state(paths, conversation)
    assert bound["turn_seq"] == 2 and bound["dispatch_activated"] is False
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(NORMAL)
    assert bound["explicit_oh_bros"] is True
    assert bound["max_invocation_num"] == 6 and bound["max_step_idx"] == 8
    assert _codex_decision(conversation) == "deny"


def test_r37_cancelled_turn_out_of_order_textless_sibling_never_swallows_new_explicit_prompt(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R37 #2: a racing text-less sibling must not hide Turn B's newer distinct prompt."""
    repo = tmp_path / "r37-cancelled-out-of-order-sibling"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r37-cancelled-out-of-order-sibling"
    turn_a_text = "turn A normal prompt"
    turn_b_text = "/bros-review B"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    # Normal Turn A binds at (4, 4) and is cancelled without a Stop.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    turn_a = _state(paths, conversation)
    assert turn_a["turn_seq"] == 1 and turn_a["turn_completed"] is False
    assert turn_a["explicit_oh_bros"] is False
    assert turn_a["max_step_idx"] == 4 and turn_a["max_invocation_num"] == 4
    assert turn_a["bound_max_step"] == 4 and turn_a["bound_max_inv"] == 4

    # Turn B's text-less sibling read arrives first and races the LIVE step counter to 6.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 6,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    )["decision"] == "ask"
    sibling = _state(paths, conversation)
    assert sibling["turn_seq"] == 1 and sibling["max_step_idx"] == 6
    assert sibling["max_step_turn_seq"] == 1
    assert sibling["bound_max_step"] == 4
    assert hooks_cmd._is_stale_invocation(sibling, 5, turn_b_text, 5) is False

    # Turn B's distinct explicit prompt (5, 5) exceeds the prompt-bound floors: it opens Turn 2
    # even though the text-less sibling already advanced the live step counter past it.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is True and turn_b["dispatch_activated"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["max_step_idx"] == 6 and turn_b["max_step_turn_seq"] == 2
    assert turn_b["max_invocation_num"] == 5
    assert turn_b["turn_prev_max_step"] == 4 and turn_b["turn_prev_max_inv"] == 4
    assert _codex_decision(conversation) == "deny"

    # Negative controls: Turn A replays (equal or mixed) stay stale and never flip/bind Turn B.
    for seq in (
        {"invocationNum": 4, "stepIdx": 4},
        {"invocationNum": 4, "stepIdx": 5},
        {"invocationNum": 5, "stepIdx": 4},
    ):
        assert hooks_cmd._is_stale_invocation(
            turn_b, seq["invocationNum"], turn_a_text, seq["stepIdx"]
        ) is True
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, **seq}
        ) == {}
        rejected = _state(paths, conversation)
        assert rejected["turn_seq"] == 2
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        assert rejected["explicit_oh_bros"] is True
        assert rejected["max_step_idx"] == 6 and rejected["max_invocation_num"] == 5
    assert _codex_decision(conversation) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 38 blind-review regressions: equal-live sibling ownership, bound-floor persistence,
# and normal prompts carrying a strictly newer invocationNum.
# ─────────────────────────────────────────────────────────────────────────────


def _r38_cancelled_turn_a(
    paths: OhBrosPaths, conversation: str, repo: Path, prompt: str
) -> None:
    """Open a fresh session and cancel a normal turn A bound at (4, 4) without a Stop."""
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": prompt,
            "invocationNum": 4,
            "stepIdx": 4,
        }
    ) == {}
    turn_a = _state(paths, conversation)
    assert turn_a["turn_seq"] == 1 and turn_a["turn_completed"] is False
    assert turn_a["bound_max_step"] == 4 and turn_a["bound_max_inv"] == 4


@pytest.mark.parametrize(
    ("sibling", "prompt_seq", "edit_seq"),
    [
        # The racing text-less sibling publishes the SAME invocationNum as Turn B's prompt but a
        # newer step: `prior_bound_inv < inv == prior_live_inv` (Codex R38 #1).
        (
            {"invocationNum": 5, "stepIdx": 6},
            {"invocationNum": 5, "stepIdx": 5},
            {"invocationNum": 5, "stepIdx": 7},
        ),
        # Symmetric shape: the sibling publishes the SAME stepIdx as Turn B's prompt but a newer
        # invocationNum: `prior_bound_step < step == prior_live_step`.
        (
            {"invocationNum": 6, "stepIdx": 5},
            {"invocationNum": 5, "stepIdx": 5},
            {"invocationNum": 7, "stepIdx": 5},
        ),
    ],
)
def test_r38_equal_live_sibling_sequence_transfers_turn_ownership(
    paths: OhBrosPaths,
    tmp_path: Path,
    sibling: dict,
    prompt_seq: dict,
    edit_seq: dict,
) -> None:
    """Codex R38 #1: `bound < seq == live` still hands the racing sibling to the new turn."""
    label = f"{sibling['invocationNum']}-{sibling['stepIdx']}"
    repo = tmp_path / f"r38-equal-live-{label}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"r38-equal-live-{label}"
    turn_a_text = "turn A normal prompt"
    turn_b_text = "/bros-review turn B"
    _r38_cancelled_turn_a(paths, conversation, repo, turn_a_text)

    # Turn B's text-less sibling read races AHEAD of its prompt and publishes the exact same
    # sequence value the prompt itself will carry.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            **sibling,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["turn_seq"] == 1 and raced["explicit_oh_bros"] is False
    assert raced["max_step_idx"] == sibling["stepIdx"]
    assert raced["max_invocation_num"] == sibling["invocationNum"]
    assert raced["bound_max_step"] == 4 and raced["bound_max_inv"] == 4

    # Turn B's distinct explicit prompt carries the equal live sequence. `prior_bound <
    # seq <= prior_live` must treat the racing sibling as Turn B's, NOT the cancelled turn's.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            **prompt_seq,
        }
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is True
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["turn_prev_max_step"] == 4 and turn_b["turn_prev_max_inv"] == 4
    assert turn_b["max_step_turn_seq"] == 2 and turn_b["max_invocation_turn_seq"] == 2
    assert turn_b["bound_max_step"] == 5 and turn_b["bound_max_inv"] == 5

    # The same-turn edit is no longer fenced by the transferred sibling counter: it is tracked.
    assert hooks_cmd.handle_post_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            **edit_seq,
            "toolCall": {"name": "edit_file", "args": {"Path": "src/a.py"}},
        }
    ) == {}
    tracked = _state(paths, conversation)
    assert tracked["core_files"] == [hooks_cmd._normalize_root(str(repo / "src" / "a.py"))]
    assert tracked["edit_seq"] == 1


def test_r38_same_turn_bound_advance_is_persisted_and_fences_cancelled_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R38 #2: the same-turn `_record_bound_seqs` result must mark state changed."""
    repo = tmp_path / "r38-bound-advance"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r38-bound-advance"
    turn_a_text = "/bros-review turn A"
    turn_b_text = "please fix the bug"
    _r38_cancelled_turn_a(paths, conversation, repo, turn_a_text)

    # Explicit Turn A is cancelled without a Stop; normal Turn B opens at stepIdx 6 with NO
    # invocationNum.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            "stepIdx": 6,
        }
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["explicit_oh_bros"] is False
    assert turn_b["max_step_idx"] == 6 and turn_b["bound_max_step"] == 6
    assert turn_b["bound_max_inv"] == 4

    # A text-less sibling raises the LIVE invocation counter to 6; the bound floor stays 4.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "invocationNum": 6,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    advanced = _state(paths, conversation)
    assert advanced["max_invocation_num"] == 6 and advanced["bound_max_inv"] == 4

    # Turn B's own prompt-bearing read raises the BOUND floor to 6. The live counter does not
    # move, so only the `_record_bound_seqs` return value can mark this sync as changed.
    assert hooks_cmd.handle_pre_tool(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            "invocationNum": 6,
            "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
        }
    ) == {"decision": "ask"}
    persisted = _state(paths, conversation)
    assert persisted["max_invocation_num"] == 6
    assert persisted["bound_max_inv"] == 6

    # Turn A's delayed PreInvocation (invocation 5) must now be fenced. Without the persisted
    # bound floor (4) the explicit-command override re-opened the cancelled Turn A.
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_a_text,
            "invocationNum": 5,
        }
    ) == {}
    fenced = _state(paths, conversation)
    assert fenced["turn_seq"] == 2 and fenced["turn_completed"] is False
    assert fenced["explicit_oh_bros"] is False
    assert fenced["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert fenced["max_invocation_num"] == 6 and fenced["bound_max_inv"] == 6
    assert _codex_decision(conversation) == "ask"


@pytest.mark.parametrize(
    ("label", "sibling"),
    [
        ("step-only", {"stepIdx": 6}),
        ("inv-and-step", {"invocationNum": 5, "stepIdx": 6}),
    ],
)
def test_r38_normal_prompt_with_newer_invocation_uses_bound_override(
    paths: OhBrosPaths, tmp_path: Path, label: str, sibling: dict
) -> None:
    """Grok R38 #1: a genuinely newer distinct NORMAL prompt also uses the bound override."""
    repo = tmp_path / f"r38-normal-override-{label}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"r38-normal-override-{label}"
    turn_a_text = "/bros-orchestrate turn A"
    turn_b_text = "please fix the bug"

    def seed_cancelled_a_with_sibling(target: str) -> dict:
        _r38_cancelled_turn_a(paths, target, repo, turn_a_text)
        assert hooks_cmd.handle_pre_tool(
            {
                "conversationId": target,
                "workspaceRoot": str(repo),
                **sibling,
                "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}},
            }
        ) == {"decision": "ask"}
        return _state(paths, target)

    # Negative controls: a delayed NORMAL prompt at/below the prompt-bound floors is still
    # rejected even though its step exceeds the earlier turn's stale live step floor.
    for delayed_seq in (
        {"invocationNum": 4, "stepIdx": 4},
        {"invocationNum": 4, "stepIdx": 5},
    ):
        delayed_conversation = f"{conversation}-delayed-{delayed_seq['stepIdx']}"
        cancelled = seed_cancelled_a_with_sibling(delayed_conversation)
        assert cancelled["turn_seq"] == 1 and cancelled["explicit_oh_bros"] is True
        assert hooks_cmd.handle_pre_invocation(
            {
                "conversationId": delayed_conversation,
                "workspaceRoot": str(repo),
                "lastUserInput": "delayed normal prompt",
                **delayed_seq,
            }
        ) == {}
        rejected = _state(paths, delayed_conversation)
        assert rejected["turn_seq"] == 1 and rejected["turn_completed"] is False
        assert rejected["explicit_oh_bros"] is True
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
        assert _codex_decision(delayed_conversation) == "deny"

    # Turn B's normal prompt (5, 5) is strictly newer than the prompt-bound (4, 4): it may
    # downgrade the cancelled explicit turn even though the sibling advanced the live counters.
    seed_cancelled_a_with_sibling(conversation)
    assert hooks_cmd.handle_pre_invocation(
        {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": turn_b_text,
            "invocationNum": 5,
            "stepIdx": 5,
        }
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["turn_prev_max_step"] == 4 and turn_b["turn_prev_max_inv"] == 4
    assert _codex_decision(conversation) == "ask"


# ─────────────────────────────────────────────────────────────────────────────
# Round 39 blind-review regressions: cross-dimension sibling transfer, persisted bound
# floors for out-of-order same-turn prompts, and legacy ownerless completed floors.
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("sibling", "prompt_seq", "turn_b_text"),
    [
        # The sibling read advances BOTH dimensions; Turn B's NORMAL prompt omits stepIdx.
        # `inv_transferred` proves the step also belongs to Turn B (Codex R39 #1).
        ({"invocationNum": 5, "stepIdx": 6}, {"invocationNum": 5}, NORMAL),
        # Symmetric shape: the sibling advances both, while Turn B's EXPLICIT prompt omits
        # invocationNum. `step_transferred` proves the invocation also belongs to Turn B.
        ({"invocationNum": 6, "stepIdx": 5}, {"stepIdx": 5}, "/bros-review turn B"),
    ],
)
def test_r39_cross_dimension_sibling_transfer_hands_both_counters_to_new_turn(
    paths: OhBrosPaths,
    tmp_path: Path,
    sibling: dict,
    prompt_seq: dict,
    turn_b_text: str,
) -> None:
    """Codex R39 #1: an omitted dimension is still transferred when the sibling proves Turn B."""
    label = f"{sibling['invocationNum']}-{sibling['stepIdx']}"
    repo = tmp_path / f"r39-cross-dimension-{label}"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = f"r39-cross-dimension-{label}"
    turn_a_text = "/bros-orchestrate turn A"
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # Explicit Turn A binds at (4, 4) and is cancelled without a Stop.
    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    turn_a = _state(paths, conversation)
    assert turn_a["turn_seq"] == 1 and turn_a["turn_completed"] is False
    assert turn_a["bound_max_step"] == 4 and turn_a["bound_max_inv"] == 4

    # Turn B's text-less sibling read races BOTH live counters past Turn A's bound floors.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), **sibling,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["turn_seq"] == 1
    assert raced["max_step_idx"] == sibling["stepIdx"]
    assert raced["max_invocation_num"] == sibling["invocationNum"]
    assert raced["bound_max_step"] == 4 and raced["bound_max_inv"] == 4

    # Turn B's prompt omits one dimension. The transferred dimension proves the omitted one also
    # belongs to Turn B, so BOTH prior-turn floors stay at Turn A's final (4, 4) and both racing
    # counters are re-tagged to Turn 2.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, **prompt_seq}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["turn_prev_max_step"] == 4 and turn_b["turn_prev_max_inv"] == 4
    assert turn_b["max_step_turn_seq"] == 2 and turn_b["max_invocation_turn_seq"] == 2

    # A live exec (5, 5) exceeds BOTH prior-turn floors and activates Turn B cleanly.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["turn_completed"] is False
    assert activated["explicit_oh_bros"] is True
    assert activated["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert activated["turn_prev_max_step"] == 4 and activated["turn_prev_max_inv"] == 4
    assert _codex_decision(conversation) == "deny"

    # Turn A's own final (4, 4) stays fenced out of the activated Turn B.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 4, "stepIdx": 4}
    )["decision"] == "allow"
    replayed = _state(paths, conversation)
    assert replayed["turn_seq"] == 2 and replayed["explicit_turn_hash"] == activated["explicit_turn_hash"]


def test_r39_out_of_order_prompt_records_bound_floor_and_fences_delayed_prompt(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R39 #2: an out-of-order same-turn prompt read persists the bound invocation floor."""
    repo = tmp_path / "r39-out-of-order-bound-floor"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r39-out-of-order-bound-floor"
    turn_a_text = "turn A normal prompt"
    turn_b_text = "turn B normal prompt"

    # Cancelled normal Turn A at (4, 4), then Turn B opens at step 5 with NO invocationNum.
    _r38_cancelled_turn_a(paths, conversation, repo, turn_a_text)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["explicit_oh_bros"] is False
    assert turn_b["bound_max_step"] == 5 and turn_b["bound_max_inv"] == 4

    def race_sibling(target: str) -> dict:
        # A text-less sibling races the LIVE counters to (6, 8) before B's prompt-bearing read.
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": target, "workspaceRoot": str(repo),
             "invocationNum": 6, "stepIdx": 8,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        raced = _state(paths, target)
        assert raced["max_invocation_num"] == 6 and raced["max_step_idx"] == 8
        assert raced["bound_max_inv"] == 4 and raced["bound_max_step"] == 5
        return raced

    # Step 4: B's own prompt-bearing read is out of order in the step dimension (7 < 8). It must
    # not be discarded: it publishes BOTH prompt-bound floors (invocation 6 and step 7).
    race_sibling(conversation)
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    out_of_order = _state(paths, conversation)
    assert out_of_order["max_invocation_num"] == 6 and out_of_order["max_step_idx"] == 8
    assert out_of_order["bound_max_inv"] == 6 and out_of_order["bound_max_step"] == 7
    assert hooks_cmd._exceeds_bound_floors(out_of_order, 5, None) is False

    # Step 5: a delayed NORMAL Turn A prompt at invocation 5 is below the live invocation 6 AND
    # below the recorded bound floor: it never opens a third turn.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    rejected = _state(paths, conversation)
    assert rejected["turn_seq"] == 2 and rejected["turn_completed"] is False
    assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert rejected["explicit_oh_bros"] is False
    assert rejected["max_invocation_num"] == 6 and rejected["max_step_idx"] == 8
    assert _codex_decision(conversation) == "ask"

    # Control WITHOUT step 4: the bound invocation floor stays 4 (`_exceeds_bound_floors` is True),
    # so only `5 < max_invocation_num == 6` can reject the same delayed normal prompt.
    control = f"{conversation}-control"
    _r38_cancelled_turn_a(paths, control, repo, turn_a_text)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": control, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 5}
    ) == {}
    control_before = race_sibling(control)
    assert control_before["bound_max_inv"] == 4
    assert hooks_cmd._exceeds_bound_floors(control_before, 5, None) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": control, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    control_state = _state(paths, control)
    assert control_state["turn_seq"] == 2
    assert control_state["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert control_state["max_invocation_num"] == 6


def test_r39_legacy_ownerless_completed_floor_rejects_prior_turn_replay(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Grok R39 #1: a pre-`completed_max_*` open legacy session backfills fail-closed floors."""
    repo = tmp_path / "r39-legacy-ownerless-floor"
    repo.mkdir()
    conversation = "r39-legacy-ownerless-floor"
    task_id = _record_task(paths, project_root=repo, state="prepared")
    legacy = _session_file(paths, conversation)
    legacy.parent.mkdir(parents=True, exist_ok=True)
    legacy.write_text(
        json.dumps(
            {
                "started_at": "2020-01-01T00:00:00+00:00",
                "core_files": [],
                # Turn 1 completed at (4, 4); Turn 2 is open at (4, 4) in a pre-`completed_max_*`
                # session that never bound its live counter to an owner.
                "turn_seq": 2,
                "completed_seq": 1,
                "turn_completed": False,
                "explicit_oh_bros": False,
                "max_step_idx": 4,
                "max_invocation_num": 4,
            }
        ),
        encoding="utf-8",
    )

    loaded = hooks_cmd._read_session(legacy)
    assert loaded["completed_max_step"] == 4 and loaded["completed_max_inv"] == 4
    assert loaded["max_step_turn_seq"] == 1 and loaded["max_invocation_turn_seq"] == 1
    assert loaded["turn_prev_max_step"] == 4 and loaded["turn_prev_max_inv"] == 4
    assert loaded["bound_max_step"] == 4 and loaded["bound_max_inv"] == 4

    # Turn 1's final (4, 4) replay must never activate the open Turn 2.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 4, "stepIdx": 4}
    )["decision"] == "allow"
    rejected = _state(paths, conversation)
    assert rejected["turn_seq"] == 2 and rejected["turn_completed"] is False
    assert rejected["explicit_oh_bros"] is False
    assert rejected["max_step_idx"] == 4 and rejected["max_invocation_num"] == 4
    assert _codex_decision(conversation) == "ask"

    # A genuinely newer (5, 5) exceeds the fail-closed completed floors and activates Turn 2.
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["explicit_oh_bros"] is True
    assert activated["max_step_idx"] == 5 and activated["max_invocation_num"] == 5
    assert _codex_decision(conversation) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 40 blind-review regressions: out-of-order same-turn prompt reads publish the
# LIVE counters too, prior-turn floors never regress, and step-only normal prompts
# use the symmetric bound-floor override.
# ─────────────────────────────────────────────────────────────────────────────


def test_r40_out_of_order_prompt_read_advances_live_invocation_counter(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R40 #1: the still-open recovery branch must publish the LIVE invocation counter."""
    repo = tmp_path / "r40-out-of-order-live-counter"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r40-out-of-order-live-counter"
    turn_a_text = "turn A normal prompt"
    turn_b_text = "/bros-review turn B"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    # Explicit Turn B opens from the step dimension alone: (None, 6).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 6}
    ) == {}
    open_b = _state(paths, conversation)
    assert open_b["turn_seq"] == 2 and open_b["explicit_oh_bros"] is True
    assert open_b["max_invocation_num"] == 4 and open_b["bound_max_inv"] == 4

    # A text-less sibling read races the LIVE step counter to 8 before B's own prompt read.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["max_step_idx"] == 8 and raced["bound_max_step"] == 6
    assert raced["max_invocation_num"] == 4 and raced["bound_max_inv"] == 4

    # B's own prompt-bearing read is out of order in the step dimension (7 < 8): it must publish
    # BOTH bound floors and ALSO raise the LIVE invocation counter to 6 for Turn 2.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    recovered = _state(paths, conversation)
    assert recovered["bound_max_inv"] == 6 and recovered["bound_max_step"] == 7
    assert recovered["max_step_idx"] == 8
    assert recovered["max_invocation_num"] == 6
    assert recovered["max_invocation_turn_seq"] == 2

    # Delayed normal Turn A at invocation 5 is below the raised LIVE counter: it is stale and can
    # never open a third turn over B (5 < 6). Pre-fix the live counter stayed at 4 and accepted it.
    assert hooks_cmd._is_stale_invocation(recovered, 5, turn_a_text) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    final = _state(paths, conversation)
    assert final["turn_seq"] == 2 and final["turn_completed"] is False
    assert final["explicit_oh_bros"] is True
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["max_invocation_num"] == 6 and final["max_step_idx"] == 8
    assert _codex_decision(conversation) == "deny"

    # Negative control: an event still at/below the prompt-bound floors is rejected as well.
    assert hooks_cmd._exceeds_bound_floors(final, 5, 5) is False
    assert hooks_cmd._is_stale_invocation(final, 5, "delayed normal prompt", 5) is True


def test_r40_turn_prev_step_floor_never_regresses_across_turn_switches(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R40 #2: a later turn switch must never LOWER the prior-turn step floor."""
    repo = tmp_path / "r40-turn-prev-floor-monotonic"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r40-turn-prev-floor-monotonic"
    turn_a_text = "/bros-review turn A"
    turn_c_text = "normal turn C"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    # A text-less sibling read advances ONLY the live step counter to 5.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 5,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    # Normal Turn B opens from the invocation dimension alone: (6, None) -> prior step floor 5.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 6}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_prev_max_step"] == 5
    assert turn_b["turn_prev_max_inv"] == 5

    # B's text-less sibling read races both live counters ahead: (7, 8).
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 7, "stepIdx": 8,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    # Normal Turn C opens from the invocation dimension alone: (7, None). The omitted step must
    # keep B's prior step floor (5), never regress to A's older prompt-bound step (4).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_c_text, "invocationNum": 7}
    ) == {}
    turn_c = _state(paths, conversation)
    assert turn_c["turn_seq"] == 3 and turn_c["explicit_oh_bros"] is False
    assert turn_c["turn_prev_max_step"] == 5
    assert turn_c["turn_prev_max_inv"] == 6
    assert hooks_cmd._exceeds_turn_floors(turn_c, None, 5) is False

    # Replaying explicit Turn A at step 5 (`<= 5`) stays stale and never opens Turn 4.
    assert hooks_cmd._is_stale_invocation(turn_c, None, turn_a_text, 5) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "stepIdx": 5}
    ) == {}
    final = _state(paths, conversation)
    assert final["turn_seq"] == 3
    assert final["explicit_oh_bros"] is False
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_c_text)
    assert final["turn_prev_max_step"] == 5
    assert final["max_step_idx"] == 8 and final["max_invocation_num"] == 7
    assert _codex_decision(conversation) == "ask"


def test_r40_step_only_normal_prompt_uses_symmetric_bound_override(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R40 #3: a step-only normal prompt at/above the live step uses the bound override."""
    repo = tmp_path / "r40-step-only-bound-override"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r40-step-only-bound-override"
    turn_a_text = "/bros-review turn A"
    turn_b_text = "normal turn B"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    # A text-less sibling read races BOTH live counters ahead: (6, 5).
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 5,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["max_invocation_num"] == 6 and raced["max_step_idx"] == 5
    assert raced["bound_max_inv"] == 4 and raced["bound_max_step"] == 4

    # Turn B's NORMAL prompt carries only step 5 (no invocationNum). Without the symmetric
    # step-only override it is misread as a stale same-live-step replay of Turn A and rejected.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["turn_prev_max_step"] == 4 and turn_b["turn_prev_max_inv"] == 4
    assert turn_b["max_step_turn_seq"] == 2 and turn_b["max_invocation_turn_seq"] == 2
    assert turn_b["max_invocation_num"] == 6 and turn_b["max_step_idx"] == 5
    assert _codex_decision(conversation) == "ask"

    # Negative controls: delayed step-only normal prompts BELOW the live step (2 < 5) and mixed
    # replays at/below the prompt-bound floors (4 <= 4) stay strictly rejected.
    for seq in ({"stepIdx": 2}, {"invocationNum": 4, "stepIdx": 4}):
        current = _state(paths, conversation)
        assert hooks_cmd._is_stale_invocation(
            current, seq.get("invocationNum"), "delayed normal prompt", seq["stepIdx"]
        ) is True
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": "delayed normal prompt", **seq}
        ) == {}
        rejected = _state(paths, conversation)
        assert rejected["turn_seq"] == 2
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        assert rejected["explicit_oh_bros"] is False
        assert rejected["max_step_idx"] == 5 and rejected["max_invocation_num"] == 6
    assert _codex_decision(conversation) == "ask"


# ─────────────────────────────────────────────────────────────────────────────
# Round 41 blind-review regressions: a step-only bound override must still apply when the
# prompt also carries a valid invocationNum, and a still-open turn's own out-of-order
# PreInvocation must publish its newer bound floors.
# ─────────────────────────────────────────────────────────────────────────────


def test_r41_step_only_override_accepts_extra_invocation_num(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R41 #1: an extra valid `invocationNum` never disables the step bound override."""
    repo = tmp_path / "r41-step-override-extra-inv"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r41-step-override-extra-inv"
    turn_a_text = "/bros-review turn A"
    turn_b_text = "normal turn B"

    def seed_cancelled_a_with_sibling(target: str) -> dict:
        assert hooks_cmd.handle_session_start(
            {"conversationId": target, "workspaceRoot": str(repo)}
        ) == {}
        # Explicit Turn A opens from the step dimension alone: (None, 4).
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": target, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "stepIdx": 4}
        ) == {}
        opened = _state(paths, target)
        assert opened["turn_seq"] == 1 and opened["explicit_oh_bros"] is True
        assert opened["bound_max_step"] == 4 and opened["bound_max_inv"] == -1
        # A text-less sibling read races BOTH live counters ahead to (5, 5).
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": target, "workspaceRoot": str(repo),
             "invocationNum": 5, "stepIdx": 5,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        raced = _state(paths, target)
        assert raced["turn_seq"] == 1 and raced["explicit_oh_bros"] is True
        assert raced["max_invocation_num"] == 5 and raced["max_step_idx"] == 5
        assert raced["bound_max_inv"] == -1 and raced["bound_max_step"] == 4
        return raced

    # Turn B's normal prompt carries a VALID invocationNum (5) alongside step 5. The step
    # bound-floor override must still apply (pre-fix it was gated on `inv_num is None`), so the
    # prompt switches cleanly to normal Turn B instead of being rejected as a stale replay.
    raced = seed_cancelled_a_with_sibling(conversation)
    assert hooks_cmd._is_stale_invocation(raced, 5, turn_b_text, 5) is False
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["max_invocation_num"] == 5 and turn_b["max_step_idx"] == 5
    assert _codex_decision(conversation) == "ask"

    # Negative controls: delayed prompts with an OLD invocationNum or a step below the live
    # counter stay strictly rejected even though the sibling advanced the live counters.
    for label, seq in (
        ("old-inv", {"invocationNum": 4, "stepIdx": 5}),
        ("old-step", {"stepIdx": 2}),
    ):
        control = f"{conversation}-{label}"
        current = seed_cancelled_a_with_sibling(control)
        assert hooks_cmd._is_stale_invocation(
            current, seq.get("invocationNum"), "delayed normal prompt", seq["stepIdx"]
        ) is True
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": control, "workspaceRoot": str(repo),
             "lastUserInput": "delayed normal prompt", **seq}
        ) == {}
        rejected = _state(paths, control)
        assert rejected["turn_seq"] == 1 and rejected["turn_completed"] is False
        assert rejected["explicit_oh_bros"] is True
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
        assert rejected["max_invocation_num"] == 5 and rejected["max_step_idx"] == 5
        assert _codex_decision(control) == "deny"


def test_r41_open_turn_out_of_order_pre_invocation_records_bound_floors(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R41 #2: a still-open turn's out-of-order PreInvocation publishes its newer bounds."""
    repo = tmp_path / "r41-out-of-order-pre-invocation"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r41-out-of-order-pre-invocation"
    turn_a_text = "normal turn A"
    turn_b_text = "/bros-review turn B"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    # Normal Turn A binds at (4, 4) and is cancelled without a Stop.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    # Explicit Turn B opens from the step dimension alone: (None, 6).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 6}
    ) == {}
    open_b = _state(paths, conversation)
    assert open_b["turn_seq"] == 2 and open_b["explicit_oh_bros"] is True
    assert open_b["max_invocation_num"] == 4 and open_b["bound_max_inv"] == 4
    assert open_b["max_step_idx"] == 6 and open_b["bound_max_step"] == 6

    # A text-less sibling read races the LIVE step counter to 8 before B's own PreInvocation.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["max_step_idx"] == 8 and raced["bound_max_step"] == 6
    assert raced["max_invocation_num"] == 4 and raced["bound_max_inv"] == 4

    # B's own PreInvocation is out of order in the step dimension (7 < 8) but is newer in the
    # invocation dimension (6 > 4): it is above every prior-turn floor and advances live/bound
    # evidence, so it must be recorded rather than rejected as a stale replay.
    assert hooks_cmd._is_stale_invocation(raced, 6, turn_b_text, 7) is False
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 6, "stepIdx": 7}
    ) == {}
    recovered = _state(paths, conversation)
    assert recovered["turn_seq"] == 2 and recovered["turn_completed"] is False
    assert recovered["explicit_oh_bros"] is True
    assert recovered["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert recovered["max_invocation_num"] == 6
    assert recovered["max_invocation_turn_seq"] == 2
    assert recovered["max_step_idx"] == 8 and recovered["max_step_turn_seq"] == 2
    assert recovered["bound_max_inv"] == 6 and recovered["bound_max_step"] == 7

    # Delayed normal Turn A at invocation 5 is below the recorded bound/live invocation floor:
    # it is stale and can never downgrade the explicit Turn B.
    assert hooks_cmd._is_stale_invocation(recovered, 5, turn_a_text) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    final = _state(paths, conversation)
    assert final["turn_seq"] == 2 and final["turn_completed"] is False
    assert final["explicit_oh_bros"] is True
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["max_invocation_num"] == 6 and final["max_step_idx"] == 8
    assert final["bound_max_inv"] == 6 and final["bound_max_step"] == 7
    assert _codex_decision(conversation) == "deny"

    # Pure stale same-hash replays that advance NO sequence evidence stay strictly rejected.
    for seq in (
        {"invocationNum": 4, "stepIdx": 4},
        {"invocationNum": 6, "stepIdx": 7},
    ):
        assert hooks_cmd._is_stale_invocation(
            final, seq["invocationNum"], turn_b_text, seq["stepIdx"]
        ) is True


# ─────────────────────────────────────────────────────────────────────────────
# Round 42 blind-review regressions: one unified bound-floor override for distinct
# normal prompts, out-of-order text-less advancing-counter recovery (open and
# completed turns), and the shared virgin-session prompt bypass.
# ─────────────────────────────────────────────────────────────────────────────


def test_r42_unified_normal_bound_override_crosses_racing_live_counters(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R42 #1: either PROMPT-BOUND dimension can authorize a distinct normal prompt."""
    repo = tmp_path / "r42-unified-bound-override"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r42-unified-bound-override"
    turn_a_text = "/bros-review turn A"
    turn_b_text = "normal turn B"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    # Explicit Turn A opens from the step dimension alone: (None, 4).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "stepIdx": 4}
    ) == {}
    # A's text-less sibling read races BOTH live counters ahead to (5, 6).
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 5, "stepIdx": 6,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["turn_seq"] == 1 and raced["explicit_oh_bros"] is True
    assert raced["max_invocation_num"] == 5 and raced["max_step_idx"] == 6
    assert raced["bound_max_inv"] == -1 and raced["bound_max_step"] == 4

    # Turn B's normal prompt at (5, 5): invocation sits at the LIVE counter and the step is
    # strictly above the PROMPT-BOUND floor (4) but below the sibling-advanced live step (6).
    # The unified override must accept it through the step bound floor even though
    # `bound_max_inv == -1` (pre-fix the invocation branch required `bound_max_inv >= 0`).
    assert hooks_cmd._is_stale_invocation(raced, 5, turn_b_text, 5) is False
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    turn_b = _state(paths, conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["explicit_oh_bros"] is False
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert turn_b["max_invocation_num"] == 5 and turn_b["max_step_idx"] == 6
    assert _codex_decision(conversation) == "ask"

    # Negative controls on the same raced bound floors (-1, 4) / live (5, 6): an invocation
    # below the live counter, a step below the live step, a completely disjoint dimension
    # (no bound floor for the only provided dimension), and at/below-bound replays stay stale.
    controls = (
        (4, 5),      # invocation below the live counter
        (4, 6),      # invocation below the live counter with an at-live step
        (None, 5),   # step-only below the live step
        (5, None),   # disjoint: no PROMPT-BOUND invocation floor authorizes the override
        (None, 4),   # step replay at the prompt-bound floor
        (5, 4),      # step replay below the live step
    )
    for inv_num, step_idx in controls:
        assert hooks_cmd._is_stale_invocation(
            raced, inv_num, "delayed normal prompt", step_idx
        ) is True

    # The same controls are rejected end-to-end and never open Turn C.
    for inv_num, step_idx in ((4, 5), (None, 5), (5, 4)):
        payload: dict = {
            "conversationId": conversation,
            "workspaceRoot": str(repo),
            "lastUserInput": "delayed normal prompt",
            "stepIdx": step_idx,
        }
        if inv_num is not None:
            payload["invocationNum"] = inv_num
        assert hooks_cmd.handle_pre_invocation(payload) == {}
        rejected = _state(paths, conversation)
        assert rejected["turn_seq"] == 2
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        assert rejected["explicit_oh_bros"] is False
        assert rejected["max_invocation_num"] == 5 and rejected["max_step_idx"] == 6
    assert _codex_decision(conversation) == "ask"


def test_r42_textless_out_of_order_advancing_recovery_open_and_completed(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R42 #2: a text-less out-of-order sibling still publishes the counter it advances."""
    repo = tmp_path / "r42-textless-advancing-recovery"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    turn_a_text = "normal turn A"
    turn_b_text = "/bros-review turn B"

    def seed_open_b(conversation: str) -> dict:
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
        ) == {}
        # Explicit Turn B opens from the step dimension alone: (None, 6).
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_b_text, "stepIdx": 6}
        ) == {}
        # B's text-less sibling read races the LIVE step counter to 8 before B's own read.
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        raced = _state(paths, conversation)
        assert raced["turn_seq"] == 2 and raced["max_step_idx"] == 8
        assert raced["max_invocation_num"] == 4 and raced["bound_max_inv"] == 4
        return raced

    def assert_open_b_recovered(conversation: str) -> dict:
        recovered = _state(paths, conversation)
        assert recovered["turn_seq"] == 2 and recovered["turn_completed"] is False
        assert recovered["max_invocation_num"] == 6
        assert recovered["max_invocation_turn_seq"] == 2
        assert recovered["max_step_idx"] == 8 and recovered["max_step_turn_seq"] == 2
        assert recovered["bound_max_inv"] == 4 and recovered["bound_max_step"] == 6
        # Delayed normal Turn A at invocation 5 is now below B's recovered live counter (6):
        # it is stale and can never open a third turn over B.
        assert hooks_cmd._is_stale_invocation(recovered, 5, turn_a_text) is True
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 5}
        ) == {}
        final = _state(paths, conversation)
        assert final["turn_seq"] == 2 and final["turn_completed"] is False
        assert final["explicit_oh_bros"] is True
        assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        assert final["max_invocation_num"] == 6 and final["max_step_idx"] == 8
        assert _codex_decision(conversation) == "deny"
        return final

    # Non-shell path: the text-less branch in `_sync_explicit_turn_state` must publish the counter.
    conversation = "r42-textless-advancing-open"
    seed_open_b(conversation)
    # B's text-less sequenced sibling is out of order in the step dimension (7 < 8) but strictly
    # advances the invocation counter (6 > 4). Pre-fix `_is_stale_seq` dropped it entirely, so the
    # live invocation counter stayed at 4 and a delayed normal Turn A could hijack B.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    final = assert_open_b_recovered(conversation)

    # Negative controls: a duplicate/non-advancing text-less sibling and a prior-turn replay
    # must never mutate the recovered live counters.
    for seq in (
        {"invocationNum": 6, "stepIdx": 7},   # duplicate: no dimension strictly advances
        {"invocationNum": 6, "stepIdx": 8},   # equal to both live counters
        {"invocationNum": 4, "stepIdx": 4},   # replay at the PRIOR turn's floors
    ):
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), **seq,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        assert _state(paths, conversation) == final

    # Direct-CLI path: `_current_turn_is_explicit` must publish the same out-of-order counter,
    # keep denying the still-open explicit turn, and still reject a delayed normal Turn A.
    cli_conversation = "r42-textless-advancing-open-cli"
    seed_open_b(cli_conversation)
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": cli_conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"] == "deny"
    cli_recovered = _state(paths, cli_conversation)
    assert cli_recovered["max_invocation_num"] == 6
    assert cli_recovered["max_invocation_turn_seq"] == 2
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": cli_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    assert _state(paths, cli_conversation) == cli_recovered

    # ── Post-completion variant: the same out-of-order recovery must also publish live counters
    # for a finished turn (still fenced by `completed_max_*`, never by the racing live counter).
    completed_conversation = "r42-textless-advancing-completed"
    assert hooks_cmd.handle_session_start(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 6}
    ) == {}
    assert hooks_cmd.handle_stop(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo)}
    ) == {"decision": "allow"}
    completed = _state(paths, completed_conversation)
    assert completed["turn_completed"] is True
    assert completed["completed_max_inv"] == 4 and completed["completed_max_step"] == 6

    # A post-completion step-only sibling advances only the live step counter.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo), "stepIdx": 8,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    stepped = _state(paths, completed_conversation)
    assert stepped["max_step_idx"] == 8 and stepped["max_invocation_num"] == 4

    # The out-of-order sibling's step (7) is below the live step (8) but above the COMPLETED
    # floor (6); its invocation (6) strictly advances. Pre-fix it was dropped and max_inv stayed 4.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": completed_conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"] == "ask"
    advanced = _state(paths, completed_conversation)
    assert advanced["max_invocation_num"] == 6
    assert advanced["max_invocation_turn_seq"] == 2
    assert advanced["max_step_idx"] == 8
    assert advanced["turn_completed"] is True
    assert advanced["completed_max_inv"] == 4 and advanced["completed_max_step"] == 6

    # Post-completion controls: a duplicate, a `<= completed_max_inv` replay, and a
    # `<= completed_max_step` replay all stay no-ops.
    before_completed_controls = _state(paths, completed_conversation)
    for seq in (
        {"invocationNum": 6, "stepIdx": 7},   # duplicate: no live counter advances
        {"invocationNum": 4, "stepIdx": 7},   # invocation replay at the completed floor
        {"invocationNum": 5, "stepIdx": 6},   # step replay at the completed floor
    ):
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": completed_conversation, "workspaceRoot": str(repo), **seq,
             "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
        )["decision"] == "ask"
        assert _state(paths, completed_conversation) == before_completed_controls


def test_r42_virgin_session_prompt_bypass_binds_first_turn_after_textless_step(
    paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Codex R42 #3: `_sync_explicit_turn_state` shares the virgin-session prompt bypass."""
    repo = tmp_path / "r42-virgin-prompt-bypass"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    prompt = "/bros-review virgin turn"
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda self, **kw: [])

    def seed_virgin(conversation: str) -> None:
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        # An out-of-order text-less sibling read advances the live step before any turn binds.
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 2,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        seeded = _state(paths, conversation)
        assert seeded["turn_seq"] == 0 and seeded["completed_seq"] == 0
        assert seeded["turn_completed"] is False and seeded["explicit_turn_hash"] is None
        assert seeded["prev_turn_hash"] is None and seeded["recent_turn_hashes"] == []
        assert seeded["max_step_idx"] == 2 and seeded["max_step_turn_seq"] == 0

    def assert_bound(conversation: str, *, completed: bool) -> None:
        bound = _state(paths, conversation)
        assert bound["turn_seq"] == 1
        assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt)
        assert bound["explicit_oh_bros"] is True
        # Turn 1 inherits the virgin session's step ownership while preserving the live value.
        assert bound["max_step_idx"] == 2 and bound["max_step_turn_seq"] == 1
        assert bound["bound_max_step"] == (2 if completed else 1)
        assert bound["turn_completed"] is completed
        assert hooks_cmd._is_virgin_session(bound) is False
        # Once bound (completed or not) the step-1 prompt is a stale replay, not a fresh turn.
        assert hooks_cmd._is_stale_invocation(bound, None, prompt, 1) is True
        before = _state(paths, conversation)
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 1,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        assert _state(paths, conversation) == before

    # PreToolUse (non-shell) with the first prompt.
    pre_tool_conversation = "r42-virgin-pre-tool"
    seed_virgin(pre_tool_conversation)
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": pre_tool_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 1,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    assert_bound(pre_tool_conversation, completed=False)

    # PreToolUse (direct CLI) with the first prompt: it binds AND becomes explicit, so it denies.
    cli_conversation = "r42-virgin-pre-tool-cli"
    seed_virgin(cli_conversation)
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": cli_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 1,
         "toolCall": {"name": "run_command", "args": {"CommandLine": "codex --version"}}}
    )["decision"] == "deny"
    assert_bound(cli_conversation, completed=False)

    # PostToolUse with the first prompt.
    post_tool_conversation = "r42-virgin-post-tool"
    seed_virgin(post_tool_conversation)
    assert hooks_cmd.handle_post_tool(
        {"conversationId": post_tool_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 1,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {}
    assert_bound(post_tool_conversation, completed=False)
    post_state = _state(paths, post_tool_conversation)
    assert post_state["core_files"] == []
    assert post_state["edit_seq"] == 0
    assert post_state["seen_dirty_fingerprints"] == {}
    assert post_state["edit_workspaces"] == []

    # A prompt-carrying SessionStart on the virgin session binds it too.
    session_conversation = "r42-virgin-session-start"
    seed_virgin(session_conversation)
    started = hooks_cmd.handle_session_start(
        {"conversationId": session_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 1}
    )
    assert "injectSteps" in started
    assert_bound(session_conversation, completed=False)

    # A prompt-carrying Stop on the virgin session binds Turn 1, but the step-1 prompt trails the
    # text-less sibling's live step 2: binding it must NOT also complete the still-open turn.
    stop_conversation = "r42-virgin-stop"
    seed_virgin(stop_conversation)
    assert hooks_cmd.handle_stop(
        {"conversationId": stop_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 1}
    ) == {"decision": "allow"}
    assert_bound(stop_conversation, completed=False)
    stale_bound = _state(paths, stop_conversation)
    assert stale_bound["turn_seq"] == 1 and stale_bound["explicit_oh_bros"] is True
    assert stale_bound["bound_max_step"] == 1 and stale_bound["max_step_idx"] == 2
    assert stale_bound["turn_completed"] is False and stale_bound["completed_seq"] == 0
    assert _codex_decision(stop_conversation) == "deny"

    # A subsequent FRESH Stop at the sibling-advanced step (2) completes Turn 1 cleanly.
    assert hooks_cmd.handle_stop(
        {"conversationId": stop_conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "stepIdx": 2}
    ) == {"decision": "allow"}
    completed = _state(paths, stop_conversation)
    assert completed["turn_completed"] is True and completed["completed_seq"] == 1
    assert completed["completed_max_step"] == 2
    assert completed["bound_max_step"] == 2
    assert hooks_cmd._is_virgin_session(completed) is False
    assert _codex_decision(stop_conversation) == "ask"


# ─────────────────────────────────────────────────────────────────────────────
# Round 43 blind-review regressions: same-hash late recovery must ignore stale
# Stop/replay events, and text-less out-of-order PreInvocation/SessionStart
# events must publish the live counter they advance.
# ─────────────────────────────────────────────────────────────────────────────


def test_r43_stale_same_hash_stop_and_replay_do_not_complete_open_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R43 #1: same-hash recovery never accepts a stale Stop or non-advancing replay."""
    repo = tmp_path / "r43-stale-same-hash"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r43-stale-same-hash"
    turn_a_text = "/bros-review turn A"

    assert hooks_cmd.handle_session_start(
        {"conversationId": conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    opened = _state(paths, conversation)
    assert opened["turn_seq"] == 1 and opened["turn_completed"] is False
    assert opened["max_invocation_num"] == 4 and opened["max_step_idx"] == 4
    assert opened["bound_max_inv"] == 4 and opened["bound_max_step"] == 4

    # Turn A's own same-hash PreInvocation advances both live/bound counters to (6, 6).
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 6, "stepIdx": 6}
    ) == {}
    recovered = _state(paths, conversation)
    assert recovered["turn_completed"] is False
    assert recovered["max_invocation_num"] == 6 and recovered["max_step_idx"] == 6
    assert recovered["bound_max_inv"] == 6 and recovered["bound_max_step"] == 6

    # A delayed same-hash Stop at the OLD (4, 4) sequences is stale behind (6, 6): it must be
    # ignored (`allow`, never `continue`) and must not mark the still-open turn completed.
    assert hooks_cmd._is_stale_seq(recovered, 4, 4, allow_completed_retry=True) is True
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {"decision": "allow"}
    after_stale_stop = _state(paths, conversation)
    assert after_stale_stop["turn_completed"] is False
    assert after_stale_stop["completed_seq"] == 0
    assert after_stale_stop["completed_max_inv"] == -1
    assert after_stale_stop["completed_max_step"] == -1
    assert after_stale_stop["max_invocation_num"] == 6 and after_stale_stop["max_step_idx"] == 6
    assert _codex_decision(conversation) == "deny"

    # A stale non-advancing same-hash PostToolUse must not leak into edit tracking either.
    assert hooks_cmd.handle_post_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo), "cwd": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4,
         "toolCall": {"name": "edit_file", "args": {"Path": "src/b.py"}}}
    ) == {}
    after_replay = _state(paths, conversation)
    assert after_replay == after_stale_stop
    assert after_replay["edit_seq"] == 0
    assert after_replay["core_files"] == []
    assert after_replay["last_edit_at"] is None

    # A FRESH Stop at the sibling-advanced (6, 6) sequences still completes cleanly.
    assert hooks_cmd._is_stale_seq(after_replay, 6, 6, allow_completed_retry=True) is False
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 6, "stepIdx": 6}
    ) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True
    assert completed["completed_seq"] == 1
    assert completed["completed_max_inv"] == 6 and completed["completed_max_step"] == 6

    # The completed-turn same-hash Stop retry still re-enters via `allow_completed_retry`.
    assert hooks_cmd._is_stale_seq(completed, 6, 6, allow_completed_retry=True) is False
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 6, "stepIdx": 6}
    ) == {"decision": "allow"}
    retried = _state(paths, conversation)
    assert retried["turn_completed"] is True
    assert retried["completed_seq"] == 2
    assert retried["max_invocation_num"] == 6 and retried["max_step_idx"] == 6
    assert _codex_decision(conversation) == "ask"

    # Positive control: an out-of-order ADVANCING same-hash prompt event behind a text-less
    # sibling still recovers and persists BOTH live and bound counters.
    out_of_order = "r43-same-hash-advancing"
    assert hooks_cmd.handle_session_start(
        {"conversationId": out_of_order, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": out_of_order, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    turn_b_text = "/bros-review turn B"
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": out_of_order, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "stepIdx": 6}
    ) == {}
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": out_of_order, "workspaceRoot": str(repo), "stepIdx": 8,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, out_of_order)
    assert raced["max_invocation_num"] == 4 and raced["max_step_idx"] == 8
    assert raced["bound_max_inv"] == 4 and raced["bound_max_step"] == 6

    # `read_file(B, 6, 7)` is stale only in the sibling-advanced step dimension (7 < 8); the
    # invocation counter (6 > 4) advances, so the same-hash recovery must publish it instead of
    # treating the event as a replay.
    assert hooks_cmd.handle_post_tool(
        {"conversationId": out_of_order, "workspaceRoot": str(repo), "cwd": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 6, "stepIdx": 7,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {}
    advanced = _state(paths, out_of_order)
    assert advanced["turn_seq"] == 2 and advanced["turn_completed"] is False
    assert advanced["max_invocation_num"] == 6 and advanced["max_invocation_turn_seq"] == 2
    assert advanced["max_step_idx"] == 8 and advanced["max_step_turn_seq"] == 2
    assert advanced["bound_max_inv"] == 6 and advanced["bound_max_step"] == 7
    assert advanced["core_files"] == []
    assert advanced["edit_seq"] == 0
    assert advanced["seen_dirty_fingerprints"] == {}
    assert advanced["edit_workspaces"] == []
    # Delayed normal Turn A at invocation 5 is below the recovered live counter: it stays stale.
    assert hooks_cmd._is_stale_invocation(advanced, 5, NORMAL) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": out_of_order, "workspaceRoot": str(repo),
         "lastUserInput": NORMAL, "invocationNum": 5}
    ) == {}
    final = _state(paths, out_of_order)
    assert final["turn_seq"] == 2 and final["turn_completed"] is False
    assert final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert final["max_invocation_num"] == 6 and final["max_step_idx"] == 8
    assert _codex_decision(out_of_order) == "deny"


def test_r43_textless_out_of_order_pre_invocation_advances_live_invocation_counter(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R43 #2: text-less out-of-order PreInvocation/SessionStart publish the advanced counter."""
    repo = tmp_path / "r43-textless-out-of-order"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    turn_a_text = NORMAL
    turn_b_text = "/bros-review turn B"

    def seed_raced_b(conversation: str) -> dict:
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
        ) == {}
        # Explicit Turn B opens from the step dimension alone: (None, 6).
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_b_text, "stepIdx": 6}
        ) == {}
        # A text-less sibling read races the LIVE step counter to 8 before B's own PreInvocation.
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        raced = _state(paths, conversation)
        assert raced["turn_seq"] == 2 and raced["turn_completed"] is False
        assert raced["max_invocation_num"] == 4 and raced["max_step_idx"] == 8
        assert raced["bound_max_inv"] == 4 and raced["bound_max_step"] == 6
        return raced

    def assert_delayed_normal_a_is_stale(conversation: str, expected: dict) -> None:
        assert hooks_cmd._is_stale_invocation(expected, 5, turn_a_text) is True
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 5}
        ) == {}
        final = _state(paths, conversation)
        assert final["turn_seq"] == 2 and final["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
        assert final["max_invocation_num"] == expected["max_invocation_num"]
        assert final["max_step_idx"] == expected["max_step_idx"]
        assert _codex_decision(conversation) == ("deny" if expected["turn_completed"] is False else "ask")

    # ── Still-open variant: the text-less out-of-order PreInvocation must publish invocation 6.
    conversation = "r43-textless-open-pre"
    seed_raced_b(conversation)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7}
    ) == {}
    recovered = _state(paths, conversation)
    assert recovered["turn_seq"] == 2 and recovered["turn_completed"] is False
    assert recovered["explicit_oh_bros"] is True
    assert recovered["max_invocation_num"] == 6 and recovered["max_invocation_turn_seq"] == 2
    assert recovered["max_step_idx"] == 8 and recovered["max_step_turn_seq"] == 2
    assert recovered["bound_max_inv"] == 4 and recovered["bound_max_step"] == 6
    assert_delayed_normal_a_is_stale(conversation, recovered)

    # Negative controls: a duplicate (no counter advances) and a prior-turn replay stay no-ops.
    before_controls = _state(paths, conversation)
    for seq in (
        {"invocationNum": 6, "stepIdx": 7},   # duplicate: advances nothing
        {"invocationNum": 4, "stepIdx": 7},   # invocation replay at the prior-turn floor
    ):
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo), **seq}
        ) == {}
        assert _state(paths, conversation) == before_controls

    # ── Post-completion variant: the finished turn's `completed_max_*` floors are (4, 6), then a
    # text-less sibling read advances only the live step counter to 8.
    def seed_completed_raced_b(conversation: str) -> None:
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_b_text, "stepIdx": 6}
        ) == {}
        assert hooks_cmd.handle_stop(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {"decision": "allow"}
        completed = _state(paths, conversation)
        assert completed["turn_completed"] is True
        assert completed["completed_max_inv"] == 4 and completed["completed_max_step"] == 6
        assert hooks_cmd.handle_pre_tool(
            {"conversationId": conversation, "workspaceRoot": str(repo), "stepIdx": 8,
             "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
        ) == {"decision": "ask"}
        stepped = _state(paths, conversation)
        assert stepped["turn_completed"] is True
        assert stepped["max_invocation_num"] == 4 and stepped["max_step_idx"] == 8

    completed_pre = "r43-textless-completed-pre"
    seed_completed_raced_b(completed_pre)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": completed_pre, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7}
    ) == {}
    advanced_pre = _state(paths, completed_pre)
    assert advanced_pre["turn_completed"] is True
    assert advanced_pre["max_invocation_num"] == 6 and advanced_pre["max_invocation_turn_seq"] == 2
    assert advanced_pre["max_step_idx"] == 8
    assert advanced_pre["completed_max_inv"] == 4 and advanced_pre["completed_max_step"] == 6

    # Post-completion negative controls: duplicate, `<= completed_max_inv`, and
    # `<= completed_max_step` replays all stay no-ops.
    before_completed_controls = _state(paths, completed_pre)
    for seq in (
        {"invocationNum": 6, "stepIdx": 7},   # duplicate: no live counter advances
        {"invocationNum": 4, "stepIdx": 7},   # invocation replay at the completed floor
        {"invocationNum": 5, "stepIdx": 6},   # step replay at the completed floor
    ):
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": completed_pre, "workspaceRoot": str(repo), **seq}
        ) == {}
        assert _state(paths, completed_pre) == before_completed_controls

    # `SessionStart` shares the same post-completion text-less recovery.
    completed_session = "r43-textless-completed-session"
    seed_completed_raced_b(completed_session)
    assert hooks_cmd.handle_session_start(
        {"conversationId": completed_session, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 7}
    ) == {}
    advanced_session = _state(paths, completed_session)
    assert advanced_session["turn_completed"] is True
    assert advanced_session["max_invocation_num"] == 6
    assert advanced_session["max_invocation_turn_seq"] == 2
    assert advanced_session["max_step_idx"] == 8
    assert advanced_session["completed_max_inv"] == 4 and advanced_session["completed_max_step"] == 6
    assert advanced_session["roster_announced"] is False


# ─────────────────────────────────────────────────────────────────────────────
# Round 44 blind-review regressions: binding a delayed first prompt behind newer
# live counters is not turn completion.
# ─────────────────────────────────────────────────────────────────────────────


def test_r44_stale_stop_binds_unbound_dispatch_without_completing_open_turn(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R44 #1: a stale Stop binds unbound Turn B but must not complete it."""
    repo = tmp_path / "r44-stale-stop-unbound-dispatch"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    conversation = "r44-stale-stop-unbound-dispatch"
    prompt = "/bros-review turn B"

    _completed_turn_4(paths, conversation, repo)
    task_id = _record_task(paths, project_root=repo, state="prepared")

    # A text-less live `oh-bros exec` (5, 5) activates unbound Turn B.
    dispatch = {**_exec_call(conversation, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    assert hooks_cmd.handle_pre_tool(dispatch)["decision"] == "allow"
    activated = _state(paths, conversation)
    assert activated["turn_seq"] == 2 and activated["turn_completed"] is False
    assert activated["dispatch_activated"] is True and activated["explicit_turn_hash"] is None
    assert activated["max_invocation_num"] == 5 and activated["max_step_idx"] == 5
    assert activated["dispatch_prev_max_inv"] == 4 and activated["dispatch_prev_max_step"] == 4

    # A text-less `read_file(6, 6)` races the live counters past the delayed prompt.
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 6,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    raced = _state(paths, conversation)
    assert raced["dispatch_activated"] is True and raced["explicit_turn_hash"] is None
    assert raced["max_invocation_num"] == 6 and raced["max_step_idx"] == 6

    # The delayed Stop first delivers Turn B's prompt at its OLD (5, 5) sequences: it binds the
    # unbound dispatch, but must NOT prematurely complete the still-open turn.
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "invocationNum": 5, "stepIdx": 5}
    ) == {"decision": "allow"}
    bound = _state(paths, conversation)
    assert bound["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt)
    assert bound["dispatch_activated"] is False
    assert bound["explicit_oh_bros"] is True
    assert bound["bound_max_inv"] == 5 and bound["bound_max_step"] == 5
    assert bound["max_invocation_num"] == 6 and bound["max_step_idx"] == 6
    assert bound["turn_completed"] is False and bound["completed_seq"] == 1
    assert bound["completed_max_inv"] == 4 and bound["completed_max_step"] == 4
    assert _codex_decision(conversation) == "deny"

    # Only a genuinely fresh Stop at the live (6, 6) completes the still-open Turn B.
    assert hooks_cmd.handle_stop(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "invocationNum": 6, "stepIdx": 6}
    ) == {"decision": "allow"}
    completed = _state(paths, conversation)
    assert completed["turn_completed"] is True and completed["completed_seq"] == 2
    assert completed["completed_max_inv"] == 6 and completed["completed_max_step"] == 6
    assert _codex_decision(conversation) == "ask"
    _release_dispatch_lease(paths, repo, conversation)

    # Positive control: a fresh (6, 6) Stop as the FIRST prompt of an unbound dispatch BOTH
    # binds and completes that turn cleanly (no live-counter gap).
    control = "r44-stale-stop-positive-control"
    _completed_turn_4(paths, control, repo)
    assert hooks_cmd.handle_pre_tool(
        {**_exec_call(control, repo, task_id), "invocationNum": 5, "stepIdx": 5}
    )["decision"] == "allow"
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": control, "workspaceRoot": str(repo),
         "invocationNum": 6, "stepIdx": 6,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    assert hooks_cmd.handle_stop(
        {"conversationId": control, "workspaceRoot": str(repo),
         "lastUserInput": prompt, "invocationNum": 6, "stepIdx": 6}
    ) == {"decision": "allow"}
    control_state = _state(paths, control)
    assert control_state["explicit_turn_hash"] == hooks_cmd._turn_hash(prompt)
    assert control_state["dispatch_activated"] is False
    assert control_state["turn_completed"] is True and control_state["completed_seq"] == 2
    assert control_state["completed_max_inv"] == 6 and control_state["completed_max_step"] == 6
    assert _codex_decision(control) == "ask"


# ─────────────────────────────────────────────────────────────────────────────
# Round 45 blind-review regressions: a completed-turn same-hash Stop retry must
# raise `completed_max_*` with `bound_max_*` so retired sequences never reopen.
# ─────────────────────────────────────────────────────────────────────────────


def test_r45_completed_stop_retry_advances_completed_floors_against_mixed_replay(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R45 #1: completed-turn `bound_max_*` is folded into the finished-turn floors."""
    repo = tmp_path / "r45-completed-stop-retry"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    turn_a_text = "/bros-review turn A"
    turn_b_text = "/bros-review turn B"

    def seed_completed_turn_a(conversation: str) -> None:
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
        ) == {}
        assert hooks_cmd.handle_stop(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
        ) == {"decision": "allow"}
        completed = _state(paths, conversation)
        assert completed["turn_seq"] == 1 and completed["turn_completed"] is True
        assert completed["completed_max_inv"] == 4 and completed["completed_max_step"] == 4
        assert completed["bound_max_inv"] == 4 and completed["bound_max_step"] == 4

    # ── Step dimension: a same-hash Stop retry at (4, 5) raises the finished turn's step floor.
    step_conversation = "r45-completed-stop-retry-step"
    seed_completed_turn_a(step_conversation)
    assert hooks_cmd.handle_stop(
        {"conversationId": step_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 5}
    ) == {"decision": "allow"}
    stepped = _state(paths, step_conversation)
    assert stepped["turn_seq"] == 1 and stepped["turn_completed"] is True
    assert stepped["bound_max_inv"] == 4 and stepped["bound_max_step"] == 5
    assert stepped["completed_max_inv"] == 4 and stepped["completed_max_step"] == 5

    # Delayed replay of Turn A's prompt at the retired step-only sequence: pre-fix the stale
    # completed step floor (4) let 5 through, reopening the finished turn (and flipping ask->deny).
    assert hooks_cmd._is_stale_invocation(stepped, None, turn_a_text, 5) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": step_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "stepIdx": 5}
    ) == {}
    final_step = _state(paths, step_conversation)
    assert final_step == stepped
    assert hooks_cmd._is_stale_invocation(final_step, None, turn_a_text, 5) is True
    assert _codex_decision(step_conversation) == "ask"

    # ── Invocation dimension: the symmetric same-hash Stop retry at (5, 4).
    inv_conversation = "r45-completed-stop-retry-inv"
    seed_completed_turn_a(inv_conversation)
    assert hooks_cmd.handle_stop(
        {"conversationId": inv_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5, "stepIdx": 4}
    ) == {"decision": "allow"}
    inv_retried = _state(paths, inv_conversation)
    assert inv_retried["turn_seq"] == 1 and inv_retried["turn_completed"] is True
    assert inv_retried["bound_max_inv"] == 5 and inv_retried["bound_max_step"] == 4
    assert inv_retried["completed_max_inv"] == 5 and inv_retried["completed_max_step"] == 4
    assert hooks_cmd._is_stale_invocation(inv_retried, 5, turn_a_text) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": inv_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 5}
    ) == {}
    final_inv = _state(paths, inv_conversation)
    assert final_inv == inv_retried
    assert hooks_cmd._is_stale_invocation(final_inv, 5, turn_a_text) is True
    assert _codex_decision(inv_conversation) == "ask"

    # ── The raised step floor becomes Turn B's prior-turn floor: (5, 6) opens cleanly, and a
    # delayed step-only (None, 5) replay of Turn A stays fenced out of Turn B as well.
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": step_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 5, "stepIdx": 6}
    ) == {}
    turn_b = _state(paths, step_conversation)
    assert turn_b["turn_seq"] == 2 and turn_b["turn_completed"] is False
    assert turn_b["turn_prev_max_inv"] == 4 and turn_b["turn_prev_max_step"] == 5
    assert turn_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert hooks_cmd._is_stale_invocation(turn_b, None, turn_a_text, 5) is True
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": step_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "stepIdx": 5}
    ) == {}
    final_b = _state(paths, step_conversation)
    assert final_b["turn_seq"] == 2
    assert final_b["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert _codex_decision(step_conversation) == "deny"

    # ── Positive control: a text-less next-turn sibling bumps only the LIVE counters, never
    # `completed_max_*` / `bound_max_*`, so Turn B's (5, 5) prompt still opens Turn 2 cleanly.
    control = "r45-textless-sibling-control"
    seed_completed_turn_a(control)
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": control, "workspaceRoot": str(repo), "invocationNum": 5, "stepIdx": 6,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    sibling = _state(paths, control)
    assert sibling["turn_completed"] is True
    assert sibling["max_invocation_num"] == 5 and sibling["max_step_idx"] == 6
    assert sibling["completed_max_inv"] == 4 and sibling["completed_max_step"] == 4
    assert sibling["bound_max_inv"] == 4 and sibling["bound_max_step"] == 4
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": control, "workspaceRoot": str(repo),
         "lastUserInput": turn_b_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    opened = _state(paths, control)
    assert opened["turn_seq"] == 2 and opened["turn_completed"] is False
    assert opened["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_b_text)
    assert opened["explicit_oh_bros"] is True
    assert _codex_decision(control) == "deny"


# ─────────────────────────────────────────────────────────────────────────────
# Round 46 blind-review regressions: a distinct normal prompt that strictly
# advances an already-recorded LIVE counter must still authorize the bound-floor
# override when Turn 1 opened without sequence numbers (`bound_max_* == -1`).
# ─────────────────────────────────────────────────────────────────────────────


def test_r46_sequenceless_first_turn_switches_to_normal_when_live_counter_strictly_advances(
    paths: OhBrosPaths, tmp_path: Path
) -> None:
    """Codex R46 #1: a strictly advancing live counter beats sequenceless Turn 1 bounds."""
    repo = tmp_path / "r46-sequenceless-first-turn"
    _init_repo(repo, {"src/a.py": "a = 0\n"})
    turn_a_text = "/bros-review turn A"
    normal_text = "修复拼写错误"

    def seed_sequenceless_turn_a(conversation: str) -> None:
        """SessionStart -> sequenceless explicit Turn A -> read_file(4, 4) -> read_file(stepIdx=5)."""
        assert hooks_cmd.handle_session_start(
            {"conversationId": conversation, "workspaceRoot": str(repo)}
        ) == {}
        assert hooks_cmd.handle_pre_invocation(
            {"conversationId": conversation, "workspaceRoot": str(repo),
             "lastUserInput": turn_a_text}
        ) == {}
        opened = _state(paths, conversation)
        assert opened["turn_seq"] == 1 and opened["explicit_oh_bros"] is True
        assert opened["max_invocation_num"] == -1 and opened["max_step_idx"] == -1
        assert opened["bound_max_inv"] == -1 and opened["bound_max_step"] == -1
        assert opened["turn_prev_max_inv"] == -1 and opened["turn_prev_max_step"] == -1
        for sequences in ({"invocationNum": 4, "stepIdx": 4}, {"stepIdx": 5}):
            assert hooks_cmd.handle_pre_tool(
                {"conversationId": conversation, "workspaceRoot": str(repo), **sequences,
                 "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
            ) == {"decision": "ask"}
        raced = _state(paths, conversation)
        assert raced["explicit_oh_bros"] is True and raced["turn_seq"] == 1
        assert raced["max_invocation_num"] == 4 and raced["max_step_idx"] == 5
        assert raced["bound_max_inv"] == -1 and raced["bound_max_step"] == -1

    # ── Exact Codex R46 #1 sequence: the live INVOCATION strictly advances to 5 while the
    # prompt-bound floors stay (-1, -1), so the normal prompt must still open Turn 2.
    conversation = "r46-live-invocation-advances"
    seed_sequenceless_turn_a(conversation)
    assert _codex_decision(conversation) == "deny"
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": normal_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    switched = _state(paths, conversation)
    assert switched["turn_seq"] == 2 and switched["turn_completed"] is False
    assert switched["explicit_oh_bros"] is False
    assert switched["explicit_turn_hash"] == hooks_cmd._turn_hash(normal_text)
    assert switched["turn_prev_max_inv"] == 4 and switched["turn_prev_max_step"] == 4
    assert _codex_decision(conversation) == "ask"

    # A delayed Turn A prompt at its original (4, 4) stays fenced out of Turn 2.
    assert hooks_cmd._is_stale_invocation(switched, 4, turn_a_text, 4) is True
    before_delayed = _state(paths, conversation)
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text, "invocationNum": 4, "stepIdx": 4}
    ) == {}
    assert _state(paths, conversation) == before_delayed
    assert _codex_decision(conversation) == "ask"

    # ── Symmetric twin: the live STEP strictly advances to 5 (invocation stays at 4).
    twin_conversation = "r46-live-step-advances"
    assert hooks_cmd.handle_session_start(
        {"conversationId": twin_conversation, "workspaceRoot": str(repo)}
    ) == {}
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": twin_conversation, "workspaceRoot": str(repo),
         "lastUserInput": turn_a_text}
    ) == {}
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": twin_conversation, "workspaceRoot": str(repo),
         "invocationNum": 4, "stepIdx": 4,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    assert hooks_cmd.handle_pre_tool(
        {"conversationId": twin_conversation, "workspaceRoot": str(repo), "invocationNum": 5,
         "toolCall": {"name": "read_file", "args": {"Path": "src/a.py"}}}
    ) == {"decision": "ask"}
    twin = _state(paths, twin_conversation)
    assert twin["explicit_oh_bros"] is True
    assert twin["max_invocation_num"] == 5 and twin["max_step_idx"] == 4
    assert twin["bound_max_inv"] == -1 and twin["bound_max_step"] == -1
    assert hooks_cmd.handle_pre_invocation(
        {"conversationId": twin_conversation, "workspaceRoot": str(repo),
         "lastUserInput": normal_text, "invocationNum": 5, "stepIdx": 5}
    ) == {}
    twin_switched = _state(paths, twin_conversation)
    assert twin_switched["turn_seq"] == 2 and twin_switched["turn_completed"] is False
    assert twin_switched["explicit_oh_bros"] is False
    assert twin_switched["explicit_turn_hash"] == hooks_cmd._turn_hash(normal_text)
    assert _codex_decision(twin_conversation) == "ask"

    # ── Negative controls on the same sequenceless Turn 1 (`bound=(-1, -1)`, `live=(4, 5)`):
    # equal/older or single-dimension prompts never strictly advance a live counter.
    for control, (inv_num, step_idx) in {
        "r46-control-equal-both": (4, 5),
        "r46-control-older-step": (4, 4),
        "r46-control-step-only": (None, 5),
        "r46-control-inv-only": (4, None),
    }.items():
        seed_sequenceless_turn_a(control)
        state = _state(paths, control)
        assert state["bound_max_inv"] == -1 and state["bound_max_step"] == -1
        assert state["max_invocation_num"] == 4 and state["max_step_idx"] == 5
        assert hooks_cmd._is_stale_invocation(
            state, inv_num, normal_text, step_idx
        ) is True
        payload = {"conversationId": control, "workspaceRoot": str(repo),
                   "lastUserInput": normal_text}
        if inv_num is not None:
            payload["invocationNum"] = inv_num
        if step_idx is not None:
            payload["stepIdx"] = step_idx
        assert hooks_cmd.handle_pre_invocation(payload) == {}
        rejected = _state(paths, control)
        assert rejected["turn_seq"] == 1 and rejected["explicit_oh_bros"] is True
        assert rejected["explicit_turn_hash"] == hooks_cmd._turn_hash(turn_a_text)
        assert _codex_decision(control) == "deny"


