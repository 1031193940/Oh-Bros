"""Executable contract for Wave 3A T3-1 (Rev 2, AC3-1.1 through AC3-1.3)."""

import io
import json
import os
import re
import runpy
import shlex
import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from oh_bros import hooks_cmd as hooks
from oh_bros import paths as path_api
from oh_bros import setup_cmd as setup
from oh_bros.contracts import AgentRecord, TaskBrief
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.storage.sqlite_ledger import Ledger

SESSION = {"conversationId": "wave3", "lastUserInput": "/bros-orchestrate guardrail test"}
SESSION_FILE = Path("hook_sessions/wave3.json")
TOKEN = "[oh-bros task=t-0123456789]"
START, EDIT, LATER = (f"2020-01-0{i}T00:00:00+00:00" for i in (1, 2, 3))


@pytest.fixture(autouse=True)
def paths(_hermetic_oh_bros_env, tmp_path, monkeypatch):
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [])
    return path_api.resolve_paths()


@pytest.fixture
def db(paths):
    return Ledger(paths.db_path)


def sql(db, statement, *params):
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(statement, params)


def read(path):
    return json.loads(path.read_text("utf-8"))


def edit(payload, name="one.py", key="Path"):
    hooks.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {key: name}}})


def edited(paths, tmp_path):
    payload = dict(SESSION, workspaceRoot=str(tmp_path))
    for name in ("one.py", "two.py"):
        edit(payload, name)
    file = paths.data_dir / SESSION_FILE
    file.write_text(json.dumps(dict(read(file), started_at=START, last_edit_at=EDIT, edit_seq=2)), "utf-8")
    return payload


def task(db, repo, *, key="worker", agent="native:self", family="google", **brief):
    row, _ = db.prepare_task(run_id="r-wave3", request_id=key, project_root=str(repo), agent_id=agent,
                             family=family, model=None, effort=None, brief=TaskBrief(goal=key, **brief))
    return row["task_id"]


def cache(db, agent="codex", family="openai", health="L2"):
    db.save_agent_record(AgentRecord(agent_id=agent, display_name=agent, vendor=family, family=family,
                                    health=health, executor="native" if agent.startswith("native:") else "cli",
                                    selected_binary=None if agent.startswith("native:") else agent))


@contextmanager
def readonly(db):
    with patch.object(sqlite3, "connect", wraps=sqlite3.connect) as connect:
        yield
    assert connect.call_count
    for args, kwargs in connect.call_args_list:
        assert (args[0] if args else kwargs["database"]) == db.db_path.resolve().as_uri() + "?mode=ro"
        assert kwargs["uri"] is True and kwargs["timeout"] == 0.25


@pytest.fixture
def plugin(paths, monkeypatch):
    monkeypatch.setattr(setup, "run_doctor", lambda **kw: {})
    monkeypatch.setattr(setup, "_resolve_installed_executables",
                        lambda: (sys.executable, ["-m", "oh_bros.mcp_server"], sys.executable, sys.executable))
    return Path(setup.run_setup(paths=paths)["plugin_dir"])


@pytest.mark.parametrize("host,event,limit", [("SessionStart", "session-start", 10), ("PreToolUse", "pre-tool", 5),
                         ("PostToolUse", "post-tool", 5), ("PreInvocation", "pre-invocation", 5), ("Stop", "stop", 5)])
def test_generated_command_runs_utf8_module_without_cli(plugin, host, event, limit, monkeypatch):
    entry = read(plugin / "hooks.json")["oh-bros-lifecycle"][host][0]
    hook = entry.get("hooks", [entry])[0]
    argv = [s.strip('"') for s in shlex.split(hook["command"], posix=os.name != "nt")]
    assert Path(argv[1]) == plugin / "hook_shim.py" and argv[-1] == event
    assert hook["type"] == "command" and hook["timeout"] == limit
    message = '{"message":"雪"}\n'
    output = io.TextIOWrapper(io.BytesIO(), encoding="utf-8")
    monkeypatch.setattr(sys, "argv", argv[1:])
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(message.encode()), encoding="utf-8"))
    monkeypatch.setattr(sys, "stdout", output)
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(subprocess, "CREATE_NO_WINDOW", 0x08000000, raising=False)

    def child(args, **kw):
        assert args == [sys.executable, "-m", "oh_bros.hooks_cmd", event]
        assert kw["timeout"] == (8 if limit == 10 else 4) and kw["timeout"] < hook["timeout"]
        assert kw["creationflags"] & subprocess.CREATE_NO_WINDOW
        assert kw["input"] in (message, message.encode())
        return subprocess.CompletedProcess(args, 0, stdout=kw["input"])

    with patch.object(subprocess, "run", side_effect=child) as run:
        try:
            runpy.run_path(argv[1], run_name="__main__")
        except SystemExit as end:
            assert end.code in (0, None)
    run.assert_called_once()
    output.flush()
    assert json.loads(output.buffer.getvalue()) == json.loads(message)


def test_hook_cold_import_and_generated_matchers(plugin):
    cold = "import sys, oh_bros.hooks_cmd; assert not {'oh_bros.cli', 'oh_bros.discovery.engine', 'oh_bros.storage.sqlite_ledger'}.intersection(sys.modules)"
    subprocess.run([sys.executable, "-B", "-c", cold], check=True, timeout=10)
    cfg = read(plugin / "hooks.json")["oh-bros-lifecycle"]
    assert cfg["PreToolUse"][0]["matcher"].split("|") == [
        *hooks.WRITE_TOOL_NAMES, "run_command", "bash", "shell", "exec_command", "invoke_subagent",
        "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_decide", "oh_bros_queue",
    ]
    post_tools = set(cfg["PostToolUse"][0]["matcher"].split("|"))
    assert hooks._READ_TOOL_NAMES <= post_tools
    assert set(hooks.WRITE_TOOL_NAMES).isdisjoint(hooks._READ_TOOL_NAMES)
    assert post_tools == hooks._READ_TOOL_NAMES | {
        "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_native_ack",
        "edit_file", "write_file", "write_to_file", "replace_file_content", "multi_replace_file_content"}


@pytest.mark.parametrize("key", ["Path", "path", "TargetFile", "FilePath", "AbsolutePath"])
def test_workspace_paths_resolves_session_and_each_edit_key(tmp_path, paths, key):
    repo = tmp_path / "workspace"
    payload = dict(SESSION, workspacePaths=[str(repo), str(tmp_path)])
    assert "[Oh-Bros Roster]" in json.dumps(hooks.handle_session_start(payload))
    assert Path(read(paths.data_dir / SESSION_FILE)["workspace_root"]) == repo
    assert read(paths.data_dir / SESSION_FILE)["roster_announced"] is True
    edit(payload, "code.py", key)
    assert list(map(Path, read(paths.data_dir / SESSION_FILE)["core_files"])) == [repo / "code.py"]


@pytest.mark.parametrize("handler", [hooks.handle_session_start, hooks.handle_pre_invocation])
@pytest.mark.parametrize("identity", [{"isSubagent": True}, {"parentConversationId": "outer"}, None])
def test_trusted_subagent_identity(paths, db, tmp_path, handler, identity, monkeypatch):
    payload = edited(paths, tmp_path)
    cache(db)
    if identity is None:
        monkeypatch.setenv("OH_BROS_SUBAGENT", "1")
    assert "[Oh-Bros Roster]" not in json.dumps(handler({**payload, **(identity or {})}))
    assert read(paths.data_dir / SESSION_FILE)["is_subagent"] is True
    assert hooks.handle_stop(payload)["decision"] == "allow"


def test_cached_roster_is_read_only_and_announced_once(paths, monkeypatch):
    edit(SESSION)
    assert hooks.handle_pre_invocation(SESSION) == {} and not paths.db_path.exists()
    db = Ledger(paths.db_path)
    cache(db, agent="cached-reviewer")
    monkeypatch.setattr(Ledger, "__init__", lambda *a, **kw: pytest.fail("PreInvocation constructed Ledger"))
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: pytest.fail("PreInvocation ran discovery"))
    with readonly(db):
        reply = hooks.handle_pre_invocation(SESSION)
    msg = reply["injectSteps"][0]["systemMessage"]["systemMessage"]
    assert "[Oh-Bros Roster]" in msg and "cached-reviewer" in msg
    assert read(paths.data_dir / SESSION_FILE)["roster_announced"] is True
    assert hooks.handle_pre_invocation(SESSION) == {}


@pytest.mark.parametrize("command,decision", [
    ("oh-bros exec t-0123456789", "allow"), ("oh-bros exec t-0123456789 && codex", "deny"),
    ("echo ok || cmd /c claude", "deny"), ("cmd /c claude", "deny"), ("powershell -Command dsh", "deny"),
    ("echo x & pwsh -Command dsh.ps1", "deny"), ("uv run codex", "deny"), ("bash -c 'codex'", "deny"),
    ("sh -c 'claude'", "deny"), (r'echo ok | "C:\Program Files\agents\deepseek-harness.cmd"', "deny"),
    (r'echo ok; & "C:\Program Files\tools\claude.ps1"', "deny"), ("echo codex", "ask")])
def test_shell_segments(command, decision):
    assert hooks.handle_pre_tool({**SESSION, "toolCall": {"name": "run_command", "args": {"CommandLine": command}}})["decision"] == decision


def invoke(args, root):
    return hooks.handle_pre_tool({"workspaceRoot": str(root), "toolCall": {"name": "invoke_subagent", "args": args}})


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("case", ["valid", "already-bound", "missing-tree", "terminal", "foreign", "cli", "missing"])
def test_managed_dispatch(db, tmp_path, batch, case):
    tree = tmp_path / "worker space"
    tree.mkdir()
    tid = task(db, tmp_path, agent="codex" if case == "cli" else "native:self", access="write", write_scope=["a.py"])
    sql(db, "UPDATE tasks SET state=?, worktree_path=?", "accepted" if case == "terminal" else
        ("running" if batch else "prepared"), "" if case == "missing-tree" else str(tree))
    prompt = f"[oh-bros task={tid}] edit a.py" if case != "missing" else TOKEN
    item = {"Prompt": prompt + (f" in {tree}" if case == "already-bound" else ""), "AgentName": "writer"}
    args = {"Subagents": [{"Prompt": "inspect", "AgentName": "research"}, item], "Parallel": True} if batch else item
    original = deepcopy(args)
    with readonly(db):
        result = invoke(args, tmp_path / "other" if case == "foreign" else tmp_path)
    assert args == original
    if case == "valid":
        rewritten = result["overwrite"]
        target = rewritten["Subagents"][1] if batch else rewritten
        assert target["Prompt"].endswith(prompt) and str(tree) in target["Prompt"][:-len(prompt)]
        assert result["decision"] == "allow" and invoke(rewritten, tmp_path) == {"decision": "allow"}
        target["Prompt"] = prompt
        assert rewritten == original
    elif case == "already-bound":
        assert result == {"decision": "allow"}
    else:
        assert result["decision"] == "deny" and result["reason"]


@pytest.mark.parametrize("batch", [False, True])
def test_unreadable_dispatch_db(paths, tmp_path, batch):
    paths.data_dir.mkdir(parents=True)
    paths.db_path.write_bytes(b"corrupt database")
    item = {"AgentName": "research", "Prompt": "inspect files"}
    args = {"Subagents": [item]} if batch else item
    assert invoke(args, tmp_path) == {"decision": "allow"}
    item["Prompt"] = TOKEN
    answer = invoke(args, tmp_path)
    assert answer["decision"] == "ask" and answer["reason"]
    edit(SESSION)
    assert hooks.handle_pre_invocation(SESSION) == {}


def test_repeat_edit_advances_clock_and_resets_cap(paths, tmp_path):
    payload = edited(paths, tmp_path)
    file = paths.data_dir / SESSION_FILE
    before = read(file)
    file.write_text(json.dumps(dict(before, stop_review_blocks=2)), "utf-8")
    edit(payload, "one.py")
    state = read(file)
    timestamp = datetime.fromisoformat(state["last_edit_at"])
    assert timestamp.utcoffset() == timedelta(0) and timestamp > datetime.fromisoformat(EDIT)
    assert state["core_files"] == before["core_files"]
    assert (state["edit_seq"], state["stop_review_blocks"]) == (before["edit_seq"] + 1, 0)


@pytest.mark.parametrize("tracked,lines,binary,race,decision", [
    (True, 50, False, False, "allow"), (True, 51, False, False, "continue"),
    (False, 50, False, False, "allow"), (False, 51, False, False, "continue"),
    (False, 51, True, False, "allow"), (True, 51, True, False, "allow"), (True, 51, False, True, "continue")])
def test_one_touched_file_diff_outside_lock(paths, tmp_path, tracked, lines, binary, race, decision, monkeypatch):
    from test_m2_pipeline import _init_git_repo

    repo = tmp_path / "repo"
    _init_git_repo(repo)
    name = "src/other.py" if tracked else "untracked file.py"
    (repo / "unrelated.py").write_bytes(b"x\n" * 100)
    payload = dict(SESSION, cwd=str(repo))
    hooks.handle_session_start(payload)
    with (repo / name).open("ab") as stream:
        stream.write((b"\x00x\n" if binary else b"x\n") * lines)
    edit(payload, name)
    lock, run, diffs, held = hooks._session_lock, subprocess.run, [], []

    @contextmanager
    def observed_lock(path):
        with lock(path):
            held.append(path)
            try:
                yield
            finally:
                held.pop()

    def observed_run(cmd, *a, **kw):
        if "diff" in cmd and "--numstat" in cmd:
            assert not held and kw["timeout"] == 2.5
            assert {"-z", "--ignore-cr-at-eol", "HEAD", "--"} <= set(cmd)
            assert [Path(p) for p in cmd[cmd.index("--") + 1:]] == [Path(name)]
            if sys.platform == "win32":
                assert kw["creationflags"] & subprocess.CREATE_NO_WINDOW
            diffs.append(cmd)
            if race:
                edit(payload, name)
        return run(cmd, *a, **kw)

    open_file = Path.open

    def observed_open(path, *a, **kw):
        if path == repo / name:
            assert not held, "Stop read the touched file while holding the session lock"
        return open_file(path, *a, **kw)

    monkeypatch.setattr(Path, "open", observed_open)
    monkeypatch.setattr(hooks, "_session_lock", observed_lock)
    monkeypatch.setattr(subprocess, "run", observed_run)
    assert hooks.handle_stop(payload)["decision"] == decision
    assert diffs
    if race:
        assert read(paths.data_dir / SESSION_FILE).get("stop_review_blocks", 0) == 0


@pytest.mark.parametrize("verdict,created,target,decision", [
    ("pass", START, "workspace_diff", "continue"), (" PaSs ", "2020-01-01T23:00:00-01:00", "workspace_diff", "allow"),
    ("pass", LATER, "integration", "allow"), ("pass", LATER, "t-0123456789", "continue"),
    *((v, LATER, "workspace_diff", "continue") for v in ("fail", "unverified", "unknown", "", None, True))])
@pytest.mark.parametrize("family", ["openai", "google"])
def test_stop_needs_fresh_passing_external_review(paths, db, tmp_path, family, verdict, created, target, decision):
    payload = edited(paths, tmp_path)
    tid = task(db, tmp_path, agent="reviewer", family=family, role="verify_review", review_target=target)
    observed = dict(agent_id="reviewer", family=family, cwd=str(tmp_path), duration_s=1, exit_code=0,
                    review_verdict=verdict, review_target=target)
    result = json.dumps(dict(run_id="r-wave3", task_id=tid, attempt=1, state="succeeded", observed=observed, claimed={"summary": "pass"}))
    sql(db, "UPDATE tasks SET state='succeeded', created_at=?, updated_at=?, result_json=?", created, LATER, result)
    with readonly(db):
        assert hooks.handle_stop(payload)["decision"] == ("continue" if family == "google" else decision)


@pytest.mark.parametrize("case", ["missing", "empty", "stale", "locked", "external-L2", "external-L3", "offline"])
def test_stop_degrades_only_on_confirmed_offline_cache(paths, tmp_path, case, monkeypatch):
    payload = edited(paths, tmp_path)
    if case != "missing":
        db = Ledger(paths.db_path)
        if case != "empty":
            cache(db, agent="native:self", family="google", health="L3")
            cache(db, health=case.split("-")[1] if case.startswith("external-") else "absent")
        if case in ("stale", "offline"):
            age = timedelta(hours=25 if case == "stale" else 23)
            sql(db, "UPDATE agents_cache SET updated_at=?", (datetime.now(timezone.utc) - age).isoformat())
        if case == "locked":
            monkeypatch.setattr(sqlite3, "connect", Mock(side_effect=sqlite3.OperationalError("database is locked")))
    result = hooks.handle_stop(payload)
    if case == "offline":
        assert result["decision"] == "allow" and "review_independence: degraded" in result["systemMessage"]
    else:
        assert result["decision"] == "continue"


def test_stop_exemptions_and_bounded_prompt_only_session(tmp_path, paths):
    prompt = dict(edited(paths, tmp_path), prompt=TOKEN, userPrompt=TOKEN, isSubagent="false")
    assert "[Oh-Bros Roster]" not in json.dumps(hooks.handle_session_start(prompt))
    for flag in ({"fullyIdle": False}, {"terminationReason": "USER_CANCELED"}, {"terminationReason": "ERROR"},
                 {"continuationActive": True}):
        assert hooks.handle_stop({**prompt, **flag}) == {"decision": "allow"}
    results = [hooks.handle_stop(prompt) for _ in range(3)]
    assert [r["decision"] for r in results] == ["continue", "continue", "allow"]
    assert all(r["reason"] for r in results[:2]) and "release gate" in results[2]["systemMessage"].lower()
    assert read(paths.data_dir / SESSION_FILE)["stop_review_blocks"] == 2


def clean(paths, **options):
    return getattr(setup, "clean_safe_worktrees")(paths, **options)


@pytest.mark.parametrize("linked", [False, True], ids=["ordinary", "linked"])
def test_clean_preserves_lease_pending_write_integration_and_foreign_dirs(paths, db, tmp_path, linked):
    root = paths.default_worktree_root
    leased, pending, integration, foreign, stale = [root / name for name in (
        "oh-bros--t-0000000001", "oh-bros--t-0000000002", "oh-bros--t-0000000003", "personal", "oh-bros--t-0000000004")]
    for path in (leased, pending, integration, foreign, stale):
        path.mkdir(parents=True)
        (path / "content").write_bytes(b"keep")
    link = root / "oh-bros--t-0123456789"
    if linked and sys.platform == "win32":
        import _winapi
        try:
            _winapi.CreateJunction(str(foreign), str(link))
        except PermissionError as exc:
            pytest.skip(f"Windows denied junction creation: {exc}")
    elif linked:
        link.symlink_to(foreign, target_is_directory=True)
    repo = tmp_path / "repo"
    repo.mkdir()
    tid = task(db, repo, key="reader")
    writer = task(db, repo, key="writer", access="write", write_scope=["one.py"])
    sql(db, "UPDATE tasks SET worktree_path=?, state='running', attempt=1 WHERE task_id=?", str(leased), tid)
    sql(db, "UPDATE tasks SET worktree_path=?, state='succeeded' WHERE task_id=?", str(pending), writer)
    sql(db, "INSERT INTO leases(slot_id,account_key,task_id,attempt,pid,heartbeat_at,expires_at) VALUES(?,?,?,1,?,?,?)",
        "slot", "account", tid, os.getpid(), datetime.now(timezone.utc).isoformat(), "2099-01-01T00:00:00+00:00")
    sql(db, "UPDATE runs SET integration_worktree=?, applied_state='unapplied'", str(integration))
    assert clean(paths, project_dir=repo)["ok"] and not stale.exists()
    setup.run_clean(paths=paths, project_dir=repo)
    assert all((p / "content").read_bytes() == b"keep" for p in (leased, pending, integration, foreign))
    if linked:
        assert link.samefile(foreign)


@pytest.mark.parametrize("registered,nested", [(True, True), (True, False), (False, True), (False, False)])
def test_clean_protects_project_root_even_with_managed_name(paths, db, registered, nested):
    candidate = paths.default_worktree_root / "oh-bros--t-0123456789"
    repo = candidate / "project" if nested else candidate
    repo.mkdir(parents=True)
    (repo / "user.py").write_bytes(b"mine")
    if registered:
        task(db, repo)
    clean(paths, project_dir=None if registered else repo)
    assert (repo / "user.py").read_bytes() == b"mine"


def test_unreadable_clean_then_empty_default_root(paths):
    paths.data_dir.mkdir(parents=True)
    paths.db_path.write_bytes(b"corrupt")
    candidate = paths.default_worktree_root / "oh-bros--t-0123456789"
    candidate.mkdir(parents=True)
    result = clean(paths)
    assert result["ok"] is False and result["removed"] == [] and result["skipped"] and candidate.exists()
    paths.db_path.unlink()
    candidate.rmdir()
    assert clean(paths, remove_empty_default_root=False)["ok"] and paths.default_worktree_root.exists()
    assert clean(paths)["ok"] and not paths.default_worktree_root.exists()


@pytest.mark.parametrize("git_repo", [True, False], ids=["git", "dir_snapshot"])
def test_clean_between_accept_and_dependency_drain(paths, db, tmp_path, git_repo):
    from test_m2_integration_conflicts import _init_git_repo, accept, git, ready_task

    repo = tmp_path / "project"
    repo.mkdir()
    base = _init_git_repo(repo) if git_repo else None
    paths.default_worktree_root.mkdir(parents=True)
    first, second, stale = (paths.default_worktree_root / f"oh-bros--t-{i:010x}" for i in (1, 2, 3))
    if git_repo:
        git(repo, "worktree", "add", "--detach", str(stale), base)
    else:
        stale.mkdir()
    upstream = ready_task(repo, db, first, "up", ["a.py"], base=base)
    downstream = ready_task(repo, db, second, "down", ["b.py"], deps=[upstream], base=base)
    (first / "a.py").write_bytes(b"a=1\n")
    (second / "b.py").write_bytes(b"b=2\n")
    pending = accept(db, downstream)
    assert pending["pending_deps"] == [downstream] and pending["merged"] == []
    row = db.get_task(downstream)
    assert (row["state"], row["integrated"]) == ("accepted", 0)
    assert clean(paths, project_dir=repo)["ok"] and not stale.exists()
    assert (second / "b.py").read_bytes() == b"b=2\n"
    if git_repo:
        assert stale.name.encode() not in git(repo, "worktree", "list", "--porcelain", "-z")
    merged = accept(db, upstream)
    assert merged["pending_deps"] == merged["conflicts"] == [] and merged["merged"] == [upstream, downstream]
    tree = Path(db.get_run("r-integration")["integration_worktree"])
    assert [(tree / f).read_bytes() for f in ("a.py", "b.py")] == [b"a=1\n", b"b=2\n"]


def test_creatable_probes_nearest_directory_and_handles_write_denial(tmp_path):
    script = """
import os, sys
from pathlib import Path
from oh_bros.paths import _is_creatable_dir
root = Path.cwd() / 'probe'
root.mkdir()
file = root / 'regular'
file.touch()
attempts, seen = [], set()
def observe(event, args):
    if event == 'open' and args[2] & os.O_CREAT:
        attempts.append(Path(args[0]).absolute())
        if denied:
            raise PermissionError('simulated read-only mount')
sys.addaudithook(observe)
for denied in (False, True):
    for candidate in (root, root / 'new' / 'nested'):
        attempts.clear()
        assert _is_creatable_dir(candidate) is (not denied)
        assert attempts and not seen.intersection(attempts) and all(p.parent == root for p in attempts)
        seen.update(attempts)
        assert list(root.iterdir()) == [file]
assert not _is_creatable_dir(file) and not _is_creatable_dir(file / 'child')
"""
    subprocess.run([sys.executable, "-B", "-c", script], cwd=tmp_path, check=True, timeout=10)


@pytest.mark.parametrize("host,blocked", [("anthropic", True), ("openai", False)])
def test_doctor_excludes_current_host_from_review(paths, monkeypatch, host, blocked):
    from test_tier_routing_and_concurrency import _tri_agent

    path_api.save_yaml_file(paths.config_dir / "machine.yaml", {"host_model_family": host})
    path_api.save_yaml_file(paths.config_dir / "preferences.yaml", {"routing": {"preset": "flagship"}})
    monkeypatch.setattr(DiscoveryEngine, "discover", lambda *a, **kw: [_tri_agent()])
    assert any(w.startswith("verify_review:") for w in setup.run_doctor(paths=paths)["policy_warnings"]) is blocked


def test_setup_only_propagates_explicit_data_dir(plugin, paths, monkeypatch):
    config = plugin / "mcp_config.json"
    assert read(config)["mcpServers"]["oh-bros"]["env"]["OH_BROS_DATA_DIR"] == os.environ["OH_BROS_DATA_DIR"]
    monkeypatch.delenv("OH_BROS_DATA_DIR")
    setup.run_setup(paths=paths)
    assert "OH_BROS_DATA_DIR" not in read(config)["mcpServers"]["oh-bros"].get("env", {})


def test_compact_plugin_rules(plugin):
    assert read(plugin / "plugin.json")["version"] == "0.16.0"
    rules = (plugin / "rules/AGENTS.md").read_text("utf-8")
    assert re.findall(r"^(\d+)\.\s", rules, re.M) == list("12345")
    assert re.search(r"^4\.\s+\*\*Severity-Gated Review Convergence \(Rule 11\)\*\*", rules, re.M)
    assert "max_continues=2" in rules.replace(" ", "")


def test_packaged_skills(plugin):
    review, orch = ((plugin / f"skills/{name}/SKILL.md").read_text("utf-8").lower() for name in ("bros-review", "bros-orchestrate"))
    assert re.search(r"(?m)^(?:[#*\s]*(?:step\s+)?)5[.):\s][^\n]*rule 11", review)
    assert all(term in review for term in ("review_paths", "review_ok", "bros-orchestrate", "shard"))
    assert re.search(r"unsharded|unfiltered|full.{0,30}review", review) and re.search(r"scoped|sub.audit|partial", review)
    assert all(term in orch for term in ("michelin", "competing_group", "cross-family", "oh_bros_native_ack", "bugfix"))
    assert re.search(r"expect_red.*red_to_green.*path_gates", orch, re.S)
    assert re.search(r"(?:don['’]t|do not|not to)\s+use", orch)
