"""Mission Queue Wave 2B. Real ledgers and Git, local ConversationService and P4 doubles."""
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import pytest

import test_mission_queue_wave2a_engine_spec as engine
from oh_bros import hooks_cmd as h
from oh_bros import setup_cmd as setup
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.queue import ag_bridge as ag
from oh_bros.queue import delivery, dispatcher as d

env = engine.env
p4env = engine.p4env


def attach(monkeypatch, host_env):
    db, main, host, _ = host_env
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(db.db_path.parent))
    monkeypatch.setattr(d, "handoff_running_item", partial(d.handoff_running_item, host=host))
    return {"conversationId": "root-0", "workspaceRoot": str(main)}


@pytest.fixture
def root(env, monkeypatch):
    return attach(monkeypatch, env)


def tool(payload, name, **args):
    return {**payload, "toolCall": {"name": name, "args": args}}


def pre(payload, name, **args):
    return h.handle_pre_tool(tool(payload, name, **args))["decision"]


def shell(payload, command, **args):
    return pre(payload, "run_command", CommandLine=command, **args)


def session(cid="root-0"):
    return json.loads((resolve_paths().data_dir / "hook_sessions" / f"{cid}.json").read_bytes())


def task(db, path, run, *, native=False, review=False, write=False):
    row, _ = db.prepare_task(
        run_id=run, project_root=str(path), request_id=run,
        brief=TaskBrief(goal="inspect", access="write" if write else "read_only",
                        write_scope=["a.py"] if write else [], **({"role": "verify_review", "review_target": "workspace_diff"} if review else {})),
        agent_id="native:research" if native else "external", family="independent", model=None, effort=None,
    )
    return row["task_id"]


def passed(db, path, run, cid="root-0"):
    tid = task(db, path, run, review=True)
    if db.get_run(run)["origin_kind"] == "interactive":
        assert db.bind_interactive_run_owner(run, cid)
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET state='succeeded', role='verify_review',result_json=? WHERE task_id=?",
            (json.dumps({"observed": {"review_verdict": "pass", "review_target": "workspace_diff"}}), tid),
        )


def test_ordinary_write_never_opens_sqlite_or_spawns(env, root, monkeypatch):
    def check(p):
        with monkeypatch.context() as mp:
            mp.setattr(sqlite3, "connect", lambda *a, **k: pytest.fail("ordinary write opened SQLite"))
            mp.setattr(subprocess, "Popen", lambda *a, **k: pytest.fail("ordinary write spawned a process"))
            for name in h.WRITE_TOOL_NAMES:
                assert pre(p, name, Path="x.py", command="fake") == "allow"

    check(root)
    row, _ = engine.start(env)
    check(dict(root, conversationId="front"))
    check(dict(root, conversationId="elsewhere", workspaceRoot=str(env[1].parent)))
    assert h.handle_stop(root)["decision"] == "allow"
    assert env[0].get_queue_item(row["item_id"])["state"] == "handed_off"
    check(root)
    assert pre(root, "read_file", command="git push") == "ask"


@pytest.mark.parametrize("event", ["pre-tool", "session-start", "pre-invocation", "stop"])
def test_first_hook_binds_before_create_returns(env, root, event):
    db, main, host, _ = env
    outcomes = []

    def early(request):
        first = dict(root, initialPrompt=request["prompt"][0]["text"])
        if event == "pre-tool":
            first.update(conversationId="child", parentConversationId="root-0")
            outcomes.append(pre(first, "edit_file", TargetFile=str(main / "a.py")))
        elif event == "session-start":
            h.handle_session_start(first)
        elif event == "pre-invocation":
            h.handle_pre_invocation(first)
        else:
            h.handle_stop(dict(first, fullyIdle=False))
        outcomes.append(ag.read_running_flag(db.db_path.parent)[0]["conversation_id"])

    host.before_reply = early
    row, path = engine.start(env)
    assert outcomes == (["deny", "root-0"] if event == "pre-tool" else ["root-0"])
    assert row["conversation_id"] == "root-0"
    state = session()
    assert state["workspace_root"] == str(path) and state["explicit_oh_bros"]
    assert state["dirty_snapshotted"] and not state["preexisting_dirty"]
    h.handle_post_tool(tool(root, "write_file", path=str(path / "a.py")))
    h.handle_session_start(dict(root, prompt="late"))
    assert session()["edit_seq"] == 1 and session()["core_files"] == [str(path / "a.py")]


def test_descendants_targets_and_queue_commands(env, root, monkeypatch):
    db, main, _, _ = env
    row, path = engine.start(env)
    child = dict(root, conversationId="child", parentConversationId="root-0")
    grandchild = dict(root, conversationId="grand", parentConversationId="child")
    for p in (root, child, grandchild, dict(root, conversationId="grand")):
        assert pre(p, "write_file", path=str(path / "src" / "new.py")) == "allow"
        assert pre(p, "write_file", path=str(main / "a.py")) == "deny"
        assert pre(p, "edit_file", path="a.py", cwd=str(path)) == "allow"
        assert pre(p, "edit_file", path="a.py") == "deny"
        assert pre(p, "multi_replace_file_content", TargetFile=str(path / "a.py"),
                   edits=[{"path": str(main / "x.py")}]) == "deny"
        assert shell(p, "git push") == "deny"
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    assert pre(grandchild, "write_file", path=str(main / "a.py")) == "deny"
    monkeypatch.delenv("OH_BROS_DEPTH")
    for cmd in [
        "git merge branch", "git checkout main", "git push origin", "echo hi > ../escape.py",
        'python -c "open(1)"', "bash bypass.sh", "oh-bros queue merge x", "oh-bros queue release x",
        "oh-bros queue verify wrong", "pytest --basetemp=../", "pytest && git push",
        *(f"p4 {verb} a.py" for verb in ("edit", "add", "delete", "integrate", "submit", "unshelve")),
    ]:
        assert shell(root, cmd, Cwd=str(path)) == "deny", cmd
    for cmd in ("git status", "git diff --stat", "p4 info", "python -m pytest -q", "ruff check .",
                "oh-bros queue verify " + row["item_id"]):
        assert shell(root, cmd, Cwd=str(path)) == "allow", cmd
    assert shell(root, "pytest", Cwd=str(path), env={"GIT_DIR": str(main)}) == "deny"
    link = path / "linked"
    if sys.platform == "win32":
        import _winapi
        try:
            _winapi.CreateJunction(str(main), str(link))
        except PermissionError:
            original = h._is_symlink_or_reparse
            monkeypatch.setattr(h, "_is_symlink_or_reparse", lambda p: p == link or original(p))
    else:
        link.symlink_to(main, target_is_directory=True)
    assert pre(root, "edit_file", Path=str(link / "future" / "a.py")) == "deny"


def test_prepare_exec_invoke_apply_and_generation(env, root):
    db, main, _, _ = env
    row, path = engine.start(env)
    tid = task(db, path, "mine")
    other = task(db, main, "front")
    native = task(db, path, "native", native=True)
    foreign = task(db, main, "foreign", native=True)
    for name in h._PREPARE:
        assert pre(root, name, run_id="new") == "deny"
        assert pre(root, name, run_id="new", project_root=str(main)) == "deny"
        assert pre(root, name, run_id="new", project_root=str(path), command="git push") == "allow"
        assert pre(root, name, run_id="mine", project_root=str(path)) == "allow"
        assert pre(root, name, run_id="front", project_root=str(path)) == "deny"
    assert pre(root, "oh_bros_decide", run_id="mine", override_reason="x") == "deny"
    assert pre(root, "oh_bros_decide", run_id="mine") == "allow"
    assert pre(root, "oh_bros_decide", run_id="missing") == "deny"
    assert pre(root, "invoke_subagent", Prompt=f"[oh-bros task={native}]", TypeName="research") == "allow"
    assert pre(root, "invoke_subagent", Prompt=f"[oh-bros task={foreign}]", TypeName="research") == "deny"
    assert shell(root, "oh-bros exec " + tid) == "allow"
    assert db.get_run_lease("mine")["owner_id"] == "root-0"
    assert shell(root, "oh-bros exec " + other) == "deny"
    apply = "oh-bros apply mine --mode apply"
    assert shell(root, apply) == "allow"
    for suffix in (" --override-reason x", " --mark-applied", "; git push", "\nls"):
        assert shell(root, apply + suffix) == "deny"
    assert shell(root, "oh-bros apply front --mode apply") == "deny"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET queue_dispatch_gen=0 WHERE run_id='mine'")
    assert shell(root, apply) == shell(root, "oh-bros exec " + tid) == "deny"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET requeue_requested=1 WHERE item_id=?", (row["item_id"],))
    assert pre(root, "oh_bros_prepare", run_id="new", project_root=str(path)) == "deny"
    assert h.handle_stop(dict(root, terminationReason="ERROR"))["decision"] == "allow"
    assert db.get_queue_item(row["item_id"])["state"] == "running"


@pytest.mark.parametrize("reason", ["USER_CANCELED", "ERROR"])
def test_only_final_root_stop_releases(env, root, reason):
    db, _, _, _ = env
    row, path = engine.start(env)
    (path / "b.py").write_bytes(b"pass\n" * 51)
    for event in (dict(fullyIdle=False), dict(continuationActive=True),
                  dict(conversationId="child", parentConversationId="root-0"), dict(isSubagent=True)):
        h.handle_stop({**root, **event, "terminationReason": reason})
        assert db.get_queue_item(row["item_id"])["state"] == "running"
    assert h.handle_stop(root)["decision"] == "continue"
    assert ag.read_running_flag(db.db_path.parent)
    h.handle_stop(dict(root, terminationReason=reason))
    assert db.get_queue_item(row["item_id"])["outcome"] == "interrupted"
    assert not ag.read_running_flag(db.db_path.parent)


def test_queue_busy_timeout_does_not_affect_nonblocking_hooks(env):
    db, *_ = env
    for read_only in (True, False):
        for adapter, expected_ms in ((h._queue_hook_ledger, 250 if read_only else 1500), (h._existing_hook_ledger, 0)):
            with adapter(db.db_path, read_only=read_only)._tx() as conn:
                assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == expected_ms


def test_concurrent_stop_one_handoff_main_dirt_ignored(env, root):
    db, main, host, _ = env
    row, _ = engine.start(env)
    for name in ("one.py", "two.py"):
        (main / name).write_bytes(b"pass\n" * 51)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(h.handle_stop, [root, root]))
    assert all(r["decision"] == "allow" for r in results)
    assert db.get_queue_item(row["item_id"])["state"] == "handed_off"
    assert sum(m == "UpdateConversation" for m, _ in host.calls) == 1


@pytest.mark.parametrize("case", ["50", "51", "multi", "offline", "unverified"])
def test_stop_evidence_and_outcome(env, root, case, monkeypatch):
    db, _, host, _ = env
    row, path = engine.start(env)
    (path / "new.py").write_bytes(b"pass\n" * (50 if case in ("50", "unverified") else 51))
    if case == "multi":
        (path / "second.py").write_bytes(b"pass\n")
    if case == "offline":
        monkeypatch.setattr(h, "_is_confirmed_external_offline", lambda *a: True)
    if case != "unverified":
        delivery.verify_queue_item_isolation(db, row["item_id"])
    if case in ("51", "multi"):
        for _ in range(2):
            assert h.handle_stop(root)["decision"] == "continue"
            assert db.get_queue_item(row["item_id"])["state"] == "running"
    result = h.handle_stop(root)
    assert result["decision"] == "allow"
    assert db.get_queue_item(row["item_id"])["outcome"] == ("review" if case == "50" else "decision")
    assert host.calls[-1][1]["annotations"]["starred"] == (case != "50")
    assert json.loads(d._runtime(db, row, "stops").read_bytes())[-1]["allow"] == (case in ("50", "unverified"))


def test_foreground_two_phase_ownership_and_lease_warning(env, root):
    db, main, _, _ = env
    _, path = engine.start(env)
    front = dict(root, conversationId="first", lastUserInput="/bros-review first")
    peer = dict(root, conversationId="second", lastUserInput="/bros-review peer")
    cli = task(db, main, "cli")
    h.handle_pre_invocation(front)
    h.handle_pre_invocation(peer)
    created = {}
    assert pre(front, "oh_bros_prepare", project_root=str(main), run_id="cli") == "allow"
    queued = task(db, path, "queued")
    for caller, name, run in ((front, "oh_bros_prepare", "a"), (peer, "oh_bros_prepare_dag", "b")):
        args = {"project_root": str(main), "run_id": run, "command": "ignored"}
        assert pre(caller, name, **args) == "allow"
        created[run] = task(db, main, run)
        post = tool(caller, name, **args)
        h.handle_post_tool(dict(post, toolResponse={"ok": False, "run_id": run}))
        assert not db.get_run(run)["owner_conversation_id"]
        response = {"content": [{"text": json.dumps({"ok": True, "run_id": run})}]}
        h.handle_post_tool(dict(post, toolResponse=response))
        h.handle_post_tool(dict(post, conversationId="other", toolResponse=response))
        assert db.get_run(run)["owner_conversation_id"] == caller["conversationId"]
    a, b = created["a"], created["b"]
    assert pre(peer, "oh_bros_decide", run_id="a") == "deny"
    assert pre(front, "oh_bros_prepare_dag", run_id="b", project_root=str(main)) == "deny"
    assert pre(front, "oh_bros_prepare", run_id="fresh", project_root=str(main)) == "allow"
    assert pre(front, "oh_bros_prepare", run_id="fresh", project_root=str(path)) == "deny"
    assert not db.get_run_lease("a")
    db.acquire_run_lease("b", owner_id="second", holder_kind="host")
    assert "Run Lease Conflict" in json.dumps(h.handle_pre_invocation(front))
    assert "Run Lease Conflict" not in json.dumps(h.handle_pre_invocation(root))
    for caller, mine in ((front, a), (peer, b), (root, queued)):
        result = h.handle_stop(caller)
        assert mine in result["reason"]
        assert not any(t in result["reason"] for t in {a, b, cli, queued} - {mine})
    assert not db.get_run("cli")["owner_conversation_id"]
    assert shell(front, "oh-bros exec " + cli) == "allow"
    assert db.get_run("cli")["owner_conversation_id"] == "first"
    native = task(db, main, "native", native=True)
    child = dict(front, conversationId="child", parentConversationId="first")
    ack = tool(child, "oh_bros_native_ack", task_id=native, run_id="native")
    h.handle_post_tool(dict(ack, toolResponse={"ok": True, "task_id": a, "run_id": "native"}))
    assert not db.get_run("native")["owner_conversation_id"]
    h.handle_post_tool(dict(ack, toolResponse={"ok": True, "task_id": native, "run_id": "native"}))
    assert db.get_run("native")["owner_conversation_id"] == "first"


def test_partial_revert_invalidates_review_only_for_changed_root(env, root):
    db, main, _, _ = env
    _, path = engine.start(env)
    assert h.handle_stop(root)["decision"] == "allow"
    second = dict(root, lastUserInput="edit both roots")
    h.handle_pre_invocation(second)
    for folder in (main, path):
        (folder / "large.py").write_bytes(b"pass\n" * 51)
        (folder / "small.py").write_bytes(b"pass\n")
    assert h.handle_stop(second)["decision"] == "continue"
    clocks = session()["workspace_edits"]
    passed(db, main, "main-review")
    passed(db, path, "first-review")
    (path / "small.py").unlink()
    assert h.handle_stop(second)["decision"] == "continue"
    updated = session()["workspace_edits"]
    assert updated[str(path)] > clocks[str(path)]
    assert updated[h._normalize_root(str(main))] == clocks[h._normalize_root(str(main))]
    passed(db, path, "new-review")
    assert h.handle_stop(second) == {"decision": "allow"}


def test_dual_root_new_edits_need_independent_reviews_and_release_revokes(env, root):
    db, main, _, _ = env
    row, path = engine.start(env)
    db.ensure_run("original", str(path))
    assert h.handle_stop(root)["decision"] == "allow"
    assert pre(root, "oh_bros_prepare", project_root=str(path), run_id="original") == "allow"
    assert pre(dict(root, conversationId="other"), "oh_bros_decide", run_id="original") == "deny"
    second = dict(root, lastUserInput="please adjust both")
    h.handle_pre_invocation(second)
    assert set(session()["preexisting_dirty"]) == {h._normalize_root(str(main)), str(path)}
    passed(db, path, "old")
    for folder in (main, path):
        for name in ("one.py", "two.py"):
            (folder / name).write_bytes(b"pass\n")
    h.handle_pre_invocation(second)
    assert not any(session()["preexisting_dirty"].values())
    assert h.handle_stop(second)["decision"] == "continue"
    passed(db, main, "main-review")
    assert h.handle_stop(second)["decision"] == "continue"
    passed(db, path, "snapshot-review")
    assert h.handle_stop(second) == {"decision": "allow"}
    assert json.loads(d._runtime(db, row, "stops").read_bytes())[-1]["phase"] == "handed_off"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET scope_released=1")
    assert pre(root, "oh_bros_decide", run_id="original") == "deny"
    assert pre(root, "oh_bros_decide", run_id="snapshot-review") == "deny"
    assert pre(root, "oh_bros_decide", run_id="main-review") == "allow"


def test_dual_root_exec_first_and_native_receipt(env, root):
    db, main, _, _ = env
    _, path = engine.start(env)
    engine.stop(env, db.list_queue_items()[0])
    tid = task(db, path, "second")
    (path / "prior.py").write_bytes(b"pass\n")
    second = dict(root, invocationNum=2, lastUserInput="more")
    assert shell(second, "oh-bros exec " + tid) == "allow"
    assert db.get_run("second")["owner_conversation_id"] == "root-0"
    assert db.get_run_lease("second")["owner_id"] == "root-0"
    assert session()["preexisting_dirty"][str(path)][str(path / "prior.py")]
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='cancelled' WHERE task_id=?", (tid,))
    review = task(db, path, "reader", native=True, review=True)
    h.handle_post_tool(tool(dict(second, prompt=f"[oh-bros task={review}]"), "read_file", Path="a.py"))
    log = db.db_path.parent / "runs/reader/tasks" / review / "a1/host_read_files.jsonl"
    assert Path(json.loads(log.read_text())["path"]) == path / "a.py"
    (path / "big.py").write_bytes(b"pass\n" * 51)
    assert h.handle_stop(second)["decision"] == "continue"
    assert not (main / "big.py").exists()


def test_applied_tree_is_discounted_across_turns_but_new_deviations_are_counted(env, root, monkeypatch):
    db, _, _, _ = env
    row, path = engine.start(env)
    before = row["base_fingerprint"]
    db.ensure_run("write", str(path), base_commit=before)
    tid = task(db, path, "write", write=True)
    for name in ("one.py", "two.py"):
        (path / name).write_bytes(b"pass\n" * 60)
        h.handle_post_tool(tool(root, "write_file", Path=str(path / name)))
    tip = engine.pin(path, before)
    db.mark_task_integrated(run_id="write", task_id=tid, status="merged", commit_sha=tip)
    db.set_run_applied("write", applied_state="applied")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='accepted'")
    monkeypatch.setattr(d, "_evidence", lambda *a: dict(
        proof_ok=True, state_id="git:" + tip, review_task_id="passed", active_failures=[],
    ))
    with monkeypatch.context() as mp:
        mp.setattr(h, "_has_fresh_passing_external_review", lambda *a: pytest.fail("reviewed tree gated again"))
        assert h.handle_stop(root) == {"decision": "allow"}
        assert not session()["seen_dirty_fingerprints"]
        second = dict(root, lastUserInput="another look")
        h.handle_pre_invocation(second)
        assert h.handle_stop(second) == {"decision": "allow"}
    third = dict(root, lastUserInput="delete one")
    h.handle_pre_invocation(third)
    (path / "two.py").unlink()
    engine.pin(path, tip)
    assert h.handle_stop(third)["decision"] == "continue"


@pytest.mark.parametrize("broken", ["copy", "manifest"])
def test_p4_snapshot_counts_fail_closed_and_no_client_scan(p4env, monkeypatch, broken):
    host_env, _, _ = p4env
    root = attach(monkeypatch, host_env)
    _, path = engine.start(host_env)
    monkeypatch.setattr(h, "_detect_p4_for_hooks", lambda *a: pytest.fail("P4 client probed"))
    engine.change(path)
    (path / "z.py").unlink()
    (path / "new.py").write_bytes(b"a=1\nb=2\n")
    assert h._root_supports_dirty_scan(path, allow_p4=True)
    files, ok = h._discover_dirty_core_files_compat(str(path))
    assert ok and {Path(n).name for n in files} == {"a.py", "z.py", "new.py"}
    assert h._count_git_changed_lines(files, str(path)) == 5
    assert h.handle_stop(root)["decision"] == "continue"
    damage = path / (".baseline/a.py" if broken == "copy" else "base_manifest.json")
    damage.chmod(0o600)
    damage.write_bytes(b"broken")
    assert not h._discover_dirty_core_files_compat(str(path))[1]
    assert h._count_git_changed_lines(files, str(path)) > 50
    assert h.handle_stop(root)["decision"] == "continue"


def test_clean_rechecks_ancestor_before_removal(env, root, monkeypatch):
    db, _, _, _ = env
    row, _ = engine.start(env)
    paths = resolve_paths()
    parent = paths.default_worktree_root / "oh-bros--t-0123456789"
    protected = parent / "isolation"
    protected.mkdir(parents=True)
    marker = protected / "a.py"
    marker.write_bytes(b"keep")
    size = setup._dir_size_no_follow

    def raced(entry):
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE queue_items SET isolation_path=? WHERE item_id=?",
                         (h._normalize_root(str(protected)), row["item_id"]))
        return size(entry)

    monkeypatch.setattr(setup, "_dir_size_no_follow", raced)
    assert setup.run_clean(paths=paths) == []
    assert marker.read_bytes() == b"keep"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET state='handed_off',dispatch_phase='',outcome='decision'")
    assert not setup.clean_safe_worktrees(paths)["removed"]
    assert marker.read_bytes() == b"keep"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET scope_released=1")
    setup.run_clean(paths=paths)
    assert not parent.exists()


def test_bridge_wake_and_worker_suppression(env, root, monkeypatch):
    calls = []
    for key, value in engine.ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(ag, "refresh_bridge", lambda db, path: calls.append(Path(path)))
    monkeypatch.setattr(d, "quick_check_and_wake", lambda db: calls.append(db.db_path))
    for handler in (h.handle_session_start, h.handle_pre_invocation, h.handle_stop):
        handler(root)
    assert calls == [env[1], env[0].db_path] * 3
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    h.handle_pre_invocation(root)
    assert len(calls) == 6


def test_index_damage_and_ancestry_conflicts_fail_closed(env, root):
    db, main, _, _ = env
    row, path = engine.start(env)
    flag = db.db_path.parent / "runtime/queue_running.flag"
    flag.write_bytes(b"[{}]")
    assert pre(root, "write_file", path=str(main / "bad.py")) == "deny"
    assert ag.read_running_flag(db.db_path.parent)[0]["item_id"] == row["item_id"]
    child = dict(root, conversationId="child", rootConversationId="root-0")
    assert pre(child, "edit_file", path=str(path / "ok.py")) == "allow"
    for ids in ({"parentConversationId": "different"}, {"rootConversationId": "different"},
                {"parentConversationId": "child"}):
        assert pre(dict(root, conversationId="child", **ids), "edit_file", path=str(main / "bad.py")) == "deny"
    assert h.handle_stop(dict(root, conversationId="child"))["decision"] == "allow"
    assert db.get_queue_item(row["item_id"])["state"] == "running"


def test_identity_must_come_from_host_first_line(env, root):
    db, main, host, _ = env
    observed = []

    def early(request):
        raw = request["prompt"][0]["text"]
        assert pre(root, "edit_file", path="x", prompt=raw) == "allow"
        assert pre(dict(root, lastUserInput="quoted\n" + raw), "edit_file", path="x") == "allow"
        wrong = dict(root, lastUserInput=raw.replace("dispatch_gen=1", "dispatch_gen=9"))
        assert pre(wrong, "edit_file", path=str(main / "bad")) == "deny"
        observed.append(ag.read_running_flag(db.db_path.parent)[0]["conversation_id"])
        assert pre(dict(root, initialPrompt=raw), "edit_file", path=str(main / "bad")) == "deny"
        observed.append(ag.read_running_flag(db.db_path.parent)[0]["conversation_id"])

    host.before_reply = early
    engine.start(env)
    assert observed == [None, "root-0"]


def test_same_generation_review_and_pending_are_not_borrowed(env, root):
    db, main, _, _ = env
    _, path = engine.start(env)
    tid = task(db, path, "queue")
    old = task(db, path, "old")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET queue_dispatch_gen=0 WHERE run_id='old'")
    for name in ("one.py", "two.py"):
        (path / name).write_bytes(b"pass\n")
    reminder = h.handle_stop(root)["reason"]
    assert tid in reminder and old not in reminder
    assert "workspace_diff" in h.handle_stop(root)["reason"]
    passed(db, main, "main-review")
    assert h.handle_stop(root)["decision"] == "continue"
    passed(db, path, "correct")
    assert h.handle_stop(root) == {"decision": "allow"}


def test_no_mcp_post_hook_reminder_does_not_claim_or_lend_review(env, root):
    db, main, _, _ = env
    front = dict(root, conversationId="front", lastUserInput="/bros-review")
    peer = dict(root, conversationId="peer", lastUserInput="/bros-review")
    h.handle_pre_invocation(front)
    h.handle_pre_invocation(peer)
    tid = task(db, main, "ambiguous")
    for tab in (front, peer):
        assert tid in h.handle_stop(tab)["reason"]
    assert not db.get_run("ambiguous")["owner_conversation_id"]
    assert shell(front, "oh-bros exec " + tid) == "allow"
    assert db.get_run("ambiguous")["owner_conversation_id"] == "front"
    assert pre(peer, "oh_bros_decide", run_id="ambiguous") == "deny"


def test_write_hot_paths(env, root):
    from time import perf_counter

    p = tool(dict(root, conversationId="ordinary"), "edit_file", path="ordinary.py")
    for active in (False, True):
        if active:
            engine.start(env)
        samples = []
        for _ in range(31):
            before = perf_counter()
            assert h.handle_pre_tool(p) == {"decision": "allow"}
            samples.append(perf_counter() - before)
        median = sorted(samples)[15]
        print(f"active={active} median={median * 1000:.3f} ms")
        assert median < 0.001


def test_anonymous_review_cannot_cross_two_unbound_tabs(env, root):
    db, main, _, _ = env
    front = dict(root, conversationId="front", lastUserInput="/bros-review first")
    peer = dict(root, conversationId="peer", lastUserInput="/bros-review peer")
    for tab in (front, peer):
        h.handle_pre_invocation(tab)
    for name in ("one.py", "two.py"):
        (main / name).write_bytes(b"pass\n")
    assert h.handle_stop(front)["decision"] == "continue"
    passed(db, main, "review", cid="other")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET owner_conversation_id='' WHERE run_id='review'")
    assert h.handle_stop(front)["decision"] == "continue"
    assert db.bind_interactive_run_owner("review", "front")
    assert h.handle_stop(front) == {"decision": "allow"}


def test_after_interruption_textless_exec_snapshots_both_roots(env, root):
    db, main, _, _ = env
    _, path = engine.start(env)
    (path / "a.py").write_bytes(b"pass\n" * 51)
    assert h.handle_stop(dict(root, terminationReason="ERROR"))["decision"] == "allow"
    tid = task(db, path, "repair")
    assert shell(root, "oh-bros exec " + tid) == "allow"
    state = session()
    assert state["explicit_oh_bros"] and set(state["preexisting_dirty"]) == {str(path), h._normalize_root(str(main))}
    assert state["preexisting_dirty"][str(path)][str(path / "a.py")]


def test_first_grandchild_teaches_parent_and_missing_cwd_cannot_rebase_writes(env, root):
    db, main, host, _ = env
    events = []

    def early(request):
        grandchild = dict(root, conversationId="grand", rootConversationId="root-0",
                          parentConversationId="parent", rootInitialPrompt=request["prompt"][0]["text"])
        events.append(pre(grandchild, "write_file", path=str(main / "x.py")))
        events.append(pre({"conversationId": "parent"}, "write_file", path=str(main / "x.py")))
        events.append(ag.read_running_flag(db.db_path.parent)[0]["conversation_id"])

    host.before_reply = early
    _, path = engine.start(env)
    assert events == ["deny", "deny", "root-0"]
    minimal = {"conversationId": "root-0"}
    assert pre(minimal, "write_file", path="unknown.py") == "deny"
    assert pre(minimal, "write_file", path=str(path / "known.py")) == "allow"
    assert shell(minimal, "pytest") == "deny"
