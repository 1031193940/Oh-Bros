"""Wave 3 acceptance through app tools, CLI, model tool, Hooks and the real dispatcher.

Git, SQLite, verifier and filesystem writes are real. ConversationService and the P4
server use the Wave 2 local endpoints. No external host or background daemon is needed.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import sqlite3
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import timedelta
from functools import partial
from pathlib import Path
from threading import Barrier, Event, local
from unittest.mock import Mock

import pytest

import test_mission_queue_wave1_prescan_conflict_spec as scan
import test_mission_queue_wave2a_engine_spec as engine
import test_mission_queue_wave2b_hooks_spec as hooks
import test_mission_queue_wave3a_backend_surface_spec as ui
from oh_bros import hooks_cmd as h
from oh_bros import setup_cmd
from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import compute_live_workspace_diff_sha256
from oh_bros.queue import ag_bridge, conflict, delivery
from oh_bros.queue import dispatcher as d
from oh_bros.storage import artifacts, sqlite_ledger
from oh_bros.storage.sqlite_ledger import Ledger, normalize_project_root
from oh_bros.ui import app_tools, service

env = engine.env
p4env = engine.p4env


def target(card):
    return {"item_id": card["item_id"], "expected_revision": card["revision"]}


def visible(key):
    return next(c for c in ui.page()["items"] if c["item_id"] == key)


def act(action, key, **kwargs):
    return ui.mutate(action, **target(visible(key)), **kwargs)


def enqueue(main, prompt="a.py first"):
    result = ui.mutate("enqueue", project_root=str(main), prompt=prompt)
    assert result["ok"], result
    return result["item"]["item_id"]


def dispatch(env):
    db, _, host, clock = env
    row = d.dispatch_next(db, host=host, clock=clock)
    assert row and row["dispatch_phase"] == "active", row
    return row, Path(row["isolation_path"])


def watch(env):
    db, _, host, clock = env
    return d.Watcher(db, host=host, clock=clock, sleep=clock.advance)


def connect(env, monkeypatch):
    # The tests drive the watcher explicitly. AC-14 exercises the actual launch decision.
    monkeypatch.setattr(d, "quick_check_and_wake", lambda ledger: False)
    monkeypatch.setattr(d, "delete_and_requeue_running_item", partial(d.delete_and_requeue_running_item, host=env[2]))
    return hooks.attach(monkeypatch, env)


@pytest.fixture
def root(env, monkeypatch):
    return connect(env, monkeypatch)


def sample(label, call, limit_ms):
    elapsed = []
    for _ in range(31):
        start = time.perf_counter_ns()
        result = call()
        elapsed.append((time.perf_counter_ns() - start) / 1e6)
        assert result
    elapsed.sort()
    print(f"{label} n=31 p50={elapsed[15]:.3f} p95={elapsed[29]:.3f} max={elapsed[-1]:.3f} ms "
          f"over={sum(x >= limit_ms for x in elapsed)}")
    assert elapsed[15] < limit_ms


def test_ac_01_ordinary_writes_never_open_sqlite_or_ask(env, root, monkeypatch):
    _, main, _, _ = env

    def ordinary(label, payload):
        event = hooks.tool(payload, "edit_file", path="ordinary.py")
        with monkeypatch.context() as mp:
            mp.setattr(sqlite3, "connect", lambda *a, **kw: pytest.fail("opened SQLite"))
            sample(label, lambda: h.handle_pre_tool(event) == {"decision": "allow"}, 1)

    ordinary("empty", root)
    key = enqueue(main)
    _, path = dispatch(env)
    ordinary("other workspace", dict(root, workspaceRoot=str(main.parent), conversationId="outside"))
    ordinary("same workspace", dict(root, conversationId="peer"))
    (path / "small.py").write_bytes(b"pass\n" * 50)
    assert h.handle_stop(root) == {"decision": "allow"}
    assert visible(key)["state"] == "handed_off"
    ordinary("second round", root)


def test_ac_02_competing_windows_first_write_precedes_http_reply(env, root, capsys):
    db, main, host, clock = env
    first = ui.command(capsys, "add", "--project-root", str(main), "a.py first")["item"]
    assert ui.model("enqueue", project_root=str(main), prompt="a.py second")["ok"]
    gate = Barrier(2)

    def before_reply(request):
        assert visible(first["item_id"])["dispatch_phase"] == "creating"
        early = dict(root, initialPrompt=request["prompt"][0]["text"])
        assert hooks.pre(early, "write_file", path=str(main / "a.py")) == "deny"
        bound = visible(first["item_id"])
        assert bound["conversation_id"] == "root-0" and bound["dispatch_phase"] == "active"
        request["id"] = "late-conflicting-id"

    host.before_reply = before_reply

    def claim(_):
        gate.wait()
        return d.dispatch_next(Ledger(db.db_path), host=host, clock=clock)

    with ThreadPoolExecutor(2) as pool:
        rows = list(pool.map(claim, range(2)))
    assert sum(bool(row) for row in rows) == 1
    assert len(host.items) == 1 and [name for name, _ in host.calls] == ["CreateConversation"]
    assert visible(first["item_id"])["conversation_id"] == "root-0"
    assert len(ui.page(state_filter="queued")["items"]) == 1


@pytest.mark.parametrize("point", ["claimed", "created", "unknown"])
def test_ac_03_crash_reopen_and_reconcile_without_resending(env, root, point):
    db, main, host, clock = env
    key = enqueue(main)
    if point == "claimed":
        assert d.claim_next(db, clock=clock)["item_id"] == key
    else:
        def crash(_):
            raise SystemExit("crash before the response is persisted")

        host.before_reply = crash
        with pytest.raises(SystemExit):
            d.dispatch_next(db, host=host, clock=clock)
        host.offline = point == "unknown"
    reopened = Ledger(db.db_path)
    clock.advance(44)
    assert d.reconcile_creating(reopened, key, clock=clock, host=host)["dispatch_phase"] == "creating"
    assert not any(name == "ListConversations" for name, _ in host.calls)
    clock.advance(1)
    recovered = d.reconcile_creating(reopened, key, clock=clock, host=host)
    assert host.calls[-1][0] == "ListConversations"
    if point == "claimed":
        assert visible(key)["state"] == "deleted"
        copy, = ui.page(state_filter="queued")["items"]
        assert copy["replaced_item_id"] == key and copy["sort_key"] == visible(key)["sort_key"]
        assert not copy["edit_lock_until"]
    elif point == "created":
        assert recovered["conversation_id"] == "root-0" and visible(key)["dispatch_phase"] == "active"
    else:
        assert visible(key)["dispatch_phase"] == "creating"
        assert ui.page()["global_config"]["cooldown_until"] > d._iso(clock())
        host.offline = False
        clock.advance(16)
        assert watch(env).cycle() and visible(key)["conversation_id"] == "root-0"
    d.reconcile_creating(reopened, key, clock=clock, host=host)
    assert sum(name == "CreateConversation" for name, _ in host.calls) == int(point != "claimed")
    assert len(ui.page()["items"]) == 1 + (point == "claimed")


def test_ac_04_root_child_grandchild_and_run_generation(env, root):
    db, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)
    mine = hooks.task(db, path, "mine")
    other = hooks.task(db, main, "front")
    for caller in (root, dict(root, conversationId="child", parentConversationId="root-0"),
                   dict(root, conversationId="grand", parentConversationId="child")):
        assert hooks.pre(caller, "edit_file", path=str(main / "a.py")) == "deny"
        assert hooks.pre(caller, "edit_file", path=str(path / "a.py")) == "allow"
        for command in ("bash script.sh", "git push", "git merge feature", "git checkout main",
                        "oh-bros exec " + other, "oh-bros apply front --mode apply",
                        "oh-bros apply mine --mode apply --override-reason x",
                        *(f"p4 {op} a.py" for op in ("edit", "add", "delete", "integrate", "unshelve", "submit"))):
            assert hooks.shell(caller, command) == "deny", command
        for name in ("oh_bros_prepare", "oh_bros_prepare_dag"):
            assert hooks.pre(caller, name, project_root=str(main)) == "deny"
        assert hooks.shell(caller, "oh-bros queue verify " + key) == "allow"
        assert hooks.shell(caller, "oh-bros apply mine --mode apply") == "allow"
    assert hooks.shell(root, "oh-bros exec " + mine) == "allow"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET queue_dispatch_gen=0 WHERE run_id='mine'")
    assert hooks.shell(root, "oh-bros apply mine --mode apply") == "deny"
    assert hooks.shell(root, "oh-bros exec " + mine) == "deny"


@pytest.mark.parametrize("isolated", [False, True])
def test_ac_04_only_isolation_dirty_scan_blocks_stop(env, root, isolated):
    _, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)
    for name in ("x.py", "y.py"):
        ((path if isolated else main) / name).write_bytes(b"x=1\n")
    assert h.handle_stop(root)["decision"] == ("continue" if isolated else "allow")
    assert visible(key)["state"] == ("running" if isolated else "handed_off")


@pytest.mark.parametrize("reason", ["ERROR", "USER_CANCELED"])
def test_ac_05_only_final_root_interruption_wins(env, root, reason):
    key = enqueue(env[1])
    row, path = dispatch(env)
    (path / "large.py").write_bytes(b"pass\n" * 51)
    for params in ({"fullyIdle": False}, {"continuationActive": True},
                   {"conversationId": "sub", "parentConversationId": "root-0"}):
        h.handle_stop(dict(root, terminationReason=reason, **params))
        assert visible(key)["state"] == "running"
    assert h.handle_stop(root)["decision"] == "continue"
    assert engine.stop(env, row, decision="block") is None
    watcher = watch(env)
    assert watcher.cycle() and watcher.cycle() and visible(key)["state"] == "running"
    h.handle_stop(dict(root, terminationReason=reason))
    assert visible(key)["outcome"] == "interrupted" and not visible(key)["scope_released"]


def test_ac_05_concurrent_stop_watcher_and_old_generation(env, root, monkeypatch):
    db, main, host, _ = env
    key = enqueue(main)
    row, _ = dispatch(env)
    watcher = watch(env)
    assert watcher.cycle()
    # Pause the second idle poll after it reads RUNNING, before the finish lock.
    # Stop can now commit while the watcher holds a stale row.
    observed, resume = Event(), Event()
    read_card = d._card

    def read_before_stop(ledger, item_id):
        current = read_card(ledger, item_id)
        if ledger is db and item_id == key and not observed.is_set():
            assert current["state"] == "running" and current["revision"] == row["revision"]
            observed.set()
            assert resume.wait(20)
        return current

    with monkeypatch.context() as patch, ThreadPoolExecutor(1) as pool:
        patch.setattr(d, "_card", read_before_stop)
        cycle = pool.submit(watcher.cycle)
        try:
            assert observed.wait(10)
            result = h.handle_stop(root)
            assert result["decision"] == "allow", result
            winner = visible(key)
            assert winner["state"] == "handed_off"
        finally:
            resume.set()
        assert cycle.result()
    assert visible(key) == winner
    assert not d.handoff_running_item(db, key, row["dispatch_gen"] - 1, "root-0", host=host)
    assert not engine.stop(env, row)
    assert sum(name == "UpdateConversation" for name, _ in host.calls) == 1
    assert not ag_bridge.read_running_flag(db.db_path.parent)


@pytest.mark.parametrize("binding", [True, False], ids=["bind", "stop"])
def test_queue_hooks_wait_for_writer_alongside_watcher(env, root, monkeypatch, binding):
    db, main, host, clock = env
    key = enqueue(main)
    watcher = watch(env)
    if binding:
        row = d.claim_next(db, clock=clock)
        d.allocate_isolation(db, row)
        host.items["root-0"] = {"id": "root-0", "state": {"runState": "RUN_STATE_RUNNING"}}
        first = dict(root, initialPrompt=d._prompt(row))
        hook = partial(hooks.pre, first, "edit_file", path=str(Path(row["isolation_path"]) / "a.py"))
    else:
        row, _ = dispatch(env)
        assert watcher.cycle()  # The next idle poll can win the same handoff as Stop.
        hook = partial(h.handle_stop, root)
    hooks.task(db, main, "foreground")
    post = hooks.tool(dict(root, conversationId="front"), "oh_bros_prepare", project_root=str(main))
    post["toolResponse"] = {"ok": True, "run_id": "foreground"}

    # Observe real SQLite attempts so a slow worker cannot start after the lock is released.
    connect_sqlite = sqlite3.connect
    worker = local()

    def traced_connect(*args, **kwargs):
        conn = connect_sqlite(*args, **kwargs)
        if hasattr(worker, "attempt"):
            conn.set_trace_callback(lambda sql: worker.attempt.set() if sql == "BEGIN IMMEDIATE" else None)
        return conn

    gate = Barrier(3, timeout=10)

    def race(call, attempt):
        worker.attempt = attempt
        gate.wait()
        return call()

    calls = (hook, partial(h.handle_post_tool, post), watcher.cycle)
    attempts = [Event() for _ in calls]
    with monkeypatch.context() as patch, ThreadPoolExecutor(3) as pool:
        patch.setattr(sqlite3, "connect", traced_connect)
        with db._tx(immediate=True):
            futures = [pool.submit(race, call, event) for call, event in zip(calls, attempts, strict=True)]
            assert all(event.wait(5) for event in attempts)
            assert not wait(futures, timeout=0.05, return_when=FIRST_COMPLETED).done
        result, posted, cycled = (future.result() for future in futures)
    assert posted == {} and cycled
    assert db.get_run("foreground")["owner_conversation_id"] == "front"
    winner = db.get_queue_item(key)
    assert winner["revision"] == row["revision"] + 1
    assert winner["conversation_id"] == "root-0"
    if binding:
        assert result == "allow" and winner["dispatch_phase"] == "active"
    else:
        assert result == {"decision": "allow"} and winner["state"] == "handed_off"
        assert sum(name == "UpdateConversation" for name, _ in host.calls) == 1
        assert not ag_bridge.read_running_flag(db.db_path.parent)


@pytest.mark.parametrize("deleted", [False, True])
def test_ac_06_timeout_not_found_and_consecutive_idle(env, root, deleted):
    _, main, host, clock = env
    key = enqueue(main)
    row, path = dispatch(env)
    engine.change(path)
    watcher = watch(env)
    host.offline = True
    assert watcher.cycle() and visible(key)["state"] == "running"
    host.offline = False
    if deleted:
        host.items.clear()
        assert watcher.cycle()
        assert visible(key)["outcome"] == "interrupted" and visible(key)["scope_released"]
        assert not any(name == "UpdateConversation" for name, _ in host.calls)
    else:
        for state in ("IDLE", "BUSY", "IDLE"):
            host.items[row["conversation_id"]]["state"]["runState"] = "RUN_STATE_" + state
            clock.advance(3)
            assert watcher.cycle() and visible(key)["state"] == "running"
        assert watcher.cycle() and visible(key)["state"] == "handed_off"


@pytest.mark.parametrize("case", ["50", "51", "multi", "unverified", "question", "analysis", "offline", "missed", "cancel"])
def test_ac_07_zero_run_verification_and_stop_evidence(env, root, case, monkeypatch, capsys):
    db, main, host, _ = env
    key = enqueue(main, "先询问具体目标" if case == "question" else "分析 a.py")
    row, path = dispatch(env)
    if case not in ("question", "analysis"):
        (path / "feature.py").write_bytes(b"pass\n" * (51 if case in ("51", "offline") else 50))
    if case == "multi":
        (path / "extra.py").write_bytes(b"x=2\n")
    if case != "unverified":
        assert ui.command(capsys, "verify", key)["ok"]
        assert visible(key)["last_verified_ok"] and db.get_queue_item(key)["last_verified_fp"] == d.isolation_fingerprint(row)
    if case == "offline":
        monkeypatch.setattr(h, "_is_confirmed_external_offline", lambda *args: True)
    if case == "missed":
        watcher = watch(env)
        assert watcher.cycle() and watcher.cycle()
    else:
        if case in ("51", "multi"):
            for _ in range(2):
                assert h.handle_stop(root)["decision"] == "continue"
        event = dict(root, terminationReason="USER_CANCELED") if case == "cancel" else root
        assert h.handle_stop(event)["decision"] == "allow"
    outcome = {"50": "review", "cancel": "interrupted"}.get(case, "decision")
    assert visible(key)["outcome"] == outcome
    assert host.calls[-1][1]["annotations"]["starred"] == (outcome == "decision")
    assert not db.list_queue_runs(key, row["dispatch_gen"])
    if case in ("51", "multi", "offline", "missed"):
        assert "review" in act("merge", key)["message"]
    assert not (main / "feature.py").exists()


def task_result(db, tid, state, **observed):
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state=?,result_json=? WHERE task_id=?",
                     (state, json.dumps({"observed": observed}), tid))


def review(db, path, run="audit"):
    tid = hooks.task(db, path, run, review=True)
    task_result(db, tid, "succeeded", review_target="workspace_diff", review_verdict="pass",
                diff_sha256=compute_live_workspace_diff_sha256(path, ledger=db))


@pytest.mark.parametrize("case", ["accepted", "queued", "failed", "succeeded", "rejected_review"])
def test_ac_07_all_runs_must_settle_before_review_or_merge(env, root, case):
    db, main, _, _ = env
    key = enqueue(main)
    row, path = dispatch(env)
    task_result(db, hooks.task(db, path, "explore"), "succeeded")
    writer, _ = db.prepare_task(run_id="implement", project_root=str(path), request_id="impl",
                                brief=TaskBrief(goal="change", access="write", write_scope=["a.py"]),
                                family="author", agent_id="writer", model=None, effort=None)
    task_result(db, writer["task_id"], "accepted" if case == "rejected_review" else case)
    engine.change(path)
    if case == "rejected_review":
        task_result(db, hooks.task(db, path, "failed-review", review=True), "succeeded", review_verdict="fail")
    review(db, path)
    assert act("verify", key)["ok"]
    engine.stop(env, row)
    if case == "accepted":
        assert visible(key)["outcome"] == "review"
        assert act("merge", key)["ok"]
        assert "return 10" in (main / "a.py").read_text()
    else:
        assert visible(key)["outcome"] == "decision"
        assert "unsettled" in act("merge", key)["message"]
        assert (main / "a.py").read_text() == engine.CODE


@pytest.mark.parametrize("backend", ["git", "p4"])
def test_ac_07_materialization_once_with_pinned_integration_proofs(backend, request, monkeypatch):
    env = request.getfixturevalue("env" if backend == "git" else "p4env")
    if backend == "p4":
        env, opened, writes = env
    db, main, _, _ = env
    connect(env, monkeypatch)
    key = enqueue(main)
    row, path = dispatch(env)
    run = "build"
    directory = db.db_path.parent / "runs" / run
    base = row["base_fingerprint"] if backend == "git" else ""
    db.ensure_run(run, str(path), base_commit=base)
    writer = hooks.task(db, path, run, write=True)
    if backend == "git":
        work = directory / "integration/worktree"
        engine.git(path, "worktree", "add", "-b", "candidate", str(work), base)
        engine.change(work)
        tip = engine.pin(work, base)
        db.set_run_integration_info(run, branch="candidate", worktree=str(work))
    else:
        baseline = shutil.copytree(path, directory / "baseline_snapshot")
        work = shutil.copytree(baseline, directory / "integration/snapshot")
        engine.change(work)
        manifest = {"files": {"a.py": {"op": "M", "baseline_sha256": d._snapshot_files(path)["a.py"],
                                       "new_sha256": d._snapshot_files(work)["a.py"]}}}
        (work.parent / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        db.set_run_integration_info(run, worktree=str(work))
        tip = ""
    db.mark_task_integrated(run_id=run, task_id=writer, status="merged", commit_sha=tip)
    task_result(db, writer, "accepted")
    proof = d._evidence(db, db.get_run(run))
    db.record_integration_verification(
        run, integration_state_id=proof["state_id"], spec_digest=proof["spec_digest"], passed=True,
        checks=[{"id": "smoke", "cmd": 'python -c "assert 1"', "passed": True, "exit_code": 0,
                 "mode": "must_pass", "verification_version": d.integrator.VERIFICATION_VERSION}],
    )
    audit, _ = db.prepare_task(run_id=run, project_root=str(path), request_id="audit", agent_id="reviewer",
                               family="external", model=None, effort=None,
                               brief=TaskBrief(goal="audit", role="verify_review", review_target="integration",
                                               upstream_refs=["blind-integration-full.md"]))
    task_result(db, audit["task_id"], "succeeded", family="external", review_target="integration",
                review_verdict="pass", review_coverage_ok=True, integration_state_id=proof["state_id"],
                spec_digest=proof["spec_digest"], review_policy_digest=proof["review_policy_digest"])
    proof = d._evidence(db, db.get_run(run))
    assert proof["proof_ok"] and proof["review_task_id"], proof
    apply = Mock(wraps=d.integrator.apply_run_to_main)
    monkeypatch.setattr(d.integrator, "apply_run_to_main", apply)
    assert engine.stop(env, row)["outcome"] == "review"
    assert not engine.stop(env, row) and apply.call_count == 1
    assert db.get_run(run)["applied_state"] == "applied"
    assert "return 10" in (path / "a.py").read_text() and (main / "a.py").read_text() == engine.CODE
    assert visible(key)["run_id"] == run and db.list_queue_item_scopes(key)
    if backend == "p4":
        assert not opened and not writes


@pytest.mark.parametrize("post_hook", [True, False])
def test_ac_08_foreground_ownership_reminders_and_leases(env, root, post_hook):
    db, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)
    cli_task = hooks.task(db, main, "cli")
    tabs = [dict(root, conversationId=name, lastUserInput="/bros-review") for name in ("left", "right")]
    for tab in tabs:
        h.handle_pre_invocation(tab)
    queued = hooks.task(db, path, "queued")
    assert visible(key)["run_id"] == "queued"
    if not post_hook:
        tid = hooks.task(db, main, "unbound")
        for tab in tabs:
            assert tid in h.handle_stop(tab)["reason"]
        assert not db.get_run("unbound")["owner_conversation_id"]
        assert hooks.shell(tabs[0], "oh-bros exec " + tid) == "allow"
        assert db.get_run("unbound")["owner_conversation_id"] == "left"
        assert hooks.pre(tabs[1], "oh_bros_decide", run_id="unbound") == "deny"
        return

    prepared = []
    for tab, name in zip(tabs, ("oh_bros_prepare", "oh_bros_prepare_dag"), strict=True):
        run = tab["conversationId"]
        args = dict(project_root=str(main), run_id=run)
        assert hooks.pre(tab, name, **args) == "allow"
        prepared.append(hooks.task(db, main, run))
        h.handle_post_tool(dict(hooks.tool(tab, name, **args), toolResponse={"ok": True, "run_id": run}))
        assert db.get_run(run)["owner_conversation_id"] == run
    assert not db.get_run_lease("left") and not db.get_run("cli")["owner_conversation_id"]
    db.acquire_run_lease("right", holder_kind="host", owner_id="right")
    assert "Run Lease Conflict" in json.dumps(h.handle_pre_invocation(tabs[0]))
    assert "Run Lease Conflict" not in json.dumps(h.handle_pre_invocation(root))
    for tab, mine in zip([*tabs, root], [*prepared, queued], strict=True):
        reminder = h.handle_stop(tab)["reason"]
        assert mine in reminder and all(t not in reminder for t in [*prepared, queued, cli_task] if t != mine)
    h.handle_stop(dict(root, terminationReason="USER_CANCELED"))
    assert visible(key)["state"] == "handed_off"
    assert hooks.pre(tabs[0], "oh_bros_decide", run_id="queued") == "deny"


def test_ac_09_native_stop_and_confirmed_destroy_have_distinct_histories(env, root):
    db, main, host, _ = env
    native = enqueue(main)
    dispatch(env)
    h.handle_stop(dict(root, terminationReason="USER_CANCELED"))
    assert visible(native)["outcome"] == "interrupted" and "root-0" in host.items
    prompt = "a.py first\n" + "保留完整需求" * 1400
    key = enqueue(main, prompt)
    row, path = dispatch(env)
    assert act("requeue", key)["error"] == "confirm_destroy_required"
    host.keep = True
    failed = act("requeue", key, confirm_destroy=True)
    assert failed["error"] == "requeue_pending"
    caller = dict(root, conversationId=row["conversation_id"])
    assert hooks.pre(caller, "write_file", path=str(main / "a.py")) == "deny"
    assert path.exists() and visible(key)["state"] == "running" and not ui.page(state_filter="queued")["items"]
    host.keep = False
    reply = act("requeue", key, confirm_destroy=True)
    copy = reply["item"]
    assert copy["edit_lock_until"] and copy["prompt_preview_truncated"] and reply["prompt"] == prompt
    assert not path.exists() and row["conversation_id"] not in host.items and "root-0" in host.items
    assert ui.mutate("requeue", **target(row), confirm_destroy=True)["item"] == copy
    h.handle_stop(caller)
    assert not engine.stop(env, row)
    assert ui.page(state_filter="queued")["items"] == [copy]
    assert visible(key)["state"] == "deleted"
    assert ui.mutate("save", **target(copy), owner=copy["edit_owner"], prompt=prompt + "。")["ok"]
    assert db.get_queue_item(copy["item_id"])["prompt"] == prompt + "。"


def test_ac_10_second_round_full_paused_dual_roots_and_fresh_proof(env, root):
    db, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)

    def protected():
        assert setup_cmd._path_forms(path)[0] in setup_cmd._collect_db_clean_state(db.db_path)[2]
        setup_cmd.run_clean(paths=resolve_paths())
        assert (path / "a.py").exists()

    protected()
    engine.change(path)
    assert act("verify", key)["ok"]
    fp1 = db.get_queue_item(key)["last_verified_fp"]
    assert h.handle_stop(root)["decision"] == "allow"
    protected()
    second = enqueue(main, "a.py second")
    assert dispatch(env)[0]["item_id"] == second
    assert ui.model("pause")["ok"]
    turn = dict(root, lastUserInput="继续微调")
    h.handle_pre_invocation(turn)
    assert hooks.pre(turn, "edit_file", path=str(path / "a.py")) == "allow"
    for name in ("one.py", "two.py"):
        (path / name).write_bytes(b"value=1\n")
    assert h.handle_stop(turn)["decision"] == "continue"
    hooks.passed(db, main, "main-audit")
    assert h.handle_stop(turn)["decision"] == "continue"
    pending = hooks.task(db, path, "interactive")
    task_result(db, pending, "needs_decision")
    assert "unsettled" in act("merge", key)["message"]
    task_result(db, pending, "accepted")
    assert "review" in act("merge", key)["message"]
    assert db.get_queue_item(key)["last_verified_fp"] != fp1
    review(db, path, "final")
    assert db.get_run("final")["origin_kind"] == "interactive"
    assert act("merge", key)["ok"]
    assert (main / "one.py").exists() and (main / "two.py").exists()
    assert visible(key)["scope_released"] and visible(second)["state"] == "running"


@pytest.mark.parametrize("backend,name", [("git", "a.py"), ("git", "new.py"), ("p4", "a.py")])
def test_workspace_review_then_three_line_edit_stop_and_merge(backend, name, request, monkeypatch):
    env = request.getfixturevalue("env") if backend == "git" else request.getfixturevalue("p4env")[0]
    db, main, _, _ = env
    root = connect(env, monkeypatch)
    key = enqueue(main)
    row, path = dispatch(env)
    first = b"x=1\n" * 60
    (path / name).write_bytes(first)
    assert h.handle_stop(root)["decision"] == "continue"
    review(db, path)
    assert act("verify", key)["ok"]
    assert h.handle_stop(root) == {"decision": "allow"}
    assert visible(key)["outcome"] == "review"
    turn = dict(root, lastUserInput="add three lines")
    h.handle_pre_invocation(turn)
    final = first + b"y=2\n" * 3
    (path / name).write_bytes(final)
    assert h.handle_stop(turn) == {"decision": "allow"}
    base = d.compute_reviewed_isolation_baseline(db, key)
    assert base.run_id == "audit" and base.fingerprint == db.get_queue_item(key)["last_verified_fp"]
    if backend == "p4":
        assert (base.snapshot / name).read_bytes() == first
    result = act("merge", key)
    assert result["ok"], result
    assert (main / name).read_bytes() == final


def test_workspace_review_chains_into_later_integration(env, root, monkeypatch):
    db, main, _, _ = env
    key = enqueue(main)
    row, path = dispatch(env)
    (path / "new.py").write_bytes(b"x=1\n" * 60)
    assert h.handle_stop(root)["decision"] == "continue"
    review(db, path)
    assert h.handle_stop(root) == {"decision": "allow"}
    before = engine.pin(path, row["base_fingerprint"])
    db.ensure_run("build", str(path), base_commit=before)
    writer, _ = db.prepare_task(run_id="build", project_root=str(path), request_id="impl",
                                brief=TaskBrief(goal="change", access="write", write_scope=["a.py"]),
                                family="author", agent_id="writer", model=None, effort=None)
    (path / "a.py").write_bytes(b"y=2\n" * 60)
    tip = engine.pin(path, before)
    db.mark_task_integrated(run_id="build", task_id=writer["task_id"], status="merged", commit_sha=tip)
    task_result(db, writer["task_id"], "accepted")
    db.set_run_applied("build", applied_state="applied")
    monkeypatch.setattr(d, "_evidence", lambda *a: dict(
        proof_ok=True, state_id="git:" + tip, review_task_id="pass", active_failures=[],
    ))
    base = d.compute_reviewed_isolation_baseline(db, key)
    assert base.continuous and base.run_id == "build" and base.fingerprint == d.isolation_fingerprint(row)
    turn = dict(root, lastUserInput="adjust after integration")
    h.handle_pre_invocation(turn)
    (path / "a.py").write_bytes(b"y=2\n" * 63)
    assert h.handle_stop(turn) == {"decision": "allow"}
    result = act("merge", key)
    assert result["ok"], result
    assert (main / "a.py").read_bytes() == b"y=2\n" * 63


@pytest.mark.parametrize("damage", ["review", "copy"])
def test_workspace_review_revalidates_p4_pin(p4env, monkeypatch, damage):
    env, _, _ = p4env
    db, main, _, _ = env
    root = connect(env, monkeypatch)
    key = enqueue(main)
    row, path = dispatch(env)
    (path / "a.py").write_bytes(b"x=1\n" * 60)
    review(db, path)
    engine.stop(env, row)
    base = d.compute_reviewed_isolation_baseline(db, key)
    assert base.run_id == "audit"
    if damage == "review":
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE tasks SET state='superseded' WHERE run_id='audit'")
    else:
        (base.snapshot / "a.py").write_bytes(b"corrupt")
    turn = dict(root, lastUserInput="adjust")
    h.handle_pre_invocation(turn)
    (path / "a.py").write_bytes(b"x=1\n" * 63)
    assert not d.compute_reviewed_isolation_baseline(db, key).run_id
    assert h.handle_stop(turn)["decision"] == "continue"
    assert "review" in act("merge", key)["message"]


def test_workspace_review_deletion_is_a_real_delta(env, root):
    db, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)
    (path / "large.py").write_bytes(b"x=1\n" * 60)
    engine.change(path)
    assert h.handle_stop(root)["decision"] == "continue"
    review(db, path)
    assert h.handle_stop(root) == {"decision": "allow"}
    turn = dict(root, lastUserInput="delete reviewed file")
    h.handle_pre_invocation(turn)
    (path / "large.py").unlink()
    assert h.handle_stop(turn)["decision"] == "continue"
    assert hooks.session()["seen_dirty_fingerprints"][str(path / "large.py")] == "<deleted>"
    review(db, path, "updated")
    assert h.handle_stop(turn) == {"decision": "allow"}
    assert act("merge", key)["ok"]


@pytest.mark.parametrize("case", ["missing", "corrupt", "restored", "error"])
def test_p4_rollback_preimage_or_full_workspace_review(p4env, monkeypatch, case):
    env, _, _ = p4env
    db, main, _, _ = env
    root = connect(env, monkeypatch)
    key = enqueue(main)
    row, path = dispatch(env)
    engine.change(path)
    d.record_stop_evidence(db, key, row["dispatch_gen"], row["conversation_id"], normal_allow=True, turn="prior")
    prior = d._snapshot_files(path)
    directory = db.db_path.parent / "runs/build"
    backup = directory / "rollback_backup"
    backup.mkdir(parents=True)
    if case in {"restored", "corrupt"}:
        (backup / "a.py").write_bytes((path / "a.py").read_bytes() if case == "restored" else b"bad")
    (path / "a.py").write_bytes(b"x=1\n" * 60)
    work = shutil.copytree(path, directory / "integration/snapshot")
    op = dict(rel="a.py", had_orig=True, baseline_sha256=prior["a.py"], new_sha256=d._snapshot_files(work)["a.py"])
    (directory / "rollback_manifest.json").write_text(json.dumps({"ops": [op]}), encoding="utf-8")
    writer, _ = db.prepare_task(run_id="build", project_root=str(path), request_id="impl",
                                brief=TaskBrief(goal="change", access="write", write_scope=["a.py"]),
                                family="author", agent_id="writer", model=None, effort=None)
    db.set_run_integration_info("build", worktree=str(work))
    db.mark_task_integrated(run_id="build", task_id=writer["task_id"], status="merged", commit_sha="")
    task_result(db, writer["task_id"], "accepted")
    db.set_run_applied("build", applied_state="applied")
    monkeypatch.setattr(d, "_evidence", lambda *a: dict(proof_ok=True, review_task_id="pass", active_failures=[]))
    if case == "error":
        monkeypatch.setattr(d, "_snapshot_run", Mock(side_effect=ValueError("unavailable intermediate proof")))
    else:
        base = d.compute_reviewed_isolation_baseline(db, key)
        if case == "restored":
            assert base.continuous and base.run_id == "build" and base.exempt_lines == 2
            assert h.handle_stop(root) == {"decision": "allow"}
            return
        assert not base.continuous
    assert h.handle_stop(root)["decision"] == "continue"
    review(db, path)
    assert h.handle_stop(root) == {"decision": "allow"}
    assert act("merge", key)["ok"]


@pytest.mark.parametrize("extra", [1, 30])
def test_ac_10_cumulative_delta_and_implicit_reverification(env, root, extra, monkeypatch):
    _, main, _, _ = env
    key = enqueue(main)
    _, path = dispatch(env)
    file = path / "new.py"
    file.write_bytes(b"x=1\n" * 30)
    assert act("verify", key)["ok"]
    assert h.handle_stop(root)["decision"] == "allow"
    turn = dict(root, lastUserInput="继续")
    h.handle_pre_invocation(turn)
    file.write_bytes(b"x=1\n" * (30 + extra))
    assert h.handle_stop(turn)["decision"] == ("allow" if extra == 1 else "continue")
    checks = Mock(wraps=delivery._checks)
    monkeypatch.setattr(delivery, "_checks", checks)
    result = act("merge", key)
    assert checks.call_count == 1
    if extra == 1:
        assert result["ok"] and (main / "new.py").read_bytes() == b"x=1\n" * 31
    else:
        assert "review" in result["message"] and not (main / "new.py").exists()


@pytest.mark.parametrize("backend", ["git", "p4"])
@pytest.mark.parametrize("conflicting", [False, True])
def test_ac_11_three_way_preflight_and_delivery(backend, conflicting, request, monkeypatch, capsys):
    if backend == "git":
        env = request.getfixturevalue("env")
    else:
        env, opened, writes = request.getfixturevalue("p4env")
    db, main, _, _ = env
    connect(env, monkeypatch)
    if conflicting and backend == "git":
        (main / "z.py").write_bytes(b"z=1\n")
        engine.pin(main, engine.git(main, "rev-parse", "HEAD"))
    assert ui.model("config", max_concurrent=2)["ok"]
    first = enqueue(main)
    row, a = dispatch(env)
    engine.change(a)
    if conflicting:
        (a / "z.py").write_bytes(b"z=2\n")
        (main / "z.py").write_bytes(b"z=3\n")
        if backend == "git":
            head = engine.pin(main, engine.git(main, "rev-parse", "HEAD"))
            index = engine.git(main, "ls-files", "--stage")
        review(db, a)
        engine.stop(env, row)
        result = act("merge", first)
        assert not result["ok"] and "z.py" in result["message"], result
        assert a.exists() and not visible(first)["scope_released"]
        assert (main / "a.py").read_text() == engine.CODE and (main / "z.py").read_bytes() == b"z=3\n"
        if backend == "git":
            assert engine.git(main, "rev-parse", "HEAD") == head and engine.git(main, "ls-files", "--stage") == index
        else:
            assert not opened and not writes
        return

    second = enqueue(main, "a.py second")
    other, b = dispatch(env)
    engine.change(b, 2, 20)
    for card in (row, other):
        engine.stop(env, card, normal_allow=True)
    checks = Mock(wraps=delivery._checks)
    monkeypatch.setattr(delivery, "_checks", checks)
    assert ui.command(capsys, "merge", first)["ok"]
    if backend == "p4":
        assert "another CL" in act("merge", second)["message"]
        assert act("merge", second, changelist="77")["receipt"]["change"] == "77"
        assert opened == {"a.py": ("77", "edit")} and writes == ["change", "edit"]
    else:
        assert act("merge", second)["receipt"]["commit"] == engine.git(main, "rev-parse", "HEAD")
        assert checks.call_count == 3 and checks.call_args.args[0] not in (main, a, b)
    assert (main / "a.py").read_text() == engine.CODE.replace("1", "10").replace("2", "20")
    assert not a.exists() and not b.exists()
    assert all(visible(k)["scope_released"] for k in (first, second))


def test_ac_12_unlock_one_edge_then_release_occupancy(env, root, capsys):
    _, main, _, _ = env
    a = enqueue(main, "a.py")
    row, path = dispatch(env)
    engine.change(path)
    engine.change(path, 2, 20)
    engine.stop(env, row, normal_allow=True)
    b = ui.command(capsys, "add", "--project-root", str(main), "a.py first")["item"]
    c = ui.model("enqueue", project_root=str(main), prompt="a.py second")["item"]
    assert b["blockers"] == c["blockers"] == [a]
    released = ui.mutate("unlock", **target(b), blocker=a)["item"]
    assert released["ignored_blockers"] == [a] and released["state"] == "queued"
    assert visible(c["item_id"])["blockers"] == [a] and not visible(a)["scope_released"]
    assert act("release", a)["error"] == "confirm_release_required"
    assert act("release", a, confirm_release=True)["item"]["scope_released"]
    assert visible(c["item_id"])["state"] == "queued" and (main / "a.py").read_text() == engine.CODE


def test_ac_13_paused_layers_drain_first_turns_then_use_latest_head(env, root, capsys):
    db, main, host, clock = env
    assert ui.mutate("config", max_concurrent=2, expected_revision=ui.page()["global_config"]["revision"])["ok"]
    first, second = [enqueue(main, f"a.py {name}") for name in ("first", "second")]
    watcher = watch(env)
    assert watcher.cycle()
    assert {item["item_id"] for item in ui.page(state_filter="running")["items"]} == {first, second}
    assert ui.command(capsys, "pause")["ok"]
    assert ui.model("pause", project_root=str(main))["ok"]
    last = enqueue(main, "a.py first")
    for cid in host.items:
        assert h.handle_stop(dict(root, conversationId=cid))["decision"] == "allow"
    handed = ui.page(state_filter="handed_off")["items"]
    assert len(handed) == 2 and all(c["outcome"] == "decision" for c in handed)
    assert ui.command(capsys, "resume", "--project-root", str(main))["ok"]
    engine.change(main)
    head = engine.pin(main, engine.git(main, "rev-parse", "HEAD"))
    clock.advance(3)
    assert watcher.cycle() and visible(last)["state"] == "queued" and len(host.items) == 2
    assert ui.mutate("resume", expected_revision=ui.page()["global_config"]["revision"])["ok"]
    assert watcher.cycle() and visible(last)["state"] == "running"
    assert db.get_queue_item(last)["base_fingerprint"] == head
    assert "return 10" in (Path(visible(last)["isolation_path"]) / "a.py").read_text()


@pytest.mark.parametrize("timer", ["lock", "cooldown"])
def test_ac_14_long_timer_keeps_watcher_alive_then_exits(env, root, timer):
    db, main, host, clock = env
    key = enqueue(main)
    if timer == "lock":
        assert act("acquire", key, ttl=65)["item"]["edit_lock_until"]
    else:
        db.update_queue_global_config(cooldown_until=d._iso(clock(), 65), cooldown_reason="test")
    sent = []
    host.before_reply = lambda request: sent.append(clock())
    before = clock()
    watch(env).run()
    assert len(sent) == 1 and sent[0] >= before + timedelta(seconds=64)
    assert clock() - sent[0] >= timedelta(seconds=30)
    assert visible(key)["state"] == "handed_off" and db.get_queue_global_config()["watcher_pid"] is None


@pytest.mark.parametrize("entry", ["session", "stop", "cli", "mcp", "page"])
def test_ac_14_external_change_wakes_from_all_five_entries(env, entry, monkeypatch, capsys):
    db, main, _, clock = env
    root = hooks.attach(monkeypatch, env)
    dirty = main / "untracked.py"
    dirty.write_bytes(b"pass\n")
    card = d.enqueue_item(db, main, "a.py first")
    assert card["defer_reason"] == "waiting_dirty_workspace"
    before = clock()
    watch(env).run()
    assert clock() - before >= timedelta(seconds=30) and not db.get_queue_global_config()["watcher_pid"]
    d._probe(db, lambda: None)
    sample(entry, lambda: not d.quick_check_and_wake(db), 5)
    dirty.unlink()
    launched = Event()
    probe = d.quick_check_and_wake
    monkeypatch.setattr(d, "quick_check_and_wake", partial(probe, launch=launched.set))
    for name, value in engine.ENV.items():
        monkeypatch.setenv(name, value)
    if entry == "session":
        h.handle_session_start(root)
    elif entry == "stop":
        h.handle_stop(root)
    elif entry == "cli":
        capsys.readouterr()  # Separate the timing report from the CLI's JSON document.
        assert ui.command(capsys, "status")["ok"]
    elif entry == "mcp":
        assert ui.model("list")["ok"]
    else:
        assert ui.page()["ok"]
    assert launched.wait(5)
    assert watch(env).cycle()
    assert db.get_queue_item(card["item_id"])["state"] == "running"


def test_ac_15_aliases_window_loss_and_bridge_redaction(env, root, tmp_path):
    db, main, _, _ = env
    sub = main / "src"
    sub.mkdir()
    other = tmp_path / "other"
    scan.repo(other, {"a.py": engine.CODE.encode()})
    assert ag_bridge.refresh_bridge(db, other, env={**engine.ENV, "ANTIGRAVITY_PROJECT_ID": "other"})
    a, b, c = enqueue(main), enqueue(sub), enqueue(other)
    assert visible(a)["norm_project_root"] == visible(b)["norm_project_root"] and visible(b)["subdir_hint"] == "src"
    assert len(ui.page()["workspaces"]) == 2
    data = db.db_path.parent
    norm = normalize_project_root(main)
    assert ag_bridge.remove_binding(data, norm, ag_bridge.get_binding(data, norm))
    assert watch(env).cycle()
    assert visible(a)["defer_reason"] == visible(b)["defer_reason"] == "missing_project_binding"
    assert visible(c)["state"] == "running"
    assert not ui.page(project_root=str(sub))["workspaces"][0]["binding_ready"]
    bridge = data / "runtime/ag_bridge.json"
    assert not artifacts.read_artifact_slice(bridge)["exists"]
    for response in (ui.page(), ui.model("list")):
        raw = json.dumps(response)
        for secret in ("csrf_token", "ls_address", "dispatch_token", "never-emit-this", "127.0.0.1:3210"):
            assert secret not in raw


def test_ac_15_v6_upgrade_twice_then_foreground_priority_and_aging(env, root, monkeypatch):
    db, main, _, clock = env
    old = hooks.task(db, main, "existing")
    with db._tx(immediate=True) as conn:
        for table in ("queue_item_scopes", "queue_items", "queue_workspace_policies", "queue_global_config"):
            conn.execute(f"DROP TABLE {table}")
        conn.execute("DROP INDEX idx_lease_queue_priority")
        conn.execute("ALTER TABLE lease_queue DROP COLUMN priority")
        for name in ("owner_conversation_id", "origin_kind", "queue_item_id", "queue_dispatch_gen", "logical_workspace_root"):
            conn.execute(f"ALTER TABLE runs DROP COLUMN {name}")
        conn.execute("UPDATE schema_meta SET value='6' WHERE key='version'")
    for _ in range(2):
        db = Ledger(db.db_path)
        assert db.get_task(old)["run_id"] == "existing" and db.get_run("existing")["origin_kind"] == "interactive"
        assert ui.page()["global_config"]["max_concurrent"] == 1
    enqueue(main)
    _, path = dispatch(env)
    back = hooks.task(db, path, "background")
    front = hooks.task(db, main, "foreground")
    monkeypatch.setattr(sqlite_ledger, "_now", clock)
    for tid in (back, old, front):
        assert db.try_claim_attempt_fence(task_id=tid, pid=os.getpid(), lease_ttl_s=600)[0] == 1

    def claim(tid, limit=1):
        return db.try_acquire_channel_lease(task_id=tid, pid=os.getpid(), attempt=1, bucket_key="same",
                                            max_global=limit, max_bucket=1, lease_ttl_s=600, queue_ttl_s=180)

    assert not claim(back, 0)
    lease = claim(front)
    assert lease and not claim(old) and not claim(back)
    assert db.list_lease_queue()[0]["task_id"] == old
    clock.advance(121)
    assert not claim(old) and db.list_lease_queue()[0]["task_id"] == back
    db.release_lease(lease)
    assert not claim(old) and claim(back)


def test_ac_16_5001st_caller_expands_signature_scope(env, root):
    db, main, _, _ = env
    oid = scan.git(main, "hash-object", "-w", "--stdin", data=b"")
    padding = "".join(f"100644 {oid}\tpad/{i:04}.txt\n" for i in range(4998))
    scan.git(main, "update-index", "--index-info", data=padding.encode())
    scan.put(main, "tests/zz.py", b"from a import first\nfirst()\n")
    scan.git(main, "add", "tests/zz.py")
    tracked = scan.git(main, "ls-files").splitlines()
    assert len(tracked) == 5001 and tracked[-1] == "tests/zz.py"
    # Keep the synthetic index clean so dirty-workspace deferral cannot mask a missed conflict.
    pad = "".join(name + "\n" for name in tracked if name.startswith("pad/"))
    scan.git(main, "update-index", "--skip-worktree", "--stdin", data=pad.encode())
    tree = engine.git(main, "write-tree")
    head = engine.git(main, "commit-tree", tree, "-m", "tracked callers", "-p", "HEAD")
    engine.git(main, "update-ref", "HEAD", head)
    assert not engine.git(main, "status", "--porcelain")
    key = enqueue(main, "a.py first signature")
    assert any(s["scope_kind"] == "whole_repo" for s in db.list_queue_item_scopes(key))
    assert d.claim_next(db)["item_id"] == key
    caller = enqueue(main, "tests/zz.py")
    assert visible(caller)["defer_reason"] == "waiting_conflict" and visible(caller)["blockers"] == [key]


def test_ac_16_header_overlap_disjoint_functions_and_measured_expansion(env, root):
    db, main, _, _ = env
    (main / "a.py").write_bytes(("LIMIT = 4\n" + engine.CODE).encode())
    engine.pin(main, engine.git(main, "rev-parse", "HEAD"))
    a = enqueue(main, "a.py LIMIT")
    row, path = dispatch(env)
    header = enqueue(main, "a.py LIMIT")
    first = enqueue(main)
    second = enqueue(main, "a.py second")
    assert visible(header)["blockers"] == [a]
    assert not visible(first)["blockers"] and not visible(second)["blockers"]
    engine.change(path)
    engine.stop(env, row, normal_allow=True)
    assert visible(header)["state"] == "queued" and visible(first)["blockers"] == [a]
    assert visible(second)["state"] == "queued"
    engine.change(path, 2, 20)
    conflict.refresh_isolation_scopes(db, a, expected_revision=visible(a)["revision"])
    assert visible(second)["blockers"] == [a] and visible(first)["blockers"] == [a]
    assert all(s["source"] == "measured" for s in db.list_queue_item_scopes(a))


def test_ac_17_packaged_dashboard_minimal_counts_and_byte_bounded_pages(env, root, monkeypatch):
    db, main, _, _ = env
    monkeypatch.delenv("OH_BROS_UI_HTML", raising=False)
    html = app_tools.oh_bros_dashboard_html()
    assert len(html.encode()) < 1024 * 1024 and "default-src 'none'" in html
    for tag in ("script", "style"):
        body, = re.findall(fr"<{tag}\b[^>]*>(.*?)</{tag}>", html, re.S)
        digest = base64.b64encode(hashlib.sha256(body.encode()).digest()).decode()
        assert f"{tag}-src 'sha256-{digest}'" in html
    assert all(marker in html for marker in ("queue_snapshot", "queue_mutate", "queue_counts", "confirm_destroy", "confirm_release"))
    prompt = '保留中文🙂"\\\n' * 2200
    expected = [f"item-{i:03d}" for i in range(65)]
    for i, key in reversed(list(enumerate(expected))):
        db.create_queue_item(item_id=key, norm_project_root=normalize_project_root(main), prompt=prompt, sort_key=i // 3)
    monkeypatch.setattr(service, "_discover", lambda *a: [])
    monkeypatch.setattr(service, "_overview_summary", lambda *a, **kw: {"long": "运行摘要" * 80000})
    overview = app_tools.oh_bros_dashboard(tab="queue").structured_content
    assert overview["initial_tab"] == "queue" and overview["truncated"] and "server_time" not in overview
    counts = overview["queue_counts"]
    assert counts == {"running": 0, "queued": 65, "deferred": 0, "handed_off": 0, "deleted": 0}
    assert len(json.dumps({"queue_counts": counts}).encode()) < 200 and "保留中文" not in json.dumps(overview, ensure_ascii=False)
    seen = []
    cursor = None
    while True:
        # ui.page measures both the actual CallToolResult and its UTF-8 structured content.
        page = ui.page(cursor=cursor, limit=100, project_root=str(main), state_filter="queued")
        assert page["items"] and len(page["items"]) < len(expected)
        for card in page["items"]:
            assert card["prompt_preview_truncated"] and prompt.startswith(card["prompt_preview"])
            seen.append(card["item_id"])
        assert len(seen) <= len(expected)
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == expected
    page = ui.page(limit=1)
    locked = act("acquire", expected[0])
    assert locked["prompt"] == prompt
    saved = ui.mutate("save", **target(locked["item"]), owner=locked["item"]["edit_owner"], prompt="a.py first")
    assert saved["ok"] and ui.mutate("hold", **target(locked["item"]))["error"] == "stale_revision"
    assert act("top", expected[1])["ok"]
    assert ui.page(cursor=page["next_cursor"])["error"] == "cursor_stale"
    assert ui.page(limit=1)["items"][0]["item_id"] == expected[1]
