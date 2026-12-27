"""Wave 2A protocol and delivery acceptance. Git is real, RPC and P4 endpoints are local doubles."""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier

import pytest

from oh_bros.contracts import TaskBrief
from oh_bros.quality.blind_review import build_blind_review_pack, compute_live_workspace_diff_sha256
from oh_bros.queue import ag_bridge as ag
from oh_bros.queue import delivery as m
from oh_bros.queue import dispatcher as d
from oh_bros.storage.artifacts import (
    index_artifact_file,
    is_sensitive_artifact,
    read_artifact_section,
    read_artifact_slice,
)
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger, normalize_project_root
from oh_bros.workspace import perforce

CODE = "def first():\n    return 1\n\n\n\ndef second():\n    return 2\n"
CHECK = 'verification:\n  frozen_checks:\n    - id: smoke\n      cmd: python -c "assert 1"\n'
ENV = {
    "ANTIGRAVITY_PROJECT_ID": "p",
    "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:3210",
    "ANTIGRAVITY_CSRF_TOKEN": "never-emit-this",
    "ANTIGRAVITY_WINDOW_PID": str(os.getpid()),
}


class Clock:
    def __init__(self):
        self.now = datetime.now(UTC)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


def git(path, *args):
    return subprocess.run(["git", *args], cwd=path, capture_output=True, check=True).stdout.decode().strip()


def pin(path, parent=None):
    git(path, "add", "-A")
    tree = git(path, "write-tree")
    tip = git(path, "commit-tree", tree, "-m", "queue fixture", *(["-p", parent] if parent else []))
    git(path, "update-ref", "HEAD", tip)
    return tip


class Host:
    def __init__(self):
        self.calls = []
        self.items = {}
        self.offline = False
        self.timeout = False
        self.before_reply = None
        self.keep = False
        self.pages = False

    def __call__(self, binding):
        return ag.ConversationService(binding, self.post)

    def post(self, url, headers, body):
        assert headers == {
            "Connect-Protocol-Version": "1",
            "Content-Type": "application/json",
            "x-antigravity-csrf-token": ENV["ANTIGRAVITY_CSRF_TOKEN"],
        }
        assert url.startswith("http://127.0.0.1:3210/product.v1.ConversationService/")
        method = url.split("/")[-1]
        self.calls.append((method, body))
        if self.offline:
            raise TimeoutError(headers)
        if method == "CreateConversation":
            cid = f"root-{sum(m == 'CreateConversation' for m, _ in self.calls) - 1}"
            item = {**body, "id": cid, "state": {"runState": "RUN_STATE_IDLE"}}
            self.items[cid] = item
            if self.before_reply:
                self.before_reply(item)
            if self.timeout:
                raise TimeoutError
            return 200, {"conversation": item}
        if method == "ListConversations":
            if self.pages and not body["pageToken"]:
                return 200, {"conversations": [], "nextPageToken": "next"}
            return 200, {"conversations": [i for i in self.items.values() if i["tags"] == body["tags"]]}
        cid = body["conversationId"]
        if cid not in self.items:
            return 404, {}
        if method == "GetConversation":
            return 200, {"conversation": self.items[cid]}
        if method == "DeleteConversation" and not self.keep:
            del self.items[cid]
        return 200, {}


@pytest.fixture
def env(tmp_path):
    main = tmp_path / "project"
    main.mkdir()
    git(main, "init", "-q", "-b", "main")
    git(main, "config", "core.autocrlf", "false")
    git(main, "config", "user.name", "Queue")
    git(main, "config", "user.email", "fixture@example.invalid")
    (main / "a.py").write_bytes(CODE.encode())
    (main / ".oh-bros.yaml").write_bytes(CHECK.encode())
    pin(main)
    db = Ledger(tmp_path / "data/oh-bros.sqlite")
    assert ag.refresh_bridge(db, main, env=ENV)
    return db, main, Host(), Clock()


def start(env, prompt="a.py first"):
    db, main, host, clock = env
    d.enqueue_item(db, main, prompt, clock=clock)
    row = d.dispatch_next(db, host=host, clock=clock)
    assert row and row["dispatch_phase"] == "active", row
    return row, Path(row["isolation_path"])


def stop(env, row, **kw):
    db, _, host, clock = env
    return d.handoff_running_item(
        db, row["item_id"], row["dispatch_gen"], row["conversation_id"], clock=clock, host=host, **kw
    )


def test_bridge_concurrent_refresh_redaction_and_connect_errors(env, tmp_path):
    db, main, host, _ = env
    data = db.db_path.parent
    norm = normalize_project_root(main)
    old = ag.get_binding(data, norm)
    assert old and ENV["ANTIGRAVITY_CSRF_TOKEN"] not in repr(old)
    assert not ag.refresh_bridge(db, main, env={}, source="stdio")
    assert not ag.refresh_bridge(db, main, env={**ENV, "ANTIGRAVITY_PROJECT_ID": "wrong"}, source="stdio")
    assert not ag.refresh_bridge(db, main, env={**ENV, "ANTIGRAVITY_LS_ADDRESS": "example.org:99"})
    assert ag.refresh_bridge(db, main, env=ENV, source="stdio")
    assert not ag.remove_binding(data, norm, old)

    def refresh(i):
        root = tmp_path / str(i)
        root.mkdir()
        return ag.refresh_bridge(db, root, env={**ENV, "ANTIGRAVITY_PROJECT_ID": str(i)})

    with ThreadPoolExecutor(4) as pool:
        assert all(pool.map(refresh, range(4)))
    path = data / "runtime/ag_bridge.json"
    assert is_sensitive_artifact(path) and len(json.loads(path.read_bytes())) == 5
    assert not read_artifact_slice(path)["exists"]
    assert not read_artifact_section(path, "token")["exists"]
    assert not index_artifact_file(path)["exists"]
    if os.name != "nt":
        assert path.stat().st_mode & 0o077 == 0
    host.offline = True
    with pytest.raises(ag.BridgeError) as err:
        host(old).get("missing")
    assert ENV["ANTIGRAVITY_CSRF_TOKEN"] not in str(err.value)
    for status, code, missing in (
        (404, "", True),
        (400, "not_found", True),
        (403, "not_found", False),
        (503, "unavailable", False),
    ):
        with pytest.raises(ag.BridgeError) as err:
            ag.ConversationService(old, lambda *a: (status, {"code": code})).get("x")
        assert isinstance(err.value, ag.NotFound) is missing


def test_concurrent_claim_and_early_hook(env):
    db, main, host, clock = env
    data = db.db_path.parent
    for name in ("first", "second"):
        d.enqueue_item(db, main, "a.py " + name)
    barrier = Barrier(2)

    def early(item):
        [idx] = ag.read_running_flag(data)
        assert idx["conversation_id"] is None
        assert re.fullmatch(r"dt-[0-9a-f]{16}", idx["dispatch_token"])
        assert item["tags"] == d._tags(idx)
        assert item["prompt"][0]["text"].startswith(d._envelope(idx) + "\n")
        for run in ("one", "two"):
            assert db.ensure_run(run, idx["isolation_path"])["owner_conversation_id"] == ""
        assert d._bind(db, idx, item["id"], clock)
        assert not d._bind(db, idx, "different", clock)
        assert all(db.get_run(k)["owner_conversation_id"] == item["id"] for k in ("one", "two"))

    host.before_reply = early

    def worker():
        barrier.wait()
        return d.dispatch_next(db, host=host, clock=clock)

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda _: worker(), range(2)))
    [row] = [r for r in results if r]
    assert row["conversation_id"] == "root-0" and len(host.calls) == 1
    (data / "runtime/queue_running.flag").unlink()
    ag.rebuild_running_flag(db)
    assert ag.read_running_flag(data)[0]["conversation_id"] == "root-0"
    assert stop(env, row, reason="USER_CANCELED")["scope_released"]
    assert not ag.read_running_flag(data) and stop(env, row) is None
    assert [m for m, _ in host.calls].count("UpdateConversation") == 1


@pytest.mark.parametrize("case", ["before_send", "after_send", "unknown", "offline", "confirmed"])
def test_crash_recovery_no_resend(env, case):
    db, main, host, clock = env
    d.enqueue_item(db, main, "a.py")
    host.timeout = host.pages = True
    row = d.claim_next(db, clock=clock) if case == "before_send" else d.dispatch_next(db, host=host, clock=clock)
    key = row["item_id"]
    if case in ("unknown", "confirmed"):
        host.items.clear()
    host.offline = case == "offline"
    clock.advance(44)
    assert d.reconcile_creating(db, key, host=host, clock=clock) == row
    clock.advance(1)
    result = d.reconcile_creating(db, key, host=host, clock=clock, creation_finished=lambda _: case == "confirmed")
    if case in {"before_send", "confirmed"}:
        assert result["replaced_item_id"] == key and result["sort_key"] == row["sort_key"]
        assert result["state"] == "queued" and not result["edit_lock_until"]
        assert db.get_queue_item(key)["state"] == "deleted"
        assert not ag.read_running_flag(db.db_path.parent)
    elif case == "after_send":
        assert result["conversation_id"] == "root-0"
        assert result["dispatch_phase"] == "active"
    else:
        assert result == row and db.get_queue_global_config()["cooldown_until"] > d._iso(clock())
    assert sum(name == "CreateConversation" for name, _ in host.calls) <= 1


def test_requeue_retains_protection_and_blocks_racing_stop(env):
    db, _, host, clock = env
    row, path = start(env)
    key = row["item_id"]
    host.keep = True

    def requeue(r):
        return d.delete_and_requeue_running_item(
            db, key, expected_revision=r["revision"], owner="alice", host=host, clock=clock
        )

    waiting = requeue(row)
    assert waiting["requeue_requested"] and path.exists() and stop(env, row) is None
    assert ag.read_running_flag(db.db_path.parent)
    host.keep = False
    new = requeue(waiting)
    assert new["edit_owner"] == "alice" and new["edit_lock_until"] and new["replaced_item_id"] == key
    assert requeue(row) == new and not path.exists() and len(db.list_queue_items()) == 2
    assert db.get_queue_item(key)["dispatch_gen"] == row["dispatch_gen"] + 1


def test_real_watcher_lease_idle_interruption_and_timers(env):
    db, main, host, clock = env
    row, path = start(env)
    watcher = d.Watcher(db, host=host, clock=clock, sleep=clock.advance)
    assert watcher.cycle() and not d.Watcher(db, host=host, clock=clock).renew()
    for state in ("RUN_STATE_BUSY", "RUN_STATE_IDLE"):
        host.items[row["conversation_id"]]["state"]["runState"] = state
        clock.advance(5)
        assert watcher.cycle()
    assert db.get_queue_item(row["item_id"])["state"] == "running"
    (path / "a.py").write_text("x=3\n")
    clock.advance(5)
    assert watcher.cycle()
    assert db.get_queue_item(row["item_id"])["outcome"] == "decision"
    assert host.calls[-1][1]["annotations"]["starred"]
    host.items.clear()
    from oh_bros.queue.conflict import release_scope

    release_scope(db, row["item_id"], expected_revision=db.get_queue_item(row["item_id"])["revision"])
    next_row, _ = start(env)
    host.items.clear()
    assert watcher.cycle()
    assert db.get_queue_item(next_row["item_id"])["scope_released"]
    card = d.enqueue_item(db, main, "a.py", clock=clock)
    locked = d.mutate_candidate(
        db, card["item_id"], "acquire", expected_revision=card["revision"], owner="editor", ttl=65, clock=clock
    )
    before = clock()
    watcher.run()
    assert clock() - before >= timedelta(seconds=95)
    assert db.get_queue_item(locked["item_id"])["state"] == "handed_off"
    assert db.get_queue_global_config()["watcher_pid"] is None


def test_candidate_revision_rescan_two_valves_and_capacity(env):
    db, main, host, clock = env
    (main / "sub").mkdir()
    card = d.enqueue_item(db, main / "sub", "first")
    assert card["subdir_hint"] == "sub"
    key = card["item_id"]

    def edit(old, action, **kwargs):
        return d.mutate_candidate(db, key, action, expected_revision=old["revision"], clock=clock, **kwargs)

    locked = edit(card, "acquire", owner="a", ttl=10)
    with pytest.raises(ConflictError):
        edit(card, "hold")
    locked = edit(locked, "renew", owner="a", ttl=20)
    clock.advance(21)
    with pytest.raises(ConflictError):
        edit(locked, "save", owner="a", prompt="too late")
    saved = edit(edit(locked, "acquire", owner="b"), "save", owner="b", prompt="a.py first")
    held = edit(saved, "hold")
    assert held["defer_reason"] == "manual_hold" and not d.dispatch_next(db, host=host, clock=clock)
    edit(held, "unhold")
    norm = card["norm_project_root"]
    d.configure_queue(db, expected_revision=db.get_queue_global_config()["updated_at"], paused=True, max_concurrent=2)
    for paused in (True, False):
        d.configure_queue(
            db,
            norm_project_root=norm,
            paused=paused,
            expected_revision=db.get_queue_workspace_policy(norm)["updated_at"],
        )
    assert not d.claim_next(db, clock=clock)
    d.configure_queue(db, expected_revision=db.get_queue_global_config()["updated_at"], paused=False)
    assert d.claim_next(db, clock=clock)["item_id"] == key


def pack_and_live(db, root, run_id):
    db.ensure_run(run_id, str(root))
    paths = d._paths(db)
    pack = build_blind_review_pack(run_id, target="workspace_diff", ledger=db, paths=paths)
    assert pack.diff_sha256 == compute_live_workspace_diff_sha256(root, run_dir=paths.runs_dir / run_id)
    assert pack.diff_sha256
    return pack.pack_path.read_text("utf-8")


def test_isolation_blind_review_git_commit_stage_worktree_new_and_bad_baseline(env):
    db, _, _, _ = env
    row, root = start(env)
    (root / "a.py").write_text("committed = 3\n")
    pin(root, row["base_fingerprint"])
    (root / "staged.py").write_text("staged = 1\n")
    git(root, "add", "staged.py")
    (root / "a.py").write_text("committed = 3\nlive = 2\n")
    (root / "new.py").write_text("added = 4\n")
    content = pack_and_live(db, root, "inspect")
    for text in ("+committed = 3", "+live = 2", "+staged = 1", "+added = 4"):
        assert text in content
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE queue_items SET base_fingerprint=?", ("f" * 40,))
    with pytest.raises(ValueError, match="baseline"):
        compute_live_workspace_diff_sha256(root, ledger=db)
    with pytest.raises(ValueError, match="baseline"):
        build_blind_review_pack("inspect", target="workspace_diff", ledger=db, paths=d._paths(db))


def change(path, old=1, new=10):
    text = (path / "a.py").read_text().replace(f"return {old}", f"return {new}")
    (path / "a.py").write_bytes(text.encode())


def test_verify_detects_drift_and_second_round_unsettled_run(env, monkeypatch):
    db, main, _, _ = env
    row, path = start(env)
    key = row["item_id"]
    change(path)
    with monkeypatch.context() as patch:
        patch.setattr(m, "_checks", lambda root, *_: change(root, 2, 20))
        with pytest.raises(ConflictError, match="changed"):
            m.verify_queue_item_isolation(db, key)
    assert not db.get_queue_item(key)["last_verified_ok"]
    assert m.verify_queue_item_isolation(db, key)["last_verified_ok"]
    assert stop(env, row, normal_allow=True)["outcome"] == "review"
    db.prepare_task(
        run_id="interactive",
        project_root=str(path),
        request_id="unsettled",
        brief=TaskBrief(goal="inspect"),
        agent_id="worker",
        family="external",
        model=None,
        effort=None,
    )
    with pytest.raises(ConflictError, match="unsettled"):
        m.merge_handed_off_item(db, key)
    assert (main / "a.py").read_text() == CODE


@pytest.mark.parametrize(
    "lines,normal,expected", [(50, True, "review"), (51, True, "decision"), (1, False, "decision")]
)
def test_fast_path_requires_normal_stop_and_verified_content(env, lines, normal, expected):
    db, _, _, _ = env
    row, path = start(env)
    (path / "new.py").write_bytes(b"pass\n" * lines)
    m.verify_queue_item_isolation(db, row["item_id"])
    assert stop(env, row, normal_allow=normal)["outcome"] == expected
    if expected == "decision":
        with pytest.raises(ConflictError, match="review"):
            m.merge_handed_off_item(db, row["item_id"])


def test_git_three_way_second_head_reverified_and_conflict(env, monkeypatch):
    db, main, host, clock = env
    d.configure_queue(db, expected_revision=db.get_queue_global_config()["updated_at"], max_concurrent=2)
    one, a = start(env)
    two, b = start(env, "a.py second")
    assert len(ag.read_running_flag(db.db_path.parent)) == 2
    for row, path, n in ((one, a, 1), (two, b, 2)):
        change(path, n, 10 * n)
        assert stop(env, row, normal_allow=True)["outcome"] == "decision"
    checks = []
    run_checks = m._checks

    def count(root, *args):
        checks.append(root)
        run_checks(root, *args)

    monkeypatch.setattr(m, "_checks", count)
    m.merge_handed_off_item(db, one["item_id"])
    result = m.merge_handed_off_item(db, two["item_id"])
    assert result["commit"] == git(main, "rev-parse", "HEAD")
    assert len(checks) == 3 and checks[-1] not in (a, b, main)
    assert not a.exists() and not b.exists()
    assert (main / "a.py").read_text() == CODE.replace("1", "10").replace("2", "20")
    row, path = start(env)
    change(path, 10, 11)
    stop(env, row, normal_allow=True)
    change(main, 10, 12)
    head = pin(main, git(main, "rev-parse", "HEAD"))
    with pytest.raises(ConflictError, match="a.py"):
        m.merge_handed_off_item(db, row["item_id"])
    assert git(main, "rev-parse", "HEAD") == head and not git(main, "status", "--porcelain")
    assert path.exists() and not db.get_queue_item(row["item_id"])["scope_released"]


def test_auto_materialize_real_integration_and_full_gate(env):
    db, main, _, _ = env
    row, path = start(env)
    run_id = "writer"
    directory = db.db_path.parent / "runs" / run_id
    work = directory / "integration/worktree"
    base = row["base_fingerprint"]
    git(path, "worktree", "add", "-b", "run-test", str(work), base)
    change(work)
    tip = pin(work, base)
    db.ensure_run(run_id, str(path), base_commit=base)
    db.set_run_integration_info(run_id, branch="run-test", worktree=str(work))
    task, _ = db.prepare_task(
        run_id=run_id,
        project_root=str(path),
        request_id="write",
        brief=TaskBrief(goal="write", access="write", write_scope=["a.py"]),
        agent_id="worker",
        family="one",
        model=None,
        effort=None,
    )
    db.mark_task_integrated(run_id=run_id, task_id=task["task_id"], status="merged", commit_sha=tip)
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='accepted'")
    proof = d._evidence(db, db.get_run(run_id))
    db.record_integration_verification(
        run_id,
        integration_state_id="git:" + tip,
        spec_digest=proof["spec_digest"],
        passed=True,
        checks=[
            {
                "id": "smoke",
                "cmd": 'python -c "assert 1"',
                "verification_version": d.integrator.VERIFICATION_VERSION,
                "passed": True,
                "exit_code": 0,
                "mode": "must_pass",
            }
        ],
    )
    review, _ = db.prepare_task(
        run_id=run_id,
        project_root=str(path),
        request_id="review",
        brief=TaskBrief(
            goal="review",
            role="verify_review",
            review_target="integration",
            upstream_refs=["blind-integration-full.md"],
        ),
        agent_id="reviewer",
        family="two",
        model=None,
        effort=None,
    )
    obs = dict(
        review_target="integration",
        family="two",
        review_verdict="pass",
        review_coverage_ok=True,
        integration_state_id="git:" + tip,
        spec_digest=proof["spec_digest"],
        review_policy_digest=proof["review_policy_digest"],
    )
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET role='verify_review',state='succeeded',result_json=? WHERE task_id=?",
            (json.dumps({"observed": obs}), review["task_id"]),
        )
    proof = d._evidence(db, db.get_run(run_id))
    assert proof["review_task_id"] and proof["proof_ok"], proof
    final = stop(env, row)
    assert db.get_run(run_id)["applied_state"] == "applied"
    assert final["outcome"] == "review" and (main / "a.py").read_text() == CODE
    assert "return 10" in (path / "a.py").read_text()
    assert d.compute_reviewed_isolation_baseline(db, row["item_id"]).fingerprint == d.isolation_fingerprint(row)


@pytest.fixture
def p4env(tmp_path, monkeypatch):
    main = tmp_path / "client"
    main.mkdir()
    for name, text in (("a.py", CODE), ("z.py", "z=1\n"), (".oh-bros.yaml", CHECK)):
        (main / name).write_bytes(text.encode())
    info = perforce.P4WorkspaceInfo(True, main, "client", user_name="user")
    opened, writes = {}, []
    monkeypatch.setattr(perforce, "detect_p4_workspace", lambda *a, **kw: info)
    monkeypatch.setattr(
        perforce,
        "list_p4_opened",
        lambda *a, **kw: (
            [
                perforce.P4OpenedEntry("//depot/" + n, "//client/" + n, action, change=cl, rel_path=n)
                for n, (cl, action) in opened.items()
            ],
            True,
        ),
    )
    monkeypatch.setattr(perforce, "resolve_p4_where_paths", lambda root, specs, **kw: {n: main / n[2:] for n in specs})
    monkeypatch.setattr(
        perforce,
        "inspect_p4_concrete_paths",
        lambda root, names, **kw: {n: {"depotFile": "//depot/" + n, "haveRev": "1"} for n in names},
    )

    def run(root, args, **kw):
        if args[0] == "-d":
            args = args[2:]
        if list(args[:2]) == ["-ztag", "have"]:
            out = "".join(
                f"... path {main / n}\n... depotFile //depot/{n}\n... haveRev 1\n\n"
                for n in ("a.py", "z.py", ".oh-bros.yaml")
            )
        elif args[0] == "diff":
            out = ""
        elif args[0] == "-ztag":
            out = "... Change 77\n... Status pending\n... Client client\n... User user\n"
        elif args[0] == "change":
            writes.append("change")
            out = "Change 77 created."
        else:
            writes.append(args[0])
            assert args[0] in ("edit", "add", "delete", "revert")
            name = args[-1][2:]
            if args[0] == "revert":
                del opened[name]
            else:
                opened[name] = (args[-2], args[0])
            out = ""
        return subprocess.CompletedProcess(args, 0, out, "")

    monkeypatch.setattr(perforce, "_run_p4", run)
    db = Ledger(tmp_path / "data/oh-bros.sqlite")
    assert ag.refresh_bridge(db, main, env=ENV)
    return (db, main, Host(), Clock()), opened, writes


def test_p4_pack_changes_deletion_and_missing_copy_fail_closed(p4env):
    env, _, _ = p4env
    db = env[0]
    row, path = start(env)
    change(path)
    (path / "z.py").unlink()
    (path / "added.py").write_bytes(b"x = 0\n")
    text = pack_and_live(db, path, "inspect")
    for snippet in ("@@", "-    return 1", "+    return 10", "-z=1", "+x = 0"):
        assert snippet in text
    assert ".baseline/" not in text and "base_manifest.json" not in text
    copy = path / ".baseline/a.py"
    copy.chmod(0o600)
    copy.write_bytes(b"bad")
    with pytest.raises(ValueError, match="baseline"):
        pack_and_live(db, path, "inspect")
    copy.unlink()
    with pytest.raises(ValueError, match="baseline"):
        compute_live_workspace_diff_sha256(path, ledger=db)
    assert not stop(env, row, reason="ERROR")["scope_released"]


def test_p4_client_alias_survives_allocation_and_where_preflight(p4env, monkeypatch):
    env, opened, _ = p4env
    db, main, _, _ = env
    alias = main.with_name("alias")
    try:
        alias.symlink_to(main, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        try:
            _winapi.CreateJunction(str(main), str(alias))
        except PermissionError:
            # Some Windows sandboxes deny both link types. Simulate only OS path resolution.
            realpath = os.path.realpath

            def resolve_alias(path, **kwargs):
                if isinstance(path, (str, Path)) and Path(path).is_relative_to(alias):
                    path = main / Path(path).relative_to(alias)
                return realpath(path, **kwargs)

            monkeypatch.setattr(os.path, "realpath", resolve_alias)
    info = perforce.P4WorkspaceInfo(True, alias, "client", user_name="user")
    monkeypatch.setattr(perforce, "detect_p4_workspace", lambda *a, **kw: info)
    monkeypatch.setattr(perforce, "resolve_p4_where_paths", lambda root, specs, **kw: {n: alias / n[2:] for n in specs})
    row, path = start(env)
    assert row["norm_project_root"] == normalize_project_root(alias)
    change(path)
    stop(env, row, normal_allow=True)
    assert m.merge_handed_off_item(db, row["item_id"])["change"] == "77"
    assert opened == {"a.py": ("77", "edit")} and "return 10" in (main / "a.py").read_text()


def test_p4_three_way_preserves_first_changes_same_pending_cl(p4env):
    env, opened, writes = p4env
    db, main, _, _ = env
    d.configure_queue(db, expected_revision=db.get_queue_global_config()["updated_at"], max_concurrent=2)
    one, a = start(env)
    two, b = start(env, "a.py second")
    for row, root, n in ((one, a, 1), (two, b, 2)):
        change(root, n, 10 * n)
        stop(env, row, normal_allow=True)
    assert m.merge_handed_off_item(db, one["item_id"])["change"] == "77"
    with pytest.raises(ConflictError, match="another CL"):
        m.merge_handed_off_item(db, two["item_id"])
    result = m.merge_handed_off_item(db, two["item_id"], pending_cl="77")
    assert result["change"] == "77" and opened["a.py"] == ("77", "edit")
    assert writes == ["change", "edit"] and (main / "a.py").read_text() == CODE.replace("1", "10").replace("2", "20")


def test_p4_last_file_conflict_no_writes(p4env):
    env, opened, writes = p4env
    db, main, _, _ = env
    row, root = start(env)
    change(root)
    (root / "z.py").write_bytes(b"z=2\n")
    (main / "z.py").write_bytes(b"z=3\n")
    # A complete independent workspace review covers both paths.
    review, _ = db.prepare_task(
        run_id="audit",
        project_root=str(root),
        request_id="review",
        brief=TaskBrief(goal="audit"),
        agent_id="reviewer",
        family="independent",
        model=None,
        effort=None,
    )
    obs = dict(
        review_target="workspace_diff",
        review_verdict="pass",
        diff_sha256=compute_live_workspace_diff_sha256(root, ledger=db),
    )
    with db._tx(immediate=True) as conn:
        conn.execute(
            "UPDATE tasks SET role='verify_review',state='succeeded',result_json=? WHERE task_id=?",
            (json.dumps({"observed": obs}), review["task_id"]),
        )
    stop(env, row)
    with pytest.raises(ConflictError, match="z.py"):
        m.merge_handed_off_item(db, row["item_id"])
    assert not writes and not opened
    assert (main / "a.py").read_text() == CODE and (main / "z.py").read_bytes() == b"z=3\n"
    assert not db.get_queue_item(row["item_id"])["scope_released"]


def test_failed_publication_rolls_back_claim(env, monkeypatch):
    db, main, host, _ = env
    row = d.enqueue_item(db, main, "a.py")

    def fail(*args):
        raise OSError("simulated disk error")

    monkeypatch.setattr(ag, "write_text_atomic", fail)
    with pytest.raises(OSError):
        d.dispatch_next(db, host=host)
    assert db.get_queue_item(row["item_id"]) == row
    assert not host.calls and not ag.read_running_flag(db.db_path.parent)


def test_wrong_window_never_interprets_absence_as_deletion(env):
    db, main, host, clock = env
    row, _ = start(env)
    host.items.clear()
    assert ag.refresh_bridge(db, main, env={**ENV, "ANTIGRAVITY_PROJECT_ID": "replacement"})
    watcher = d.Watcher(db, clock=clock, host=host)
    assert watcher.cycle()
    assert db.get_queue_item(row["item_id"])["state"] == "running"
    assert len(host.calls) == 1


def test_materialization_chain_does_not_erase_prior_unreviewed_changes(env, monkeypatch):
    db, _, _, _ = env
    row, path = start(env)
    (path / "unsafe.py").write_bytes(b"x=1\n" * 51)
    before = pin(path, git(path, "rev-parse", "HEAD"))
    change(path)
    after = pin(path, before)
    db.ensure_run("write", str(path), base_commit=before)
    task, _ = db.prepare_task(
        run_id="write",
        project_root=str(path),
        request_id="write",
        brief=TaskBrief(goal="write", access="write", write_scope=["a.py"]),
        agent_id="worker",
        family="one",
        model=None,
        effort=None,
    )
    db.mark_task_integrated(run_id="write", task_id=task["task_id"], status="merged", commit_sha=after)
    db.set_run_applied("write", applied_state="applied")
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='accepted'")
    monkeypatch.setattr(
        d,
        "_evidence",
        lambda *a: dict(proof_ok=True, state_id="git:" + after, review_task_id="pass", active_failures=[]),
    )
    reviewed = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert not reviewed.continuous and reviewed.fingerprint == d._initial(row)
    m.verify_queue_item_isolation(db, row["item_id"])
    assert stop(env, row, normal_allow=True)["outcome"] == "decision"


def test_git_apply_receipt_reentry_does_not_duplicate_commit(env, monkeypatch):
    db, main, _, _ = env
    row, path = start(env)
    key = row["item_id"]
    change(path)
    stop(env, row, normal_allow=True)
    with monkeypatch.context() as patch:

        def crash(*args):
            raise RuntimeError("lost receipt")

        patch.setattr(m, "_release", crash)
        with pytest.raises(RuntimeError, match="lost receipt"):
            m.merge_handed_off_item(db, key)
    head = git(main, "rev-parse", "HEAD")
    assert not db.get_queue_item(key)["scope_released"]
    assert m.merge_handed_off_item(db, key)["included"]
    assert git(main, "rev-parse", "HEAD") == head and not path.exists()


def test_cached_probe_does_not_open_sqlite_or_spawn(env, monkeypatch):
    db, main, _, _ = env
    (main / "dirty").write_bytes(b"x")
    assert d.enqueue_item(db, main, "a.py")["defer_reason"] == "waiting_dirty_workspace"
    launched = []
    d._probe(db, lambda: launched.append(True))
    assert launched == [True]
    monkeypatch.setattr(db, "_connect", lambda: pytest.fail("hot path opened SQLite"))
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: pytest.fail("hot path ran VCS"))
    samples = []
    for _ in range(25):
        start_time = time.perf_counter()
        assert not d.quick_check_and_wake(db)
        samples.append(time.perf_counter() - start_time)
    assert sorted(samples)[12] < 0.005


@pytest.mark.parametrize(
    "access,state,role,verdict,allowed",
    [
        ("write", "accepted", "implement", "", True),
        ("write", "succeeded", "implement", "", False),
        ("write", "queued", "implement", "", False),
        ("write", "failed", "implement", "", False),
        ("read_only", "needs_decision", "explore", "", False),
        ("read_only", "findings_logged", "verify_review", "", True),
        ("read_only", "succeeded", "verify_review", "fail", False),
        ("read_only", "succeeded", "verify_review", "pass", True),
    ],
)
def test_per_run_whitelist(access, state, role, verdict, allowed):
    task = dict(
        state=state,
        role=role,
        brief_json=json.dumps({"access": access}),
        result_json=json.dumps({"observed": {"review_verdict": verdict}}),
    )
    assert d._allowed(task) is allowed


def test_continue_block_and_child_events_do_not_handoff(env):
    db, _, host, clock = env
    row, _ = start(env)
    assert stop(env, row, subagent=True, reason="ERROR") is None
    assert stop(env, row, fully_idle=False) is None
    assert stop(env, row, continuation_active=True) is None
    assert stop(env, row, decision="continue") is None
    watcher = d.Watcher(db, clock=clock, host=host)
    assert watcher.cycle()
    clock.advance(5)
    assert watcher.cycle()
    assert db.get_queue_item(row["item_id"])["state"] == "running"
    assert stop(env, row, decision="block") is None
    assert stop(env, row, normal_allow=True)["outcome"] == "decision"


def test_two_stop_handlers_have_one_winner(env):
    _, _, host, _ = env
    row, _ = start(env)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda _: stop(env, row, reason="ERROR"), range(2)))
    assert sum(bool(r) for r in results) == 1
    assert sum(m == "UpdateConversation" for m, _ in host.calls) == 1


def test_preallocation_failure_creates_one_fresh_card_without_rpc(env, monkeypatch):
    db, main, host, clock = env
    old = d.enqueue_item(db, main, "a.py")

    def fail(*args):
        raise OSError("allocation failed")

    monkeypatch.setattr(d, "allocate_isolation", fail)
    new = d.dispatch_next(db, host=host, clock=clock)
    assert not host.calls and not ag.read_running_flag(db.db_path.parent)
    assert new["replaced_item_id"] == old["item_id"] and new["state"] == "queued"
    assert db.get_queue_item(old["item_id"])["state"] == "deleted"


def test_delete_waits_for_all_run_children(env):
    db, _, host, clock = env
    row, root = start(env)
    for rid in ("one", "two"):
        db.prepare_task(
            run_id=rid,
            project_root=str(root),
            request_id="work",
            brief=TaskBrief(goal="work"),
            agent_id="worker",
            family="one",
            model=None,
            effort=None,
        )
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='running' WHERE run_id='two'")

    def request():
        return d.delete_and_requeue_running_item(
            db,
            row["item_id"],
            host=host,
            clock=clock,
            expected_revision=db.get_queue_item(row["item_id"])["revision"],
            owner="alice",
        )

    assert request()["requeue_requested"]
    assert not any(name == "DeleteConversation" for name, _ in host.calls)
    assert db.list_tasks("one")[0]["state"] == "cancelled"
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET state='cancelled' WHERE run_id='two'")
    assert request()["edit_owner"] == "alice"


def test_p4_local_io_recovery_preserves_client(p4env, monkeypatch):
    env, opened, writes = p4env
    db, main, _, _ = env
    row, root = start(env)
    change(root)
    stop(env, row, normal_allow=True)
    real_opened = m.p4._opened

    def fail_after_write(path):
        if (main / "a.py").read_text() != CODE:
            raise OSError("after install")
        return real_opened(path)

    monkeypatch.setattr(m.p4, "_opened", fail_after_write)
    with pytest.raises(OSError, match="after install"):
        m.merge_handed_off_item(db, row["item_id"])
    assert writes == ["change", "edit", "revert"] and not opened
    assert (main / "a.py").read_text() == CODE and root.exists()
    assert not db.get_queue_item(row["item_id"])["scope_released"]
