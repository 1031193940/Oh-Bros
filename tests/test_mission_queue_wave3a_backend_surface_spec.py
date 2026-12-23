"""Wave 3A backend entrypoints with real SQLite, Git and a local host double."""
from __future__ import annotations

import json
import time
from functools import partial
from threading import Event
from unittest.mock import Mock

import pytest

import test_mission_queue_wave2a_engine_spec as engine
from oh_bros import cli, mcp_server
from oh_bros.queue import ag_bridge, delivery, dispatcher
from oh_bros.storage.sqlite_ledger import normalize_project_root
from oh_bros.ui import app_tools, service

env = engine.env


@pytest.fixture
def queue(env, monkeypatch):
    db, project, _, _ = env
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(db.db_path.parent))
    wake = Mock(return_value=False)
    monkeypatch.setattr(dispatcher, "quick_check_and_wake", wake)
    return db, str(project), wake


def command(capsys, *args):
    code = cli.main(["queue", *args, "--json"])
    output = capsys.readouterr()
    result = json.loads(output.out or output.err)
    assert (code == 0) == result["ok"]
    return result


def model(action, **kwargs):
    raw = mcp_server.oh_bros_queue(action, **kwargs)
    assert len(raw.encode()) <= 4096
    return json.loads(raw)


def mutate(action, **kwargs):
    return app_tools.oh_bros_ui_queue_mutate(action, **kwargs).structured_content


def page(**kwargs):
    result = app_tools.oh_bros_ui_queue_snapshot(**kwargs)
    assert len(result.model_dump_json(by_alias=True).encode()) <= 262144
    payload = result.structured_content
    assert len(json.dumps(payload, ensure_ascii=False).encode()) <= 262144
    return payload


def test_cross_surface_edits_and_cas(queue, capsys):
    db, project, wake = queue
    first = command(capsys, "add", "--project-root", project, "a.py first")["item"]
    assert wake.called
    key, rev = first["item_id"], first["revision"]
    wake.reset_mock()
    listing = model("list", state_filter="queued", project_root=project)
    assert listing["items"] == [first] and wake.called
    wake.reset_mock()
    assert page()["items"] == [first] and wake.called
    args = {"item_id": key, "expected_revision": rev}
    held = mutate("hold", **args)["item"]
    assert held["defer_reason"] == "manual_hold"
    stale = command(capsys, "delete", key, "--revision", str(rev))
    assert stale == model("delete", **args) == mutate("delete", **args)
    assert stale["error"] == "stale_revision" and stale["refresh"]
    assert mutate("delete", item_id=key)["error"] == "revision_required"
    current = model("unhold", item_id=key, expected_revision=held["revision"])["item"]
    locked = command(capsys, "edit", key, "--revision", str(current["revision"]), "--owner", "user")["item"]
    assert locked["edit_owner"] == "user" and locked["edit_lock_until"]
    args = {"item_id": key, "expected_revision": locked["revision"]}
    assert not mutate("save", owner="other", prompt="unsafe", **args)["ok"]
    assert not model("delete", **args)["ok"]
    renewed = model("renew", owner="user", **args)["item"]
    saved = mutate("save", item_id=key, owner="user", expected_revision=renewed["revision"], prompt="a.py second")["item"]
    assert not saved["edit_owner"] and saved["prompt_preview"] == "a.py second"
    assert db.get_queue_item(key)["prompt"] == "a.py second"
    assert db.list_queue_item_scopes(key)
    locked = mutate("acquire", item_id=key, expected_revision=saved["revision"])["item"]
    cancelled = command(capsys, "edit", key, "--action", "cancel", "--owner", locked["edit_owner"],
                        "--revision", str(locked["revision"]))["item"]
    assert cancelled["edit_lock_until"] is None
    assert mutate("delete", item_id=key, expected_revision=cancelled["revision"])["item"]["state"] == "deleted"


def test_global_and_workspace_settings(queue, capsys):
    db, project, _ = queue
    model("enqueue", project_root=project, prompt="first")
    initial = page()
    policy, = initial["workspaces"]
    assert policy["binding_ready"]
    rev = initial["global_config"]["revision"]
    assert not mutate("config", max_concurrent=3, expected_revision=rev)["ok"]
    assert mutate("config", max_concurrent=2, expected_revision=rev)["ok"]
    assert model("pause", expected_revision=rev)["error"] == "stale_revision"
    assert command(capsys, "pause")["config"]["paused"]
    assert model("pause", project_root=project, expected_revision=policy["revision"])["ok"]
    assert command(capsys, "config", "--project-root", project, "--p4-staging-client", "stage")["ok"]
    assert not command(capsys, "resume")["config"]["paused"]
    current = command(capsys, "status", "--state", "queued", "--project-root", project)
    assert current["global_config"]["max_concurrent"] == 2
    workspace, = current["workspaces"]
    assert workspace["paused"] and workspace["p4_staging_client"] == "stage"
    assert not mutate("resume", project_root=project, expected_revision=policy["revision"])["ok"]
    assert mutate("resume", project_root=project, expected_revision=workspace["revision"])["ok"]
    assert not db.get_queue_workspace_policy(normalize_project_root(project))["paused"]


def test_queue_overview_minimal_and_no_bridge_data(queue, monkeypatch):
    db, project, _ = queue
    db.create_queue_item(item_id="q", norm_project_root=normalize_project_root(project), prompt="private-text", sort_key=1)
    monkeypatch.setattr(service, "_discover", lambda *a: [])
    monkeypatch.setattr(service, "_overview_summary", lambda *a, **kw: {"long": "测试" * 100000})
    overview = service.build_snapshot()
    assert overview["truncated"] and "server_time" not in overview and overview["audit"] is None
    counts = overview["queue_counts"]
    assert counts == {"queued": 1, "deferred": 0, "running": 0, "handed_off": 0, "deleted": 0}
    assert all(type(v) is int and v >= 0 for v in counts.values())
    assert len(json.dumps({"queue_counts": counts}).encode()) < 200
    assert "private-text" not in json.dumps(overview)
    for snapshot in (overview, page(), model("status")):
        raw = json.dumps(snapshot)
        for forbidden in ("csrf_token", "ls_address", "dispatch_token", "never-emit-this", "127.0.0.1:3210"):
            assert forbidden not in raw


def test_keyset_page_budget_and_reachability(queue):
    db, project, _ = queue
    norm = normalize_project_root(project)
    prompt = '需求"\\\n🙂' * 2000
    expected = [f"card-{i:03d}" for i in range(73)]
    for i, key in reversed(list(enumerate(expected))):
        db.create_queue_item(item_id=key, norm_project_root=norm, prompt=prompt, sort_key=i // 4)
    cursor = None
    seen = []
    while True:
        response = page(cursor=cursor, limit=100, state_filter="queued", project_root=project)
        assert response["ok"] and 0 < len(response["items"]) < 73
        for card in response["items"]:
            assert card["truncated"] and card["prompt_preview_truncated"] and card["revision"] == 0
            assert prompt.startswith(card["prompt_preview"]) and "�" not in card["prompt_preview"]
            seen.append(card["item_id"])
        assert len(seen) <= len(expected)
        cursor = response["next_cursor"]
        if not cursor:
            break
    assert seen == expected


def test_huge_first_card_and_stale_cursor(queue):
    db, project, _ = queue
    norm = normalize_project_root(project)
    for i in range(3):
        db.create_queue_item(item_id=f"c{i}", norm_project_root=norm, prompt="超长中文🙂" * 100000, sort_key=i)
    first = page(limit=1)
    item, = first["items"]
    assert item["item_id"] == "c0" and item["title_truncated"] and item["prompt_preview_truncated"]
    cursor = first["next_cursor"]
    assert cursor and page(cursor=cursor)["items"][0]["item_id"] == "c1"
    assert page(cursor=cursor, state_filter="queued")["error"] == "cursor_stale"
    assert page(cursor=cursor, project_root=project)["error"] == "cursor_stale"
    assert page(cursor="bad")["error"] == "cursor_stale"
    assert mutate("top", item_id="c2", expected_revision=0)["ok"]
    stale = page(cursor=cursor)
    assert stale["error"] == "cursor_stale" and stale["refresh"]
    fresh = page(limit=1)
    assert fresh["items"][0]["item_id"] == "c2"
    db.create_queue_item(item_id="more", norm_project_root=norm, prompt="new", sort_key=9000)
    assert page(cursor=fresh["next_cursor"])["error"] == "cursor_stale"
    for invalid in (True, 0, 101, -1):
        assert page(limit=invalid)["error"] == "invalid_limit"
    assert page(state_filter="unknown")["error"] == "invalid_state_filter"
    small = model("list")
    assert small["items"] and small["next_cursor"]
    assert model("list", cursor=small["next_cursor"])["items"][0]["item_id"] not in {
        item["item_id"] for item in small["items"]
    }


def test_bridge_refresh_only_for_existing_window_and_guard(queue, monkeypatch, capsys):
    db, project, wake = queue
    bridge = db.db_path.parent / "runtime/ag_bridge.json"
    before = bridge.read_bytes()
    refresh = Mock(wraps=ag_bridge.refresh_bridge)
    monkeypatch.setattr(ag_bridge, "refresh_bridge", refresh)
    assert model("list")["ok"] and not refresh.called
    for key, value in engine.ENV.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("ANTIGRAVITY_PROJECT_ROOT", project)
    monkeypatch.setenv("ANTIGRAVITY_PROJECT_ID", "unrelated")
    assert model("status")["ok"] and bridge.read_bytes() == before
    monkeypatch.setenv("ANTIGRAVITY_PROJECT_ID", engine.ENV["ANTIGRAVITY_PROJECT_ID"])
    assert model("status")["ok"] and bridge.read_bytes() != before
    wake.reset_mock()
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    assert not model("pause")["ok"]
    assert not mutate("pause")["ok"]
    assert not command(capsys, "pause")["ok"]
    assert not wake.called and not db.get_queue_global_config()["paused"]


def test_delivery_confirmations_and_executor(queue, monkeypatch, capsys):
    db, project, _ = queue
    norm = normalize_project_root(project)
    db.create_queue_item(item_id="done", norm_project_root=norm, sort_key=1, prompt="deliver",
                         state="handed_off", outcome="review")
    args = {"item_id": "done", "expected_revision": 0}
    verify = Mock(return_value=db.get_queue_item("done"))
    merge = Mock(return_value={"changelist": "123"})
    monkeypatch.setattr(delivery, "verify_queue_item_isolation", verify)
    monkeypatch.setattr(delivery, "merge_handed_off_item", merge)
    assert command(capsys, "verify", "done")["ok"]
    assert verify.call_args.kwargs == {"expected_revision": 0}
    assert command(capsys, "merge", "done", "--changelist", "123")["ok"]
    assert merge.call_args.kwargs == {"expected_revision": 0, "pending_cl": "123"}
    assert not mutate("verify", item_id="done", expected_revision=1)["ok"] and verify.call_count == 1
    assert not model("merge", item_id="done", expected_revision=1)["ok"] and merge.call_count == 1
    assert command(capsys, "release", "done")["error"] == "confirm_release_required"
    assert not mutate("release", **args)["ok"] and not db.get_queue_item("done")["scope_released"]
    released = mutate("release", **args, confirm_release=True)
    assert released["item"]["scope_released"] and "cleanup protection" in released["message"].lower()
    assert not model("release", **args, confirm_release=True)["ok"]


def test_requeue_confirmation_retries_and_replay(queue, env, monkeypatch, capsys):
    db, _, _ = queue
    row, path = engine.start(env)
    sub = path / "sub"
    sub.mkdir()
    assert page(project_root=str(sub))["items"][0]["item_id"] == row["item_id"]
    host = env[2]
    monkeypatch.setattr(dispatcher, "delete_and_requeue_running_item",
                        partial(dispatcher.delete_and_requeue_running_item, host=host))
    key = row["item_id"]
    assert command(capsys, "requeue", key)["error"] == "confirm_destroy_required"
    assert not model("requeue", item_id=key, confirm_release=True)["ok"]
    assert not db.get_queue_item(key)["requeue_requested"]
    host.keep = True
    args = {"item_id": key, "expected_revision": row["revision"], "confirm_destroy": True}
    pending = mutate("requeue", **args)
    assert pending["error"] == "requeue_pending" and path.exists() and pending["item"]["requeue_requested"]
    host.keep = False
    copy = model("requeue", item_id=key, expected_revision=pending["item"]["revision"], confirm_destroy=True)["item"]
    assert copy["replaced_item_id"] == key and copy["edit_lock_until"] and not path.exists()
    assert mutate("requeue", **args)["item"] == copy and len(db.list_queue_items()) == 2


def test_hook_checks_real_ancestry_and_other_foreground_tabs(queue, env):
    from oh_bros import hooks_cmd

    _, project, _ = queue
    row, _ = engine.start(env)
    key = row["item_id"]

    def decision(identity, name="oh_bros_queue", **args):
        return hooks_cmd.handle_pre_tool({
            "workspaceRoot": project, **identity, "toolCall": {"name": name, "args": args},
        })["decision"]

    root = {"conversationId": row["conversation_id"]}
    peer = {"conversationId": "front"}
    for caller in (root, {"conversationId": "child", "parentConversationId": row["conversation_id"]},
                   {"conversationId": "grand", "parentConversationId": "child"}, {"conversationId": "grand"}):
        for action in ("merge", "release", "pause", "resume", "delete", "requeue", "config", "edit", "add", "unlock"):
            assert decision(caller, action=action, item_id=key, confirm_release=True, confirm_destroy=True,
                            conversationId="front") == "deny"
        assert decision(caller, action="verify", item_id="other") == "deny"
        assert decision(caller, action="verify", item_id=key) == "allow"
        assert decision(caller, action="status") == "allow"
        assert decision(caller, "run_command", CommandLine="oh-bros queue pause") == "deny"
        assert decision(caller, "run_command", CommandLine="oh-bros queue verify " + key) == "allow"
    assert decision({}, action="pause") == "deny"
    assert decision(peer, action="pause") == "allow"
    engine.stop(env, row)
    assert decision(root, action="merge", item_id=key) == "allow"


def test_unlock_only_one_edge_and_reorder(queue, capsys):
    db, project, _ = queue
    norm = normalize_project_root(project)
    for i, key in enumerate(("a", "b", "c", "d")):
        fields = ({"state": "handed_off", "outcome": "review"} if i < 2
                  else {"state": "deferred", "defer_reason": "waiting_conflict"})
        db.create_queue_item(item_id=key, norm_project_root=norm, sort_key=i, prompt="test", **fields)
        db.replace_queue_item_scopes(key, [{"scope_kind": "whole_repo", "source": "estimated"}])
    assert page(state_filter="deferred")["items"][0]["blockers"] == ["a", "b"]
    result = command(capsys, "unlock", "c", "--blocker", "a", "--revision", "0")
    assert result["ok"] and result["item"]["ignored_blockers"] == ["a"]
    c, d = page(state_filter="deferred")["items"]
    assert c["blockers"] == ["b"] and d["blockers"] == ["a", "b"]
    assert not db.get_queue_item("a")["scope_released"]
    assert model("reorder", item_id="d", before_id="c", expected_revision=d["revision"])["ok"]
    assert [r["item_id"] for r in page(state_filter="deferred")["items"]] == ["d", "c"]


def test_watcher_command_delegates_to_single_instance(queue, monkeypatch, capsys):
    run = Mock()
    monkeypatch.setattr(dispatcher.Watcher, "run", run)
    assert command(capsys, "watch")["ok"]
    run.assert_called_once()


def test_quick_probe_after_racing_enqueue_and_cached_latency(env, monkeypatch):
    db, main, _, _ = env
    entered, resume, launched, finished = Event(), Event(), Event(), Event()
    real_probe = dispatcher._probe
    calls = []

    def probe(ledger, launch):
        real_probe(ledger, launch)
        calls.append(1)
        if len(calls) == 1:
            entered.set()
            assert resume.wait(10)
        else:
            finished.set()

    monkeypatch.setattr(dispatcher, "_probe", probe)
    try:
        assert dispatcher.quick_check_and_wake(db, launch=launched.set)
        assert entered.wait(5)
        dispatcher.enqueue_item(db, main, "a.py first")
        assert not dispatcher.quick_check_and_wake(db, launch=launched.set)
    finally:
        resume.set()
    assert finished.wait(5) and launched.is_set()
    samples = []
    for _ in range(100):
        start = time.perf_counter_ns()
        assert not dispatcher.quick_check_and_wake(db, launch=launched.set)
        samples.append((time.perf_counter_ns() - start) / 1e6)
    samples.sort()
    print(f"Cached queue probe (100, ms): p50={samples[49]:.3f}, p95={samples[94]:.3f}, "
          f"max={samples[-1]:.3f}, >=5ms={sum(t >= 5 for t in samples)}")
    assert samples[94] < 5
