"""Second-round queue review regressions, using real hook sessions, ledgers and Git trees."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

import test_mission_queue_e2e_acceptance_spec as e2e
import test_mission_queue_wave2a_engine_spec as engine
import test_mission_queue_wave2b_hooks_spec as hooks
from oh_bros import hooks_cmd as h
from oh_bros.contracts import TaskBrief
from oh_bros.queue import dispatcher as d

env = engine.env
p4env = engine.p4env
root = e2e.root


@pytest.mark.parametrize("lines", [30, 120])
def test_unreviewed_changes_accumulate_across_handoff(env, root, lines):
    db, main, _, _ = env
    row, path = engine.start(env)
    with (path / "a.py").open("ab") as stream:
        stream.write(b"x=1\n" * lines)
    first = root if lines == 30 else dict(root, terminationReason="ERROR")
    assert h.handle_stop(first) == {"decision": "allow"}
    assert db.get_queue_item(row["item_id"])["state"] == "handed_off"
    (main / "prior.py").write_bytes(b"x=1\n" * 60)
    second = dict(root, lastUserInput="add a second file")
    h.handle_pre_invocation(second)
    prior = hooks.session()["preexisting_dirty"]
    assert prior[h._normalize_root(str(main))][h._normalize_root(str(main / "prior.py"))]
    (path / "b.py").write_bytes(b"y=2\n" * 20)
    assert h.handle_stop(second)["decision"] == "continue"
    assert not prior.get(str(path))
    assert set(hooks.session()["seen_dirty_fingerprints"]) == {str(path / n) for n in ("a.py", "b.py")}


def test_exec_first_isolation_snapshot_cannot_exempt_previous_turn(env, root):
    db, _, _, _ = env
    _, path = engine.start(env)
    (path / "one.py").write_bytes(b"x=1\n" * 30)
    assert h.handle_stop(root) == {"decision": "allow"}
    tid = hooks.task(db, path, "inspect")
    second = dict(root, invocationNum=2, lastUserInput="inspect and adjust")
    assert hooks.shell(second, "oh-bros exec " + tid) == "allow"
    e2e.task_result(db, tid, "accepted")
    (path / "two.py").write_bytes(b"y=2\n" * 20)
    assert h.handle_stop(second)["decision"] == "continue"


def _apply(db, path, run, before, content, monkeypatch):
    db.ensure_run(run, str(path), base_commit=before)
    writer, _ = db.prepare_task(
        run_id=run, project_root=str(path), request_id="impl",
        brief=TaskBrief(goal="change", access="write", write_scope=["a.py"]),
        family="author", agent_id="writer", model=None, effort=None,
    )
    (path / "a.py").write_bytes(content)
    tip = engine.pin(path, before)
    db.mark_task_integrated(run_id=run, task_id=writer["task_id"], status="merged", commit_sha=tip)
    e2e.task_result(db, writer["task_id"], "accepted")
    db.set_run_applied(run, applied_state="applied")

    def evidence(ledger, record):
        tip = next(t["integration_commit"] for t in record["tasks"] if t["integrated"])
        return dict(proof_ok=True, state_id="git:" + tip, review_task_id="pass", active_failures=[])

    monkeypatch.setattr(d, "_evidence", evidence)
    return tip


def test_reverting_the_second_apply_to_turn_start_requires_review(env, root, monkeypatch):
    db, _, _, _ = env
    row, path = engine.start(env)
    v1 = b"x=1\n" * 60
    first = _apply(db, path, "first", row["base_fingerprint"], v1, monkeypatch)
    assert h.handle_stop(root) == {"decision": "allow"}
    second = dict(root, lastUserInput="apply second version")
    h.handle_pre_invocation(second)
    tip = _apply(db, path, "second", first, v1 + b"y=2\n" * 80, monkeypatch)
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.fingerprint == d._git_tree(path, tip)
    (path / "a.py").write_bytes(v1)  # Shell write with no edit receipt.
    assert h.handle_stop(second)["decision"] == "continue"


@pytest.mark.parametrize("target", ["integration", "task", "workspace_diff", "foreign"])
def test_native_receipts_are_bound_to_the_review_run_and_target(env, root, tmp_path, target):
    db, main, _, _ = env
    _, path = engine.start(env)
    assert h.handle_stop(root) == {"decision": "allow"}
    runs = db.db_path.parent / "runs"
    pack = runs / "audit" / "reviews"
    integration, worktree, other = (tmp_path / n for n in ("integration", "worktree", "other"))
    for folder in (pack, integration, worktree, other, runs / "other" / "reviews"):
        folder.mkdir(parents=True, exist_ok=True)
    writer = hooks.task(db, path, "audit", write=True)
    foreign = hooks.task(db, main, "other", write=True)
    review_target = {"task": writer, "foreign": foreign}.get(target, target)
    reviewer, _ = db.prepare_task(
        run_id="audit", request_id="native", project_root=str(path),
        brief=TaskBrief(goal="review", role="verify_review", access="read_only", review_target=review_target),
        agent_id="native:research", family="native", model=None, effort=None,
    )
    tid = reviewer["task_id"]
    with db._tx(immediate=True) as conn:
        conn.execute("UPDATE runs SET integration_worktree=? WHERE run_id='audit'", (str(integration),))
        conn.executemany("UPDATE tasks SET worktree_path=? WHERE task_id=?",
                         [(str(worktree), writer), (str(other), foreign)])
    another = hooks.task(db, main, "main-audit", native=True, review=True)
    payload = dict(root, prompt=f"[oh-bros task={tid}]")
    for filename in (integration / "a.py", worktree / "a.py", other / "a.py", pack / "spec.ac.md",
                     pack / "bundle.md", runs / "other" / "reviews" / "spec.ac.md"):
        filename.write_bytes(b"content")
    for name in ("a.py", main / "a.py", integration / "a.py", worktree / "a.py", other / "a.py",
                 pack / "spec.ac.md", pack / "bundle.md", runs / "other" / "reviews" / "spec.ac.md",
                 pack / ".." / "private.md"):
        h.handle_post_tool(hooks.tool(payload, "read_file", Path=str(name)))
    expected = {path / "a.py", integration / "a.py", pack / "spec.ac.md", pack / "bundle.md"}
    if target == "task":
        expected.add(worktree / "a.py")
    files = h.load_host_read_files(runs / "audit" / "tasks" / tid / "a1")
    assert {Path(name) for name in files} == expected
    assert not h.load_host_read_files(runs / "main-audit" / "tasks" / another / "a1")


@pytest.mark.parametrize("backend,next_step", [
    ("git", "edit"), ("git", "commit"), ("git", "integration"), ("p4", "edit"),
])
def test_second_stop_pins_workspace_review_before_tree_advances(backend, next_step, request, monkeypatch):
    host = request.getfixturevalue("env") if backend == "git" else request.getfixturevalue("p4env")[0]
    db, main, _, _ = host
    root = e2e.connect(host, monkeypatch)
    row, path = engine.start(host)
    key = row["item_id"]
    assert h.handle_stop(root) == {"decision": "allow"}
    second = dict(root, lastUserInput="review multiple files")
    h.handle_pre_invocation(second)
    name = "new.py" if backend == "git" else "z.py"
    reviewed = b"x=1\n" * 60
    (path / name).write_bytes(reviewed)
    (path / "a.py").write_bytes(b"y=2\n" * 60)
    assert h.handle_stop(second)["decision"] == "continue"
    fp2 = d.isolation_fingerprint(row)
    e2e.review(db, path)
    assert h.handle_stop(second) == {"decision": "allow"}
    receipt = d._runtime(db, row, "workspace-review")
    assert receipt.is_file() and json.loads(receipt.read_bytes())["fp"] == fp2
    if backend == "p4":
        assert (d._runtime(db, row, "workspace-review-snapshot") / name).read_bytes() == reviewed

    third = dict(root, lastUserInput=next_step)
    h.handle_pre_invocation(third)
    final = reviewed
    if next_step == "edit":
        final += b"x=2\n" * 3
        (path / name).write_bytes(final)
    else:
        before = engine.pin(path, row["base_fingerprint"])
        assert d._git_tree(path, before) == fp2
        if next_step == "integration":
            _apply(db, path, "build", before, b"z=3\n" * 80, monkeypatch)
    assert h.handle_stop(third) == {"decision": "allow"}
    base = d.compute_reviewed_isolation_baseline(db, key)
    assert base.continuous
    if next_step == "integration":
        assert base.run_id == "build" and base.fingerprint == d.isolation_fingerprint(row)
    else:
        assert base.run_id == "audit" and base.fingerprint == fp2
    result = e2e.act("merge", key)
    assert result["ok"], result
    assert (main / name).read_bytes() == final
    if next_step == "integration":
        assert (main / "a.py").read_bytes() == b"z=3\n" * 80


@pytest.mark.parametrize("pin_by", ["baseline", "stop"])
def test_current_workspace_review_can_be_pinned_independently(env, root, pin_by):
    db, _, _, _ = env
    row, path = engine.start(env)
    assert h.handle_stop(root) == {"decision": "allow"}
    (path / "new.py").write_bytes(b"x=1\n" * 60)
    fp = d.isolation_fingerprint(row)
    e2e.review(db, path)
    if pin_by == "stop":
        d.record_stop_evidence(db, row["item_id"], row["dispatch_gen"], row["conversation_id"],
                               normal_allow=True, turn="second")
    else:
        assert d.compute_reviewed_isolation_baseline(db, row["item_id"]).fingerprint == fp
    receipt = d._runtime(db, row, "workspace-review")
    assert receipt.is_file() and json.loads(receipt.read_bytes())["fp"] == fp
