"""Second-round queue review regressions, using real hook sessions, ledgers and Git trees."""
from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import pytest

import test_mission_queue_e2e_acceptance_spec as e2e
import test_mission_queue_wave2a_engine_spec as engine
import test_mission_queue_wave2b_hooks_spec as hooks
from oh_bros import hooks_cmd as h
from oh_bros.contracts import DecisionKind, TaskBrief
from oh_bros.queue import dispatcher as d
from oh_bros.routing.ratchet import evaluate_release_gate_policy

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


def _alias(link, target, monkeypatch):
    if os.name == "nt":
        import _winapi
        try:
            _winapi.CreateJunction(str(target), str(link))
        except PermissionError:
            # Restricted Windows workers cannot create junctions. Model only how
            # the filesystem exposes this alias, leaving the containment checks intact.
            link.mkdir(exist_ok=True)
            resolve = Path.resolve
            is_link = h._is_symlink_or_reparse

            def resolve_alias(path, strict=False):
                real = resolve(path, strict=strict)
                return target / real.relative_to(link) if real.is_relative_to(link) else real

            monkeypatch.setattr(Path, "resolve", resolve_alias)
            monkeypatch.setattr(h, "_is_symlink_or_reparse", lambda p: p == link or is_link(p))
    else:
        link.symlink_to(target, target_is_directory=True)


@pytest.mark.parametrize("target", ["integration", "task", "workspace_diff", "foreign", "alias"])
def test_native_receipts_are_bound_to_the_review_run_and_target(env, root, tmp_path, target, monkeypatch):
    db, main, _, _ = env
    _, path = engine.start(env)
    assert h.handle_stop(root) == {"decision": "allow"}
    runs = db.db_path.parent / "runs"
    pack = runs / "audit" / "reviews"
    integration, worktree, other = (tmp_path / n for n in ("integration", "worktree", "other"))
    for folder in (pack, integration, worktree, other, runs / "other" / "reviews"):
        folder.mkdir(parents=True, exist_ok=True)
    extra_reads = []
    if target == "alias":
        parent = tmp_path / "trees"
        parent.mkdir()
        _alias(tmp_path / "alias", parent, monkeypatch)
        integration = tmp_path / "alias/integration"
        integration.mkdir()
        _alias(integration / "redirect", other, monkeypatch)
        extra_reads.append(integration / "redirect/a.py")
        target = "integration"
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
                 pack / ".." / "private.md", *extra_reads):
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


@pytest.mark.parametrize("decision", [DecisionKind.ACKNOWLEDGE_FINDINGS, DecisionKind.ACCEPT])
def test_pinned_review_survives_decision(env, root, decision):
    db, _, _, _ = env
    row, path = engine.start(env)
    assert h.handle_stop(root) == {"decision": "allow"}
    reviewed = b"x=1\n" * 60
    (path / "a.py").write_bytes(reviewed)
    fp2 = d.isolation_fingerprint(row)
    e2e.review(db, path)
    assert d.compute_reviewed_isolation_baseline(db, row["item_id"]).fingerprint == fp2
    task, = db.list_tasks("audit")
    decided = db.record_decision(run_id="audit", task_id=task["task_id"], expected_revision=task["revision"],
                                 decision=decision)
    assert decided["revision"] > task["revision"] and decided["attempt"] == task["attempt"]
    (path / "a.py").write_bytes(reviewed + b"y=2\n")
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.run_id == "audit" and base.fingerprint == fp2


def _task(db, path, run, family, request, **brief):
    task, _ = db.prepare_task(
        run_id=run, project_root=str(path), request_id=request, agent_id=family, family=family,
        model=None, effort=None, brief=TaskBrief(goal=request, **brief),
    )
    return task["task_id"]


def _review(db, path, run, family="openai"):
    tid = _task(db, path, run, family, "workspace", role="verify_review", review_target="workspace_diff")
    e2e.task_result(db, tid, "succeeded", family=family, review_target="workspace_diff", review_verdict="pass",
                    diff_sha256=d.compute_live_workspace_diff_sha256(path, ledger=db))


@pytest.mark.parametrize("case,legacy,pinned", [
    ("apply", False, False),
    ("apply", True, False),
    ("apply", False, True),
    ("direct-review", False, True),
    ("direct-review", True, False),
    ("apply-review", False, False),
    ("apply-review", True, True),
])
def test_workspace_review_cannot_rewind_on_revert(env, root, monkeypatch, case, legacy, pinned):
    db, main, _, _ = env
    row, path = engine.start(env)
    key = row["item_id"]
    receipt = d._runtime(db, row, "workspace-review")
    assert h.handle_stop(root) == {"decision": "allow"}
    h.handle_pre_invocation(dict(root, lastUserInput="review first edit"))
    first = engine.CODE.encode() + b"x=1\n" * 80
    second = first + b"y=2\n" * 80
    (path / "a.py").write_bytes(first)
    fp1 = d.isolation_fingerprint(row)
    e2e.review(db, path, "audit1")
    if case == "apply" and pinned:
        assert d.compute_reviewed_isolation_baseline(db, key).fingerprint == fp1
        assert json.loads(receipt.read_bytes())["applied_runs"] == []

    h.handle_pre_invocation(dict(root, lastUserInput="advance tree"))
    if case == "direct-review":
        (path / "a.py").write_bytes(second)
    else:
        before = engine.pin(path, row["base_fingerprint"])
        _apply(db, path, "r1", before, second, monkeypatch)
        if case == "apply-review":
            (path / "b.py").write_bytes(b"z=3\n" * 80)
    if case != "apply":
        e2e.review(db, path, "audit2")
        if pinned:
            assert d.compute_reviewed_isolation_baseline(db, key).run_id == "audit2"
        task, = db.list_tasks("audit1")
        decided = db.record_decision(run_id="audit1", task_id=task["task_id"], expected_revision=task["revision"],
                                     decision=DecisionKind.ACKNOWLEDGE_FINDINGS)
        assert decided["updated_at"] > db.list_tasks("audit2")[0]["updated_at"]
    if legacy:
        with db._tx(immediate=True) as conn:
            conn.execute("DELETE FROM context_changes")
            if case == "apply-review":  # Same timestamp, so rowid decides.
                conn.execute("UPDATE tasks SET created_at=? WHERE run_id='audit2'", (task["created_at"],))

    assert receipt.exists() == pinned
    saved = receipt.read_bytes() if pinned else None
    turn = dict(root, lastUserInput="shell revert")
    h.handle_pre_invocation(turn)
    (path / "a.py").write_bytes(first)
    if case == "apply-review":
        (path / "b.py").unlink()
    assert d.isolation_fingerprint(row) == fp1
    assert e2e.act("verify", key)["ok"]
    stop = h.handle_stop(turn)
    result = e2e.act("merge", key)
    assert stop["decision"] == "continue", stop
    assert not result["ok"] and "independent review" in result["message"], result
    assert (receipt.read_bytes() if receipt.exists() else None) == saved
    e2e.review(db, path, "audit3")
    assert h.handle_stop(turn) == {"decision": "allow"}
    assert d.compute_reviewed_isolation_baseline(db, key).run_id == "audit3"
    assert e2e.act("merge", key)["ok"]
    assert (main / "a.py").read_bytes() == first


def test_isolation_stop_rejects_ineligible_reviews(env, root, monkeypatch):
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini")
    # Exercise each rejection on the same turn without hitting either Stop cap.
    monkeypatch.setattr(h, "_STOP_MAX_BLOCKS", 6)
    monkeypatch.setenv("OH_BROS_MAX_STOP_BLOCKS", "6")
    db, _, _, _ = env
    _, path = engine.start(env)
    _integrate(db, path, "build", "anthropic", "openai", b"x=0\n" * 60)
    v1 = b"x=1\n" * 60
    (path / "a.py").write_bytes(v1)
    assert h.handle_stop(root)["decision"] == "continue"
    seen = hooks.session()["seen_dirty_fingerprints"]

    # Diff-less reviews exercise the fallback eligibility checks independently of pinning.
    for run, family, paths in (("shard", "openai", ["README.md"]), ("partial", "openai", []),
                               ("self", "anthropic", [])):
        tid = _task(db, path, run, family, "review", role="verify_review",
                    review_target="workspace_diff", review_paths=paths)
        e2e.task_result(db, tid, "succeeded", family=family, review_target="workspace_diff",
                        review_verdict="pass", review_coverage_ok=run != "partial")
        assert h.handle_stop(root)["decision"] == "continue", run

    (path / "a.py").write_bytes(b"x=2\n" * 60)
    _review(db, path, "v2")
    (path / "a.py").write_bytes(v1)  # Shell revert without an edit receipt.
    assert h.handle_stop(root)["decision"] == "continue"
    assert hooks.session()["seen_dirty_fingerprints"] == seen
    _review(db, path, "v1")
    assert h.handle_stop(root) == {"decision": "allow"}


def test_live_review_uses_only_effective_authors_and_latest_task(env, root, monkeypatch):
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini")
    db, _, _, _ = env
    row, path = engine.start(env)
    db.ensure_run("early", str(path))
    _integrate(db, path, "build", "anthropic", "openai", b"x=1\n" * 60)
    (path / "a.py").write_bytes(b"y=2\n" * 60)
    _review(db, path, "self", "anthropic")
    _review(db, path, "host", "google")
    fp = d.isolation_fingerprint(row)
    assert not d._workspace_review(db, row, d.related_runs(db, row), fp)
    for state in ("cancelled", "superseded", "rolled_back"):
        tid = _task(db, path, state, "openai", "write", access="write", write_scope=["a.py"])
        if state == "rolled_back":
            db.mark_task_integrated(run_id=state, task_id=tid, status="merged")
            db.set_run_applied(state, applied_state=state)
            state = "accepted"
        e2e.task_result(db, tid, state)
    _review(db, path, "latest-run")
    assert d.compute_reviewed_isolation_baseline(db, row["item_id"]).run_id == "latest-run"
    _review(db, path, "early")
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.run_id == "early" and base.superseded_runs == {"build"}


def _integrate(db, path, run, author, reviewer, content, *, backend="git"):
    before = engine.git(path, "rev-parse", "HEAD") if backend == "git" else ""
    db.ensure_run(run, str(path), base_commit=before)
    writer = _task(db, path, run, author, "write", access="write", write_scope=["a.py"])
    directory = db.db_path.parent / "runs" / run
    if before:
        work = directory / "integration/worktree"
        engine.git(path, "worktree", "add", "-b", run, str(work), before)
    else:
        snapshot = shutil.copytree(path, directory / "baseline_snapshot")
        work = shutil.copytree(snapshot, directory / "integration/snapshot")
    (work / "a.py").write_bytes(content)
    if before:
        tip = engine.pin(work, before)
        db.set_run_integration_info(run, branch=run, worktree=str(work))
    else:
        tip = ""
        change = dict(op="M", baseline_sha256=d._snapshot_files(path)["a.py"], new_sha256=d._snapshot_files(work)["a.py"])
        (work.parent / "manifest.json").write_text(json.dumps({"files": {"a.py": change}}), encoding="utf-8")
        db.set_run_integration_info(run, worktree=str(work))
    db.mark_task_integrated(run_id=run, task_id=writer, status="merged", commit_sha=tip)
    e2e.task_result(db, writer, "accepted", family=author)
    proof = d._evidence(db, db.get_run(run))
    db.record_integration_verification(
        run, integration_state_id=proof["state_id"], spec_digest=proof["spec_digest"], passed=True,
        checks=[{"id": "smoke", "cmd": 'python -c "assert 1"', "passed": True, "exit_code": 0,
                 "mode": "must_pass", "verification_version": d.integrator.VERIFICATION_VERSION}],
    )
    audit = _task(db, path, run, reviewer, "audit", role="verify_review", review_target="integration",
                  upstream_refs=["blind-integration-full.md"])
    e2e.task_result(db, audit, "succeeded", family=reviewer, review_target="integration", review_verdict="pass",
                    review_coverage_ok=True, integration_state_id=proof["state_id"],
                    spec_digest=proof["spec_digest"], review_policy_digest=proof["review_policy_digest"])
    result = d.integrator.apply_run_to_main(run, mode="apply", ledger=db, paths=d._paths(db),
                                            expected_state_id=proof["state_id"], expected_spec_digest=proof["spec_digest"])
    assert result["ok"], result
    return tip


def _reorder_runs(db):
    audit = next(t for t in db.list_tasks("r2") if t["role"] == "verify_review")
    db.record_decision(run_id="r2", task_id=audit["task_id"], expected_revision=audit["revision"],
                       decision=DecisionKind.ACKNOWLEDGE_FINDINGS)
    assert db.get_run("r2")["updated_at"] > db.get_run("r3")["updated_at"]


def test_fast_path_survives_reordered_runs(env, root):
    db, _, _, _ = env
    row, path = engine.start(env)
    (path / "a.py").write_bytes(engine.CODE.encode() + b"x=1\n")
    assert h.handle_stop(root) == {"decision": "allow"}
    engine.pin(path, row["base_fingerprint"])
    _integrate(db, path, "r2", "anthropic", "openai", b"y=2\n" * 60)
    tip = _integrate(db, path, "r3", "anthropic", "openai", b"z=3\n" * 80)
    _reorder_runs(db)
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.run_id == "r3" and base.fingerprint == d._git_tree(path, tip)
    assert (base.exempt_path, base.exempt_lines) == ("a.py", 1)


def test_historical_stop_cannot_rewind_or_skip_a_denied_target(env):
    db, _, _, _ = env
    row, path = engine.start(env)
    identity = row["item_id"], row["dispatch_gen"], row["conversation_id"]
    initial = d.isolation_fingerprint(row)
    (path / "a.py").write_bytes(b"x=1\n")
    edited = d.isolation_fingerprint(row)
    d.record_stop_evidence(db, *identity, normal_allow=True, turn="edit")
    base = d.ReviewedBaseline(initial)
    assert d._normal_stop(db, row, edited, base, frozenset(), historical=True) == 1
    (path / "a.py").write_bytes(engine.CODE.encode())
    d.record_stop_evidence(db, *identity, normal_allow=True, turn="restore")
    assert d._normal_stop(db, row, edited, base, frozenset(), historical=True) is None
    assert d._normal_stop(db, row, initial, base, frozenset(), historical=True) == 2
    consumed = d.ReviewedBaseline(edited, stop_index=2)
    assert d._normal_stop(db, row, initial, consumed, frozenset(), historical=True) is None
    d.record_stop_evidence(db, *identity, normal_allow=False, turn="denied")
    assert d._normal_stop(db, row, initial, base, frozenset(), historical=True) is None
    assert d._normal_stop(db, row, initial, base, frozenset()) is None


def _blocked(db, row, turn):
    key = row["item_id"]
    assert not d.compute_reviewed_isolation_baseline(db, key).continuous
    assert e2e.act("verify", key)["ok"]
    assert h.handle_stop(turn)["decision"] == "continue"
    result = e2e.act("merge", key)
    assert not result["ok"] and "independent review" in result["message"], result


@pytest.mark.parametrize("case", ["missing", "denied", "nonfinal"])
def test_revert_needs_final_stop_in_its_own_epoch(env, root, case):
    db, _, _, _ = env
    row, path = engine.start(env)
    first = engine.CODE.encode() + b"x=1\n" * 10
    second = first + b"y=2\n" * 35
    file = path / "a.py"
    file.write_bytes(first)
    assert h.handle_stop(root) == {"decision": "allow"}
    engine.pin(path, row["base_fingerprint"])
    turn = dict(root, lastUserInput="apply and revert")
    h.handle_pre_invocation(turn)
    tip = _integrate(db, path, "r2", "anthropic", "openai", second)
    events = {"missing": [], "denied": [(first, False)], "nonfinal": [(second, True), (first, True), (second, True)]}
    for content, allow in events[case]:
        file.write_bytes(content)
        d.record_stop_evidence(db, row["item_id"], row["dispatch_gen"], row["conversation_id"],
                               normal_allow=allow, turn=case)
    file.write_bytes(first)
    engine.pin(path, tip)
    _integrate(db, path, "r3", "anthropic", "openai", first + b"z=3\n")
    _blocked(db, row, turn)
    e2e.review(db, path)
    assert h.handle_stop(turn) == {"decision": "allow"}
    assert d.compute_reviewed_isolation_baseline(db, row["item_id"]).superseded_runs == {"r2", "r3"}


def test_legacy_p4_stops_order_two_small_bridges(p4env, monkeypatch):
    host, _, _ = p4env
    db, _, _, _ = host
    root = e2e.connect(host, monkeypatch)
    row, path = engine.start(host)
    first = engine.CODE.encode() + b"x=1\n" * 10
    second = first + b"y=2\n" * 35
    (path / "a.py").write_bytes(first)
    assert h.handle_stop(root) == {"decision": "allow"}
    turn = dict(root, lastUserInput="edit after r2")
    h.handle_pre_invocation(turn)
    _integrate(db, path, "r2", "anthropic", "openai", second, backend="p4")
    (path / "a.py").write_bytes(second + b"w=4\n" * 2)
    assert h.handle_stop(turn) == {"decision": "allow"}
    turn = dict(root, lastUserInput="apply r3 then revert")
    h.handle_pre_invocation(turn)
    _integrate(db, path, "r3", "anthropic", "openai", first + b"z=3\n" * 20, backend="p4")
    _reorder_runs(db)
    with db._tx(immediate=True) as conn:
        conn.execute("DELETE FROM context_changes WHERE change_kind='run_applied'")
    runs = d.related_runs(db, db.get_queue_item(row["item_id"]))
    assert [r["applied_seq"] for r in runs] == [0, 0]
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.run_id == "r3" and base.fingerprint == d.isolation_fingerprint(row)
    assert base.stop_index == 2 and base.exempt_lines == 12
    (path / "a.py").write_bytes(second)
    assert h.handle_stop(turn)["decision"] == "continue"
    assert "independent review" in e2e.act("merge", row["item_id"])["message"]


@pytest.mark.parametrize("reason", ["fail", "unverified", "critical", "active_failure"])
def test_applied_review_must_still_satisfy_policy(env, root, reason):
    db, _, _, _ = env
    row, path = engine.start(env)
    assert h.handle_stop(root) == {"decision": "allow"}
    turn = dict(root, lastUserInput="apply a small change")
    h.handle_pre_invocation(turn)
    _integrate(db, path, "build", "anthropic", "openai", engine.CODE.encode() + b"x=1\n")
    writer = next(t["task_id"] for t in db.list_tasks("build") if t["integrated"])
    if reason == "critical":
        db.append_risk_ratchet("build", writer, "change", "medium", "critical")
    elif reason == "active_failure":
        e2e.task_result(db, writer, "accepted", family="anthropic", scope_violations=["b.py"])
    else:
        proof = d._evidence(db, db.get_run("build"))
        tid = _task(db, path, "build", "google", "second", role="verify_review", review_target="integration",
                    upstream_refs=["blind-integration-full.md"])
        e2e.task_result(db, tid, "findings_logged", family="google", review_target="integration", review_verdict=reason,
                        integration_state_id=proof["state_id"], spec_digest=proof["spec_digest"],
                        review_policy_digest=proof["review_policy_digest"])
    proof = d._evidence(db, db.get_run("build"))
    assert proof["proof_ok"] and proof["review_task_id"]
    assert proof["active_failures"] or not evaluate_release_gate_policy(proof)["review_ok"]
    _blocked(db, row, turn)


def test_unavailable_baseline_blocks_even_empty_diff(env, root, monkeypatch):
    db, _, _, _ = env
    row, _ = engine.start(env)

    def unavailable(*args, **kwargs):
        raise OSError("unavailable baseline")

    monkeypatch.setattr(d, "compute_reviewed_isolation_baseline", unavailable)
    monkeypatch.setattr(h, "_has_fresh_passing_external_review", lambda *args: True)
    monkeypatch.setattr(h, "_is_confirmed_external_offline", lambda *args: False)
    assert h.handle_stop(root)["decision"] == "continue"
    monkeypatch.setattr(h, "_is_confirmed_external_offline", lambda *args: True)
    result = h.handle_stop(root)
    assert result["decision"] == "allow" and "systemMessage" in result
    item = db.get_queue_item(row["item_id"])
    assert item["state"] == "handed_off" and item["outcome"] == "decision"


def test_unapplied_writes_do_not_block_stop(env, root, monkeypatch):
    db, _, _, _ = env
    row, path = engine.start(env)
    tid = _task(db, path, "build", "anthropic", "write", access="write", write_scope=["a.py"])
    db.mark_task_integrated(run_id="build", task_id=tid, status="merged")
    e2e.task_result(db, tid, "accepted")
    runs = d.related_runs(db, row)
    assert len(runs) == 1 and d._settled(db, row, runs[0], before_apply=True)
    proof = dict(proof_ok=True, review_task_id="pass", active_failures=[], state_id="state", spec_digest="spec",
                 delivered_review_families=["openai"], review_verdicts=["pass"])
    monkeypatch.setattr(d.integrator, "apply_run_to_main", lambda *a, **kw: pytest.fail("unsafe auto-apply"))
    for invalid in (dict(risk_effective_final="critical"), dict(review_pending="pending"),
                    dict(verification_deferred=True), dict(active_failures=["failure"])):
        monkeypatch.setattr(d, "_evidence", lambda *a, evidence=proof | invalid: evidence)
        d._auto_apply(db, row, runs)
    assert h.handle_stop(root) == {"decision": "allow"}
    turn = dict(root, lastUserInput="small edit")
    h.handle_pre_invocation(turn)
    (path / "a.py").write_bytes(engine.CODE.encode() + b"x=1\n")
    assert h.handle_stop(turn) == {"decision": "allow"}
    assert db.get_run("build")["applied_state"] == "unapplied"
    assert not d.compute_reviewed_isolation_baseline(db, row["item_id"]).continuous


@pytest.mark.parametrize("backend,legacy,case,first_lines,second_lines,third_lines", [
    ("git", False, "revert_and_merge40", 10, 1, 40),
    ("git", True, "revert_and_merge40", 10, 1, 40),
    ("p4", False, "revert_and_merge40", 10, 1, 40),
    ("p4", True, "revert_and_merge40", 10, 1, 40),
    ("git", True, "swap20", 40, 20, 20),
    ("p4", True, "continuous80", 10, 1, 80),
])
def test_forward_chain_after_intermediate_stop(
    backend, legacy, case, first_lines, second_lines, third_lines, request, monkeypatch,
):
    host = request.getfixturevalue("env") if backend == "git" else request.getfixturevalue("p4env")[0]
    db, main, _, _ = host
    root = e2e.connect(host, monkeypatch)
    row, path = engine.start(host)
    key = row["item_id"]
    original = engine.CODE.encode()
    first = original + b"x=1\n" * first_lines
    second = original + b"y=2\n" * second_lines
    third = first + b"z=3\n" * third_lines
    (path / "a.py").write_bytes(first)
    assert h.handle_stop(root) == {"decision": "allow"}
    if backend == "git":
        engine.pin(path, row["base_fingerprint"])
    turn = dict(root, lastUserInput="apply r2")
    h.handle_pre_invocation(turn)
    _integrate(db, path, "r2", "anthropic", "openai", second, backend=backend)
    assert h.handle_stop(turn) == {"decision": "allow"}
    turn = dict(root, lastUserInput="apply r3")
    h.handle_pre_invocation(turn)
    _integrate(db, path, "r3", "anthropic", "openai", third, backend=backend)
    _reorder_runs(db)
    if legacy:
        with db._tx(immediate=True) as conn:
            conn.execute("DELETE FROM context_changes WHERE change_kind='run_applied'")
    seq = {r["run_id"]: r["applied_seq"] for r in d.related_runs(db, db.get_queue_item(key))}
    if legacy:
        assert seq["r2"] == seq["r3"] == 0
    else:
        assert 0 < seq["r2"] < seq["r3"]
    if case in ("revert_and_merge40", "swap20"):
        swap = case == "swap20"
        reverted = second + b"w=4\n" * 8 if swap else second
        assert d._lines(third, reverted) == (88 if swap else 51)
        (path / "a.py").write_bytes(reverted)
        assert h.handle_stop(turn)["decision"] == "continue"
        result = e2e.act("merge", key)
        assert not result["ok"] and "independent review" in result["message"], result
        assert (main / "a.py").read_bytes() == original
        if swap:
            return
        # The denied merge verified the reverted tree. Start the fast-path check with an empty cache.
        with db._tx(immediate=True) as conn:
            conn.execute("UPDATE queue_items SET last_verified_ok=0, last_verified_fp=NULL WHERE item_id=?", (key,))
        (path / "a.py").write_bytes(third)
    base = d.compute_reviewed_isolation_baseline(db, key)
    assert base.continuous and base.run_id == "r3" and base.fingerprint == d.isolation_fingerprint(row)
    assert base.checked and base.exempt_lines == first_lines
    assert h.handle_stop(turn) == {"decision": "allow"}
    if case == "revert_and_merge40":
        result = e2e.act("merge", key)
        assert result["ok"], result
        assert not db.get_queue_item(key)["last_verified_fp"]
        assert (main / "a.py").read_bytes() == third


@pytest.mark.parametrize("same_run", [False, True])
def test_pinned_reviewer_can_write_next_turn(env, root, monkeypatch, same_run):
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini")
    db, main, _, _ = env
    row, path = engine.start(env)
    assert d.resolve_host_native_family(d._paths(db))[0] == "google"
    tip = _integrate(db, path, "first", "anthropic", "openai", b"x=1\n" * 60)
    assert h.handle_stop(root) == {"decision": "allow"}

    second = dict(root, lastUserInput="review direct edits")
    h.handle_pre_invocation(second)
    (path / "a.py").write_bytes(b"y=2\n" * 60)
    fp2 = d.isolation_fingerprint(row)
    if same_run:
        db.ensure_run("audit", str(path), base_commit=engine.pin(path, tip))
    _review(db, path, "audit")
    assert h.handle_stop(second) == {"decision": "allow"}
    receipt = d._runtime(db, row, "workspace-review")
    assert json.loads(receipt.read_bytes())["fp"] == fp2

    third = dict(root, lastUserInput="apply next integration")
    h.handle_pre_invocation(third)
    if not same_run:
        engine.pin(path, tip)
    run = "audit" if same_run else "next"
    final = b"z=3\n" * 80
    _integrate(db, path, run, "openai", "anthropic", final)
    assert h.handle_stop(third) == {"decision": "allow"}
    assert json.loads(receipt.read_bytes())["applied_runs"] == ["first"]
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.run_id == run and base.fingerprint == d.isolation_fingerprint(row)
    assert base.applied_runs == {"first", run} and base.stop_index == 1
    result = e2e.act("merge", row["item_id"])
    assert result["ok"], result
    assert (main / "a.py").read_bytes() == final


def test_new_review_in_earlier_queue_run_covers_later_apply(env, root, monkeypatch):
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "gemini")
    db, main, _, _ = env
    row, path = engine.start(env)
    db.ensure_run("early", str(path))
    assert h.handle_stop(root) == {"decision": "allow"}
    second = dict(root, lastUserInput="apply interactive run")
    h.handle_pre_invocation(second)
    _integrate(db, path, "later", "anthropic", "openai", b"x=1\n" * 60)
    _review(db, path, "later")
    assert h.handle_stop(second) == {"decision": "allow"}
    third = dict(root, lastUserInput="review in earlier run")
    h.handle_pre_invocation(third)
    content = b"y=2\n" * 60
    (path / "a.py").write_bytes(content)
    fp3 = d.isolation_fingerprint(row)
    _review(db, path, "early")
    base = d.compute_reviewed_isolation_baseline(db, row["item_id"])
    assert base.continuous and base.run_id == "early" and base.fingerprint == fp3
    assert h.handle_stop(third) == {"decision": "allow"}
    fourth = dict(root, lastUserInput="small edit")
    h.handle_pre_invocation(fourth)
    final = content + b"z=3\n" * 3
    (path / "a.py").write_bytes(final)
    assert h.handle_stop(fourth) == {"decision": "allow"}
    result = e2e.act("merge", row["item_id"])
    assert result["ok"], result
    assert (main / "a.py").read_bytes() == final
