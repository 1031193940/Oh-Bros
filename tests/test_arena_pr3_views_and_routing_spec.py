"""Arena views never expose a source checkout or consume an integration generation."""

import hashlib
import json
import os
from pathlib import Path
from unittest.mock import patch

import pytest

import test_arena_pr2_dag_and_seal_spec as pr2
import test_v05_phase1_fpy_pool_spec as phase1
from test_p0_review_coverage_spec import _make_directory_link
from oh_bros import bench, hooks_cmd as hooks, mcp_server as mcp, native_verify, runner
from oh_bros.contracts import CredentialStatus, ExecutorKind, TaskBrief
from oh_bros.quality import arena_delivery as delivery
from oh_bros.workspace import isolation
from oh_bros.workspace.isolation import WorkspaceSnapshotError

isolated = phase1.isolated
lab = phase1.lab
worker = phase1.worker
group = pr2.group
PART = "parts/A-01.md"
BODY = b"Anonymous report\r\n"
REPORT = "## Status\ndone\n## Summary\nVerdict: pass\n## Findings\n- none\n## Open Questions\n- none"


def _allocate(tmp_path, **kwargs):
    return delivery.allocate_arena_view(
        run_dir=tmp_path / "run", task_id="judge", attempt=1, project_root=tmp_path / "project",
        pack_sha256="a" * 64, delivery_id="delivery", **kwargs,
    )


def _verify(tmp_path, view):
    return delivery.verify_arena_view(run_dir=tmp_path / "run", task_id="judge", attempt=1, view=view)


@pytest.mark.parametrize("parts", [{}, {PART: BODY}])
def test_private_view_manifest_and_workspace_lifecycle(tmp_path, parts):
    ws = _allocate(tmp_path, parts=parts)
    view = ws.work_dir
    record = json.loads(ws.readonly_manifest.read_bytes())
    assert ws.disposable and ws.mode == "arena_view"
    assert view.parent == tmp_path / "run/tasks/judge/a1"
    assert sorted(p.name for p in view.iterdir()) == (["parts"] if parts else [])
    assert record["expected_files"] == {name: hashlib.sha256(data).hexdigest() for name, data in parts.items()}
    assert _verify(tmp_path, view) == {
        "view_kind": "arena", "view_id": view.name, "pack_sha256": "a" * 64, "delivery_id": "delivery",
        "worktree_path": str(view), "state_digest": record["state_digest"],
    }
    assert not isolation.observe_workspace_changes(ws, read_only=True, write_scope=[]).diff_files
    delivery.cleanup_arena_view(tmp_path, view)
    assert view.is_dir()
    isolation.cleanup_workspace(ws)
    assert not view.exists() and ws.readonly_manifest.exists()


@pytest.mark.parametrize("attack", ["extra", "missing", "bytes", "hardlink", "symlink", "manifest", "extra_dir"])
def test_arena_rejects_tampered_tree(tmp_path, attack):
    ws = _allocate(tmp_path, parts={PART: BODY})
    view = ws.work_dir
    path = view / PART
    assert path.read_bytes() == BODY and not path.stat().st_mode & 0o222
    external = tmp_path / "external"
    external.write_bytes(BODY)
    external.chmod(0o400)
    path.parent.chmod(0o700)
    if attack == "extra":
        extra = path.parent / "extra"
        extra.write_bytes(b"")
        extra.chmod(0o400)
    elif attack == "extra_dir":
        (path.parent / "extra").mkdir()
    elif attack == "manifest":
        record = json.loads(ws.readonly_manifest.read_bytes())
        record["view_id"] = "arena-view-" + "0" * 12
        ws.readonly_manifest.write_text(json.dumps(record))
    elif attack == "symlink":
        # Use a real directory junction where Windows does not grant symlink creation.
        view.chmod(0o700)
        target = tmp_path / "external-parts"
        path.parent.rename(target)
        target.chmod(0o500)
        _make_directory_link(path.parent, target)
        view.chmod(0o500)
    else:
        path.chmod(0o600)
        path.unlink()
        if attack == "bytes":
            path.write_bytes(b"different")
            path.chmod(0o400)
        elif attack == "hardlink":
            os.link(external, path)
    if attack != "symlink":
        path.parent.chmod(0o500)
    with pytest.raises(WorkspaceSnapshotError):
        _verify(tmp_path, view)
    isolation.cleanup_workspace(ws)
    if attack in ("hardlink", "symlink"):
        assert view.exists() and not external.stat().st_mode & 0o222
    if attack == "symlink":
        assert (target / path.name).read_bytes() == BODY
    assert external.read_bytes() == BODY


@pytest.mark.parametrize("key", ["../host", "parts/../host", "/host", "C:host", "parts\\..\\host", "A:stream"])
def test_parts_must_be_anonymous_file_names(tmp_path, key):
    with pytest.raises(WorkspaceSnapshotError):
        _allocate(tmp_path, parts={key: BODY})


@pytest.fixture(params=["git", "plain"])
def project(lab, tmp_path, request):
    if request.param == "plain":
        lab.repo = tmp_path / "plain"
        phase1.put(lab.repo, "core.py", "untouched")
    lab.db.ensure_run("phase1", str(lab.repo), base_commit=lab.head if request.param == "git" else None)
    return request.getfixturevalue("group")


def test_cli_private_arena_without_git_status_or_live_workspace(project, lab, worker):
    pack, _ = pr2._build(lab)
    tid = phase1.task(lab, "judge", role="verify_review", review_target=pr2.TARGET,
                      background="Cost", upstream_refs=[str(pack.pack_path)])
    phase1.put(lab.repo, "private", "must stay private")
    before = {p.name: p.read_bytes() for p in lab.repo.iterdir() if p.is_file()}
    worker.scripts["judge"] = "assert not list(Path.cwd().iterdir())"
    with (
        patch.object(runner.WorktreePool, "acquire", side_effect=AssertionError("Git pool")),
        patch.object(runner, "prepare_direct_workspace", side_effect=AssertionError("live root")),
        patch.object(isolation, "_run_git", wraps=isolation._run_git) as git,
        patch.object(delivery, "_select_arena_pack", wraps=delivery._select_arena_pack) as select,
    ):
        result = runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert not any("-uall" in call.args[1] for call in git.call_args_list)
    assert select.call_count == 1
    view = Path(result.observed.cwd)
    assert view.parent == project / "tasks" / tid / "a1" and not view.exists()
    assert json.loads((view.parent / "arena_view.json").read_bytes())["expected_files"] == {}
    assert not result.observed.untracked_files
    assert before == {p.name: p.read_bytes() for p in lab.repo.iterdir() if p.is_file()}


def _grant(receipt):
    return {k: receipt[k] for k in ("lease_token", "expected_attempt", "expected_revision")}


@pytest.fixture
def native(project, lab, monkeypatch):
    agent = bench._seed_agent(lab.db, "native:research")
    agent.executor = ExecutorKind.NATIVE
    agent.model_options[0].credential = CredentialStatus.VERIFIED
    lab.db.save_agent_record(agent)
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda *a, **kw: [agent])

    def prepare():
        return json.loads(mcp.oh_bros_prepare(
            "phase1", "judge", str(lab.repo), "Pick", role="verify_review", review_target=pr2.TARGET,
            background="Cost", agent="native:research",
        ))

    return prepare


def _invoke(lab, receipt, suffix=""):
    view = receipt["worktree_path"]
    prompt = f"[oh-bros task={receipt['task_id']}] read '{view}'{suffix}"
    args = {"TypeName": "research", "cwd": view, "Prompt": prompt}
    return hooks.handle_pre_tool({"workspaceRoot": str(lab.repo), "toolCall": {"name": "invoke_subagent", "args": args}})


@pytest.mark.parametrize("card", [False, True])
def test_native_prepare_dispatch_ack_read_submit_cleanup(native, lab, project, card):
    # Supply anonymous bytes at the allocator boundary to exercise the parts variant.
    with patch.object(native_verify, "allocate_arena_view", side_effect=lambda **kw: delivery.allocate_arena_view(
        parts={PART: BODY}, **kw,
    )):
        prep = native()
    assert prep["ok"], prep
    tid = prep["task_id"]
    view = Path(prep["worktree_path"])
    assert not TaskBrief.model_validate_json(lab.db.get_task(tid)["brief_json"]).depends_on
    assert prep["view_kind"] == "arena" and "integration_seq" not in prep
    assert prep["pack_sha256"] == hashlib.sha256(Path(prep["blind_review_pack"]).read_bytes()).hexdigest()
    assert native()["worktree_path"] == str(view)
    assert _invoke(lab, prep)["decision"] == "allow"
    assert _invoke(lab, prep, f" or '{lab.repo}'")["decision"] == "deny"
    ack = json.loads(mcp.oh_bros_native_ack("phase1", tid, **_grant(prep)))
    assert ack["ok"] and "integration_seq" not in ack, ack
    for key in ("view_kind", "view_id", "delivery_id", "state_digest", "pack_sha256", "worktree_path"):
        assert ack[key] == prep[key]

    root = hooks._normalize_root(str(lab.repo))
    scope = hooks._HookScope()
    if card:
        with lab.db._tx(immediate=True) as conn:
            conn.execute("UPDATE runs SET origin_kind='queue', queue_item_id='card', queue_dispatch_gen=4 WHERE run_id='phase1'")
        scope = hooks._HookScope("owner", dict(state="running", item_id="card", dispatch_gen=4, isolation_path=root), (root,))
    token = hooks._scope.set(scope)
    try:
        for raw in ("../arena_view.json", "parts/../" + PART, "parts/missing", str(lab.repo / "core.py"),
                    str(project / "reviews" / "blind.md"), "runs/phase1/private", PART, str(view / PART)):
            hooks._record_native_review_read({
                "task_id": tid, "cwd": str(view) if raw == PART else str(lab.repo),
                "toolCall": {"name": "Read", "args": {"file_path": raw}},
            })
    finally:
        hooks._scope.reset(token)
    assert hooks.load_host_read_files(view.parent) == [(view / PART).as_posix()]
    assert len((view.parent / hooks.HOST_READ_FILES_NAME).read_bytes().splitlines()) == 2
    result = json.loads(mcp.oh_bros_report_submit("phase1", tid, REPORT, **_grant(ack)))
    assert result["ok"], result
    assert not view.exists()
    replay = json.loads(mcp.oh_bros_report_submit("phase1", tid, REPORT, **_grant(ack)))
    assert replay["idempotent_replay"] and replay["digest"] == result["digest"]
    observed = json.loads(lab.db.get_task(tid)["result_json"])["observed"]
    assert observed["arena_binding_sha256"] == Path(prep["arena_meta_ref"]).parent.name


def _assert_stale_submit(lab, receipt):
    tid = receipt["task_id"]
    before = lab.db.get_task(tid)
    response = json.loads(mcp.oh_bros_report_submit("phase1", tid, REPORT, **_grant(receipt)))
    assert not response["ok"] and "stale_readonly_view" in response["error"] and response["reprepare_required"]
    assert lab.db.get_task(tid) == before
    assert not list((lab.paths.runs_dir / "phase1" / "tasks" / tid).rglob("report*.md"))


@pytest.mark.parametrize("files", [[], ["core.py"]])
def test_unmanaged_native_judge_rejected(group, lab, files):
    pack, _ = pr2._build(lab)
    brief = TaskBrief(goal="Pick", role="verify_review", review_target=pr2.TARGET, background="Cost",
                      files=files, upstream_refs=[str(pack.pack_path)])
    row, _ = lab.db.prepare_task(run_id="phase1", request_id="judge", project_root=str(lab.repo), brief=brief,
                                 agent_id="native:research", family="judge", model=None, effort=None)
    _assert_stale_submit(lab, row)


@pytest.mark.parametrize("missing", ["native_workspace.json", "arena_view.json", "parts"])
def test_native_submit_requires_intact_view_before_and_after_ack(native, lab, missing):
    with patch.object(native_verify, "allocate_arena_view", side_effect=lambda **kw: delivery.allocate_arena_view(
        parts={PART: BODY}, **kw,
    )):
        prep = native()
    view = Path(prep["worktree_path"])
    path = {"native_workspace.json": view.parent.parent / missing, "arena_view.json": view.parent / missing,
            "parts": view / missing}[missing]
    backup = view.parent / "removed"
    for receipt in (prep, None):
        if receipt is None:
            receipt = json.loads(mcp.oh_bros_native_ack("phase1", prep["task_id"], **_grant(prep)))
            assert receipt["ok"], receipt
        view.chmod(0o700)
        path.rename(backup)
        view.chmod(0o500)
        _assert_stale_submit(lab, receipt)
        view.chmod(0o700)
        backup.rename(path)
        view.chmod(0o500)
    assert json.loads(mcp.oh_bros_report_submit("phase1", prep["task_id"], REPORT, **_grant(receipt)))["ok"]


def test_judge_with_files_cannot_publish_or_rebind(native, project, lab):
    prep = native()
    pointer = project / "arena" / "arch.meta.json"
    original = pr2._json(pointer)["latest_binding_sha256"]
    phase1.put(project, "alpha.md", "Changed proposal")
    invalid = json.loads(mcp.oh_bros_prepare(
        "phase1", "invalid", str(lab.repo), "Pick", role="verify_review", review_target=pr2.TARGET,
        files=["core.py"], agent="native:research",
    ))
    assert not invalid["ok"] and "files" in invalid["error"]
    assert pr2._json(pointer)["latest_binding_sha256"] == original
    tid = prep["task_id"]
    brief = TaskBrief.model_validate_json(lab.db.get_task(tid)["brief_json"])
    brief.files = ["core.py"]
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET brief_json=?, state='failed' WHERE task_id=?", (brief.model_dump_json(), tid))
    before = lab.db.get_task(tid)
    decision = json.loads(mcp.oh_bros_decide("phase1", tid, before["revision"], "continue"))
    assert not decision["ok"] and "files" in decision["error"]
    assert lab.db.get_task(tid) == before
    assert pr2._json(pointer)["latest_binding_sha256"] == original


def test_native_rejects_stale_metadata_and_pack(native, lab, project):
    prep = native()
    assert prep["ok"], prep
    tid = prep["task_id"]
    view = Path(prep["worktree_path"])
    assert not list(view.iterdir())
    metadata = view.parent.parent / "native_workspace.json"
    original = metadata.read_bytes()
    for key in ("view_id", "pack_sha256"):
        metadata.write_bytes(json.dumps({**json.loads(original), key: "changed"}).encode())
        assert _invoke(lab, prep)["decision"] == "deny"
        assert not native()["ok"]
        assert not json.loads(mcp.oh_bros_native_ack("phase1", tid, **_grant(prep)))["ok"]
    metadata.write_bytes(original)
    brief = TaskBrief.model_validate_json(lab.db.get_task(tid)["brief_json"])
    brief.upstream_refs.insert(0, str(project / "reviews/blind-decoy.md"))
    params = dict(run_id="phase1", run_dir=project, brief=brief, paths=lab.paths, ledger=lab.db)
    refs = [Path(ref) for ref in brief.upstream_refs]
    assert delivery.resolve_bound_arena_pack(refs, **params) == runner._select_blind_review_pack(refs, **params)
    assert delivery.resolve_bound_arena_pack(refs, **params)[0] == refs[-1]
    with lab.db._tx(immediate=True) as conn:
        conn.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (brief.model_dump_json(), tid))
    ack = json.loads(mcp.oh_bros_native_ack("phase1", tid, **_grant(prep)))
    assert ack["ok"], ack
    refs[-1].write_bytes(b"tampered")
    assert native()["error"] == "arena_binding_lost"
    assert delivery.resolve_bound_arena_pack(refs, **params) == (None, {})
    assert not json.loads(mcp.oh_bros_report_submit("phase1", tid, REPORT, **_grant(ack)))["ok"]
    assert view.exists() and lab.db.get_task(tid)["state"] == "running"


@pytest.mark.parametrize("decision", ["continue", "reroute"])
def test_retry_pins_new_pack_and_private_view(native, lab, project, decision):
    if decision == "continue":
        prep = native()
        assert prep["ok"], prep
        tid = prep["task_id"]
        previous = Path(prep["worktree_path"])
        old_sha = prep["pack_sha256"]
        failed = json.loads(mcp.oh_bros_report_submit("phase1", tid, REPORT, succeeded=False, **_grant(prep)))
        assert failed["ok"] and not previous.exists()
    else:
        pack, _ = pr2._build(lab)
        old_sha = hashlib.sha256(pack.pack_path.read_bytes()).hexdigest()
        tid = phase1.task(lab, "judge", agent="other", role="verify_review", review_target=pr2.TARGET,
                          background="Cost", upstream_refs=[str(pack.pack_path)])
        pr2._state(lab, tid, "failed")
    phase1.put(project, "alpha.md", "Updated proposal")
    task = lab.db.get_task(tid)
    receipt = json.loads(mcp.oh_bros_decide(
        "phase1", tid, task["revision"], decision, reroute_agent="native:research",
    ))
    assert receipt["ok"], receipt
    assert receipt["view_kind"] == "arena" and receipt["pack_sha256"] != old_sha
    assert Path(receipt["worktree_path"]).parent.name == f"a{task['attempt'] + 1}"
    ack = json.loads(mcp.oh_bros_native_ack("phase1", tid, **_grant(receipt)))
    assert ack["ok"] and ack["view_id"] == receipt["view_id"], ack
