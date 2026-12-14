"""P3 execution evidence, integrated read views, credential rotation and continue feedback."""

import hashlib
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import hooks_cmd, mcp_server as mcp, runner
from oh_bros.contracts import CredentialStatus, DecisionKind, TaskBrief, TaskState
from oh_bros.discovery import engine
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import scope_guard
from oh_bros.workspace.isolation import PreparedWorkspace, WorkspaceObservation


def git(repo, *args, data=None):
    return subprocess.run(["git", "-C", str(repo), *args], input=data, capture_output=True, check=True).stdout


@pytest.fixture
def scope_case(tmp_path):
    work = tmp_path / "repo"
    work.mkdir()
    git(work, "init", "-q")
    (work / "binary").write_bytes(b"base\0")
    (work / ".gitignore").write_bytes(b"# initial\n")
    git(work, "add", ".")
    tree = git(work, "write-tree").decode().strip()
    commit = git(work, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                 "commit-tree", tree, "-m", "base").decode().strip()
    git(work, "update-ref", "HEAD", commit)
    (work / "binary").write_bytes(b"stage\0")
    git(work, "add", "binary")
    (work / "binary").write_bytes(b"work\0")
    (work / ".gitignore").write_bytes(b"hidden\n")
    (work / "hidden").write_bytes(b"untracked\0")
    ws = PreparedWorkspace("git_worktree", work, tmp_path / "project", commit)
    evidence = tmp_path / "evidence"

    def enforce():
        view = scope_guard._git_view(work, commit)
        assert view is not None
        obs = WorkspaceObservation(diff_files=sorted(view[0]), untracked_files=sorted(view[1]))
        return scope_guard.enforce_and_revert_out_of_scope(
            ws, obs, attempt_dir=evidence, read_only=True, write_scope=[], protected_paths=[], allow_dependency_changes=False,
        )

    return work, evidence, enforce


@pytest.mark.parametrize("error", ["diff", "replace", "timeout", "empty"])
def test_evidence_error_prevents_all_workspace_mutations(scope_case, monkeypatch, error):
    work, _, enforce = scope_case
    original = scope_guard._run_git
    mutations = []

    def audited(cwd, args, **kwargs):
        if {"checkout", "reset", "rm"}.intersection(args):
            mutations.append(args)
        return original(cwd, args, **kwargs)

    monkeypatch.setattr(scope_guard, "_run_git", audited)
    if error == "replace":
        def fail(*args):
            raise OSError("simulated disk full")
        monkeypatch.setattr(scope_guard.os, "replace", fail)
    else:
        run = subprocess.run

        def fail_diff(args, **kwargs):
            if "--binary" in args:
                if error == "timeout":
                    raise subprocess.TimeoutExpired(args, 120)
                return subprocess.CompletedProcess(args, 5 if error == "diff" else 0, stdout=b"", stderr=b"")
            return run(args, **kwargs)

        monkeypatch.setattr(subprocess, "run", fail_diff)
    result = enforce()
    assert result.evidence_capture_error and result.revert_failures
    assert not mutations
    assert git(work, "show", ":binary") == b"stage\0"
    assert (work / "binary").read_bytes() == b"work\0"
    assert (work / "hidden").read_bytes() == b"untracked\0"


def test_multiround_crash_preserves_index_worktree_and_new_files(scope_case, monkeypatch):
    work, evidence, enforce = scope_case
    original = scope_guard._run_git

    def crash(cwd, args, **kwargs):
        if "rm" in args:
            raise RuntimeError("crash after round two was published")
        return original(cwd, args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(scope_guard, "_run_git", crash)
        with pytest.raises(RuntimeError, match="round two"):
            enforce()
    manifests = list(evidence.glob("reverted_rounds/*/manifest.json"))
    assert len(manifests) == 2
    entries = {}
    for manifest in manifests:
        for entry in json.loads(manifest.read_bytes())["entries"]:
            artifacts = {}
            for key, ref in entry["artifacts"].items():
                data = (manifest.parent / ref["artifact"]).read_bytes()
                assert (len(data), hashlib.sha256(data).hexdigest()) == (ref["size"], ref["sha256"])
                artifacts[key] = data
            entries[entry["path"]] = artifacts
    assert entries["hidden"]["backup"] == b"untracked\0"
    (work / "hidden").write_bytes(b"later edit")
    assert enforce().revert_failures == ["hidden"]
    assert (work / "hidden").read_bytes() == b"later edit"
    git(work, "apply", "--index", "-", data=entries["binary"]["staged"])
    git(work, "apply", "-", data=entries["binary"]["unstaged"])
    assert git(work, "show", ":binary") == b"stage\0"
    assert (work / "binary").read_bytes() == b"work\0"


def grant(receipt):
    return {key: receipt[key] for key in ("lease_token", "expected_revision", "expected_attempt")}


@pytest.fixture
def integrated(tmp_path, monkeypatch):
    from test_non_git_direct_and_snapshot_guards import _setup_mock_agents

    _setup_mock_agents(tmp_path, monkeypatch)
    root = tmp_path / "project"
    root.mkdir()
    (root / "hello.txt").write_text("old")
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    parent, _ = ledger.prepare_task(run_id="run", request_id="writer", project_root=str(root),
                                    brief=TaskBrief(goal="write", access="write", write_scope=["hello.txt"]),
                                    agent_id="writer", family="test", model=None, effort=None)
    source = paths.runs_dir / "run" / "integration" / "snapshot"
    source.mkdir(parents=True)
    (source / "hello.txt").write_text("new")
    tid = parent["task_id"]
    with ledger._tx() as conn:
        conn.execute("UPDATE runs SET integration_worktree = ? WHERE run_id = 'run'", (str(source),))
        conn.execute("UPDATE tasks SET state = 'accepted' WHERE task_id = ?", (tid,))
    ledger.mark_task_integrated(run_id="run", task_id=tid, status="merged")

    def prepare(agent):
        reply = json.loads(mcp.oh_bros_prepare(
            run_id="run", project_root=str(root), request_id=agent, goal="Read hello.txt", role="explore",
            access="read_only", agent=agent, depends_on=[tid],
        ))
        assert reply["ok"], reply
        return reply

    return root, source, ledger, prepare, tid


def test_cli_reads_the_integrated_view_and_reclaims_only_its_copy(integrated):
    root, source, _, prepare, _ = integrated
    prep = prepare("mock-ro-bro")
    result = runner.execute_task(prep["task_id"])
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail
    assert "Read new from" in result.claimed.summary
    view = Path(result.observed.cwd)
    assert not view.exists()
    manifest = json.loads((view.parent / "readonly_view.json").read_bytes())
    assert manifest["view_path"] == str(view) and manifest["integration_seq"] == 1
    assert (root / "hello.txt").read_bytes() == b"old" and (source / "hello.txt").read_bytes() == b"new"


@pytest.mark.parametrize("invalidate", ["success", "generation", "source", "view", "missing"])
def test_native_read_receipts_hook_and_submit(integrated, invalidate):
    root, source, ledger, prepare, parent = integrated
    receipt = prepare("native:research")
    tid = receipt["task_id"]
    view = Path(receipt["worktree_path"])
    file = view / "hello.txt"
    assert file.read_bytes() == b"new"
    assert file.stat().st_mode & 0o222 == 0
    if getattr(os, "geteuid", lambda: -1)() != 0:
        with pytest.raises(PermissionError):
            file.write_bytes(b"unexpected")
    prompt = f"[oh-bros task={tid}] read from '{view}'"

    def invoke(**edits):
        args = {"TypeName": "research", "cwd": str(view), "Prompt": prompt, **edits}
        return hooks_cmd.handle_pre_tool({"workspaceRoot": str(root), "toolCall": {"name": "invoke_subagent", "args": args}})

    assert invoke()["decision"] == "allow"
    for overrides in ({"TypeName": "self"}, {"cwd": str(source)}, {"Prompt": prompt.split(" read")[0]},
                      {"Prompt": prompt + f" and '{root}'"}, {"Prompt": prompt + f" and '{source}'"}):
        assert invoke(**overrides)["decision"] == "deny"
    ack = json.loads(mcp.oh_bros_native_ack("run", tid, **grant(receipt)))
    assert ack["ok"], ack
    for key in ("worktree_path", "integration_seq", "state_digest"):
        assert receipt[key] == ack[key]
    if invalidate == "generation":
        ledger.mark_task_integrated(run_id="run", task_id=parent, status="merged")
    elif invalidate == "source":
        (source / "hello.txt").write_bytes(b"later")
    elif invalidate in ("view", "missing"):
        view.chmod(0o700)
        file.chmod(0o600)
        if invalidate == "view":
            file.write_bytes(b"tamper")
            file.chmod(0o400)
        else:
            file.unlink()
        view.chmod(0o500)
    if invalidate != "success":
        assert invoke()["decision"] == "deny"
        stale = json.loads(mcp.oh_bros_native_ack("run", tid, **grant(ack)))
        assert not stale["ok"] and stale["reprepare_required"]
    result = json.loads(mcp.oh_bros_report_submit("run", tid, "read new", **grant(ack)))
    assert result["ok"] == (invalidate == "success"), result
    if invalidate == "success":
        assert not view.exists()
    assert (root / "hello.txt").read_bytes() == b"old"
    assert (source / "hello.txt").read_bytes() == (b"later" if invalidate == "source" else b"new")


def test_rotation_invalidates_quick_cache_and_verified_inheritance(tmp_path, monkeypatch, caplog):
    paths = resolve_paths()
    paths.config_dir.mkdir(parents=True)
    auth = tmp_path / "auth.bin"
    file_a, file_b = b"file-test-secret-A", b"file-test-secret-B"
    env_a, env_b = "env-test-secret-A", "env-test-secret-B"
    auth.write_bytes(file_a)
    monkeypatch.setenv("PROBE_TEST_SECRET", env_a)
    config = {"agents": {"local": {"command": sys.executable, "vendor": "local", "model": "local",
                                    "credential_paths": [str(auth)], "env": {"LOCAL_API_KEY": "$" + "{env:PROBE_TEST_SECRET}"}}}}
    (paths.config_dir / "custom_agents.yaml").write_text(json.dumps(config))
    ledger = Ledger(paths.db_path)
    probes = []

    def probe(self, record, *, cwd):
        probes.append((record.agent_id, {opt.credential for opt in record.model_options}))
        for option in record.model_options:
            option.credential = CredentialStatus.VERIFIED

    monkeypatch.setattr(engine.DiscoveryEngine, "_run_l3_probes", probe)

    def cached():
        return next(r for r in mcp._quick_discovery_cached(ledger, paths) if r.agent_id == "local")

    first = cached()
    assert first.credential_fingerprint.digest.startswith("v2:") and cached() is first
    for opt in first.model_options:
        opt.credential = CredentialStatus.VERIFIED
    ledger.save_agent_record(first)
    prev = first
    for change in ("environment", "file", "key"):
        if change == "environment":
            monkeypatch.setenv("PROBE_TEST_SECRET", env_b)
        elif change == "file":
            stamp = auth.stat()
            auth.write_bytes(file_b)
            os.utime(auth, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        else:
            (paths.data_dir / ".credential_hmac_key").write_bytes(b"corrupt")
        current = cached()
        assert current.credential_fingerprint.digest != prev.credential_fingerprint.digest
        assert cached() is current
        assert probes[-1][0] == "local" and CredentialStatus.VERIFIED not in probes[-1][1]
        prev = current
    calls = list(probes)
    mcp._invalidate_quick_discovery_cache()
    unchanged = cached()
    assert probes == calls
    assert all(opt.credential == CredentialStatus.VERIFIED for opt in unchanged.model_options)
    assert len([p for p in probes if p[0] == "local"]) == 3
    key = paths.data_dir / ".credential_hmac_key"
    assert len(key.read_bytes()) == 32
    if os.name != "nt":
        assert stat.S_IMODE(key.stat().st_mode) == 0o600
    emitted = (repr(mcp._quick_discovery_cache) + caplog.text + prev.model_dump_json()).encode() + paths.db_path.read_bytes()
    assert all(secret not in emitted for secret in (file_a, file_b, env_a.encode(), env_b.encode()))


@pytest.mark.parametrize("markers", [1, 2])
def test_continue_decision_preserves_revision_and_literal_feedback(tmp_path, markers):
    ledger = Ledger(resolve_paths().db_path)
    brief = TaskBrief(goal="resume", extra_instructions="old prompt\n\n[Feedback]\nlegacy content")
    row, _ = ledger.prepare_task(run_id="run", request_id="t", project_root=str(tmp_path), brief=brief,
                                 agent_id="worker", family="test", model=None, effort=None)
    args = dict(run_id="run", task_id=row["task_id"])
    wanted = "  Keep this leading instruction\n" + "\n\n[Feedback]\nmore\n" * markers + "end  \n"
    earlier = ledger.record_decision(**args, expected_revision=row["revision"], decision=DecisionKind.CONTINUE, feedback="older")
    latest = ledger.record_decision(**args, expected_revision=earlier["revision"], decision=DecisionKind.CONTINUE, feedback=wanted)

    def recover(rev):
        return runner._resolve_resume_feedback(**args, revision=rev, brief=brief, ledger=ledger, feedback="")
    assert recover(latest["revision"]) == wanted
    assert recover(earlier["revision"]) == "older"
    assert recover(1) == "[Legacy task instructions, verbatim]\n" + brief.extra_instructions
    assert wanted in runner._render_resume_delta_prompt(brief, task_id=row["task_id"], attempt=2, feedback=wanted)
