"""T21. Exercise pending-CL delivery against a temporary client and simulated p4 receipts."""

from __future__ import annotations

import hashlib
import shutil
import subprocess
from pathlib import Path

import pytest

from oh_bros.workspace import perforce


def _digest(content):
    return hashlib.sha256(content).hexdigest() if content is not None else None


class PendingClient:
    """Keep real files on disk. Only replace the p4 process boundary."""

    def __init__(self, directory: Path):
        self.root = directory / "client"
        self.snapshot = directory / "verified"
        self.root.mkdir()
        self.snapshot.mkdir()
        self.files = {}
        self.depot = {}
        self.opened = {"unrelated.txt": ("default", "edit"), "other.txt": ("72", "edit")}
        for name in self.opened:
            (self.root / name).write_bytes(b"user work")
        self.writes = []
        self.fail = ""

    def stage(self, name, before, after):
        if before is not None:
            self.depot[name] = before
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_bytes(before)
        if after is not None:
            (self.snapshot / name).parent.mkdir(parents=True, exist_ok=True)
            (self.snapshot / name).write_bytes(after)
        self.files[name] = {
            "op": "add" if before is None else "delete" if after is None else "modify",
            "baseline_sha256": _digest(before),
            "new_sha256": _digest(after),
        }

    def deliver(self, client_name="reviewed", **options):
        from oh_bros.workspace.bugfix_perforce import deliver_p4_bugfix

        return deliver_p4_bugfix(self.root, self.snapshot, self.files, client_name=client_name, **options)

    def relative(self, raw):
        name = perforce.unescape_p4_path(raw).removeprefix("//depot/").removeprefix("//reviewed/")
        return (self.root / name).relative_to(self.root).as_posix()

    def __call__(self, cwd, args, *, stdin_text=None, timeout=10.0):
        assert cwd == self.root
        commands = {"info", "opened", "where", "fstat", "diff", "change", "add", "edit", "delete", "move"}
        command = next((word for word in args if word in commands), None)
        assert command is not None, f"Unexpected command (submit, reopen and revert are forbidden): {args}"

        def reply(output="", error=""):
            return subprocess.CompletedProcess(args, int(bool(error)), output, error)

        def tagged(name):
            return f"... depotFile //depot/{name}\n... clientFile //reviewed/{name}\n"

        if command == "info":
            return reply(f"... clientRoot {self.root}\n... clientName reviewed\n... userName tester\n... serverAddress local:1666\n")
        if command == "opened":
            if self.fail == command:
                return reply(error="server unavailable")
            return reply("".join(
                f"{tagged(name)}... change {change}\n... action {action}\n\n"
                for name, (change, action) in self.opened.items()
            ))
        if command in {"where", "fstat", "diff"}:
            names = [self.relative(name) for name in (stdin_text or "").splitlines()]
            if self.fail == command:
                return reply(error="query failed")
            if command == "where":
                return reply("".join(f"{tagged(name)}... path {self.root / name}\n\n" for name in names))
            if command == "fstat":
                return reply("".join(
                    f"{tagged(name)}... path {self.root / name}\n... haveRev 3\n... headRev 3\n\n"
                    for name in names if name in self.depot
                ))
            return reply("".join(
                f"==== //depot/{name}#3 - {self.root / name} ====\n@@ -1 +1 @@\n-before\n+dirty\n"
                for name in names if name in self.depot and (self.root / name).read_bytes() != self.depot[name]
            ))
        self.writes.append(command)
        if command == "change":
            assert "-i" in args and "Change:" in stdin_text and "new" in stdin_text
            assert "//depot/" not in stdin_text, "Must create an empty CL without importing default files"
            assert len(self.writes) == 1
            if self.fail == "race":
                (self.root / "file.txt").write_bytes(b"concurrent user write")
            return reply("Change 101 created.\n")

        assert args[args.index("-c") + 1] == "101"
        name = self.relative(args[-1])
        assert name in self.files and name not in self.opened
        if self.fail == "second-edit" and len(self.writes) == 3:
            return reply(error="second file locked")
        if command == "delete":
            (self.root / name).unlink()
        elif command == "move":
            source = self.relative(args[-2])
            assert self.opened[source] == ("101", "edit")
            (self.root / source).rename(self.root / name)
            self.opened[source] = ("101", "move/delete")
            command = "move/add"
        elif command == "add":
            assert (self.root / name).read_bytes() == (self.snapshot / name).read_bytes()
        self.opened[name] = ("72" if self.fail == "ownership" else "101", command)
        if self.fail == "corrupt" and command == "add":
            (self.root / name).write_bytes(b"not reviewed")
        return reply()


@pytest.fixture
def client(tmp_path, monkeypatch):
    workspace = PendingClient(tmp_path)
    monkeypatch.setenv("P4CLIENT", "reviewed")
    monkeypatch.setattr(perforce, "_run_p4", workspace)
    return workspace


def test_p4_pending_delivery_matches_review_including_moves_without_touching_user_changes(client):
    existing = client.opened.copy()
    client.stage("src/app.txt", b"before", b"after")
    client.stage("new blob.bin", None, b"\x00\x01")
    client.stage("obsolete.txt", b"old", None)
    client.stage("old.txt", b"moved", None)
    client.stage("renamed.txt", None, b"after move")
    result = client.deliver(moves={"old.txt": "renamed.txt"})
    assert result["ok"] and result["change"] == "101"
    assert set(result["files"]) == client.files.keys()
    assert client.opened == {
        **existing, "src/app.txt": ("101", "edit"), "new blob.bin": ("101", "add"),
        "obsolete.txt": ("101", "delete"), "old.txt": ("101", "move/delete"),
        "renamed.txt": ("101", "move/add"),
    }
    for name, entry in client.files.items():
        path = client.root / name
        assert _digest(path.read_bytes() if path.exists() else None) == entry["new_sha256"]
    assert all((client.root / name).read_bytes() == b"user work" for name in existing)


@pytest.mark.parametrize("case", [
    "default", "72", "where", "opened", "fstat", "diff", "unopened", "changed", "snapshot", "wrong-client", "path",
])
def test_p4_preflight_rejects_conflicts_and_unverified_inputs_before_creating_cl(client, case):
    client.stage("a.txt", b"ok", b"updated")
    client.stage("file.txt", b"before", b"after")
    client.fail = case
    if case in ("default", "72"):
        client.opened["file.txt"] = (case, "edit")
    elif case == "unopened":
        client.depot["file.txt"] = b"original depot version"
    elif case == "changed":
        (client.root / "file.txt").write_bytes(b"user edit after review")
    elif case == "snapshot":
        (client.snapshot / "file.txt").write_bytes(b"different candidate")
    elif case == "path":
        client.files["../file.txt"] = client.files.pop("file.txt")
    before = {path: path.read_bytes() for path in client.root.iterdir()}
    result = client.deliver(client_name="different" if case == "wrong-client" else "reviewed")
    assert not result["ok"] and result["error"]
    assert client.writes == []
    assert before == {path: path.read_bytes() for path in client.root.iterdir()}


def test_p4_partial_failure_reports_completed_and_remaining_without_stealing_or_reverting_files(client):
    client.stage("first.txt", b"old", b"new")
    client.stage("second.txt", b"old", b"new")
    client.fail = "second-edit"
    result = client.deliver()
    assert not result["ok"] and result["change"] == "101"
    assert result["completed"] == ["first.txt"] and result["remaining"] == ["second.txt"]
    assert (client.root / "first.txt").read_bytes() == b"new"
    assert (client.root / "second.txt").read_bytes() == b"old"
    assert client.opened["first.txt"] == ("101", "edit")
    assert not client.deliver()["ok"], "A retry must detect the partial CL before starting a new one"
    assert client.writes.count("change") == 1


@pytest.mark.parametrize("failure", ["ownership", "corrupt", "race"])
def test_p4_rechecks_client_and_reviewed_bytes_even_if_commands_return_success(client, failure):
    client.stage("file.txt", b"old" if failure == "race" else None, b"new")
    client.fail = failure
    result = client.deliver()
    assert not result["ok"] and result["error"] and result["change"] == "101"
    if failure == "race":
        assert (client.root / "file.txt").read_bytes() == b"concurrent user write"


def test_t21_verified_non_git_candidate_requires_specific_client_permission(client):
    from test_bugfix_workflow_spec import _diagnosis, _finish, _run_probe

    from oh_bros.contracts import AcceptanceCriterion, ObservedReport, TaskBrief, VerificationCheckResult
    from oh_bros.paths import ensure_dirs, resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack
    from oh_bros.quality.bugfix import evaluate_request
    from oh_bros.storage.sqlite_ledger import Ledger
    from oh_bros.workspace.isolation import compute_workspace_diff_sha256
    from oh_bros.workspace.snapshot_evidence import _ensure_run_baseline_snapshot, _snapshot_diff

    paths = resolve_paths()
    ensure_dirs(paths)
    ledger = Ledger(paths.db_path)
    run_id = "r-p4-bugfix"
    run_dir = paths.runs_dir / run_id
    project, work = client.root, client.snapshot
    updated = b"def valid(value): return value >= 0\n"
    client.stage("logic.py", b"def valid(value): return value > 0\n", updated)
    (project / "probe.py").write_bytes(b"from logic import valid\nassert valid(0), 'zero rejected'\nassert not valid(-1)\n")
    baseline = _ensure_run_baseline_snapshot(run_dir, project, paths=paths)
    red = _run_probe(baseline)
    assert red.returncode == 1 and "AssertionError: zero rejected" in red.stderr
    shutil.copytree(baseline, work, dirs_exist_ok=True)
    (work / "logic.py").write_bytes(updated)
    assert _run_probe(work).returncode == 0

    criterion = AcceptanceCriterion(id="zero", text="preserve negative rejection", check="python probe.py",
                                    mode="red_to_green", kind="behavioral")
    brief = TaskBrief(goal="accept zero", access="write", task_profile="bugfix", write_scope=["logic.py"],
                      frozen_paths=["probe.py"], acceptance_criteria=[criterion])
    writer, _ = ledger.prepare_task(run_id=run_id, request_id="fix", project_root=str(project), brief=brief,
                                    agent_id="codex", family="openai", model=None, effort="high", tier="flagship")
    task_id = writer["task_id"]
    patch = run_dir / "tasks" / task_id / "a1" / "diff.patch"
    patch.parent.mkdir(parents=True, exist_ok=True)
    patch.write_bytes(_snapshot_diff(baseline, work, ["logic.py"]))
    digest = _digest(patch.read_bytes())
    _finish(ledger, writer, ObservedReport(
        agent_id="codex", family="openai", cwd=str(work), exit_code=0, duration_s=0.1,
        diff_artifact_ref=str(patch), diff_files=["logic.py"], diff_sha256=compute_workspace_diff_sha256(work, ["logic.py"]),
        checks=[VerificationCheckResult(id="zero", cmd=criterion.check, passed=True, mode="red_to_green", kind="behavioral",
                                        baseline_exit_code=red.returncode, exit_code=0)],
    ))
    pack = build_blind_review_pack(run_id, target=task_id, ledger=ledger, paths=paths)
    assert "value >= 0" in pack.pack_path.read_text(encoding="utf-8")
    reader, _ = ledger.prepare_task(
        run_id=run_id, request_id="review", project_root=str(project),
        brief=TaskBrief(role="verify_review", goal="check regression", review_target=task_id),
        agent_id="claude-code", family="anthropic", model=None, effort="high", tier="flagship",
    )
    _finish(ledger, reader, ObservedReport(
        agent_id="claude-code", family="anthropic", cwd=str(work), exit_code=0, duration_s=0.1,
        review_target=task_id, review_verdict="pass", review_coverage_ok=True, diff_sha256=pack.diff_sha256,
        spec_digest=pack.spec_digest, contract_sha256=pack.contract_sha256, review_policy_digest=pack.review_policy_digest,
    ))
    request = {
        "diagnosis": dict(_diagnosis(), baseline="p4:reviewed@3", current_baseline="p4:reviewed@3", repair_requested=True),
        "reproduction": dict(expected="AssertionError: zero rejected", output=red.stderr, exit_code=red.returncode),
        "task_id": task_id, "attempt": 1, "patch_sha256": digest, "changes": {"logic.py": ["include zero"]},
        "verification": {"candidate_id": digest, "passed": ["probe.py"]}, "delivery": {"client": "reviewed"},
    }
    assert evaluate_request(request)["action"] == "deliver"
    assert evaluate_request(request, deliver=True)["action"] == "stop"
    request["delivery"]["client_authorized"] = True
    (work / "logic.py").write_bytes(b"not reviewed")
    assert evaluate_request(request, deliver=True)["action"] == "stop"
    assert not client.writes and (project / "logic.py").read_bytes() == client.depot["logic.py"]

    (work / "logic.py").write_bytes(updated)
    result = evaluate_request(request, deliver=True)
    assert result["resolved"] and result["delivery"]["change"] == "101"
    assert client.writes == ["change", "edit"] and client.opened["logic.py"] == ("101", "edit")
    assert _run_probe(project).returncode == 0 and not ledger.get_task(task_id)["integrated"]
