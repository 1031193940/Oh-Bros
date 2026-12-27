"""Wave 2B T2-4 black-box contracts. Workers, commands, repositories and leases are local."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import pytest

from oh_bros import cli
from oh_bros import mcp_server as mcp
from oh_bros.contracts import AgentRecord
from oh_bros.contracts import ModelOption
from oh_bros.contracts import TaskBrief
from oh_bros.paths import ensure_dirs
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import compute_spec_digest
from oh_bros.runner import execute_task
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from test_m2_integration_conflicts import git

RUN = "r-wave2b"
REPORT = "## Status\ndone\n## Summary\n"
REASON = "Operator reviewed the release offline"
PY = f'"{sys.executable}" -E -B'
VERIFY = f"{PY} probe.py green"
CHECK = {"id": "spec-green", "text": "value is green", "check": VERIFY}


def db():
    return Ledger(resolve_paths().db_path)


def query(sql, params=()):
    with closing(sqlite3.connect(resolve_paths().db_path)) as conn, conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(sql, params)]


def contract(repo, hydration=None, **verification):
    data = {"hydration": hydration or {"mode": "none"}, "verification": verification}
    (repo / ".oh-bros.yaml").write_text(json.dumps(data), encoding="utf-8")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "value.txt").write_bytes(b"red\n")
    (project / "probe.py").write_text(
        "import json\nimport sys\nimport time\nfrom pathlib import Path\n"
        "name = sys.argv[1]\n"
        f"_lock = Path({str(tmp_path / 'trace.lock')!r})\n"
        "while True:\n"
        "    try:\n"
        "        _lock.mkdir()\n"
        "        break\n"
        "    except FileExistsError:\n"
        "        time.sleep(0.005)\n"
        "try:\n"
        f"    with Path({str(tmp_path / 'trace.jsonl')!r}).open('a', encoding='utf-8') as f:\n"
        "        print(json.dumps([str(Path.cwd()), name]), file=f)\n"
        "finally:\n"
        "    _lock.rmdir()\n"
        "def value():\n    return Path('value.txt').read_bytes().strip()\nif name == 'green':\n    assert value() == b'green'\n"
        "if name.startswith('fail'):\n    print((name + ' ') * 400)\n    sys.exit(7)\n",
        encoding="utf-8",
    )
    contract(project, baseline_required=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    paths = resolve_paths()
    ensure_dirs(paths)
    agents, commands = [], {}
    for aid, family in (("writer", "openai"), ("reader", "deepseek"), ("native:self", "google"),
                        ("native:research", "google")):
        native = aid.startswith("native:")
        agent = AgentRecord(
            agent_id=aid, display_name=aid, vendor=family, family=family, executor="native" if native else "cli",
            selected_binary="native" if native else sys.executable, health="L3", capabilities=["code_read", "code_write"],
            model_options=[ModelOption(slug=family, family=family, tier="flagship",
                                       credential="verified", efforts=["high", "xhigh"])],
        )
        agents.append(agent)
        db().save_agent_record(agent)
        if not native:
            edit = "from pathlib import Path\nPath('value.txt').write_bytes(b'green\\n')\n" if aid == "writer" else ""
            commands[aid] = {"args": ["-B", "-c", edit + f"print({(REPORT + 'Inspected value.txt:1.\nVerdict: pass')!r})"]}
    (paths.config_dir / "custom_agents.yaml").write_text(json.dumps({"agents": commands}), encoding="utf-8")
    monkeypatch.setattr(mcp.DiscoveryEngine, "discover", lambda self, **kwargs: agents)
    return project


def init_git(repo):
    for args in (("init",), ("config", "user.name", "Wave Spec"), ("config", "user.email", "spec@example.test"),
                 ("config", "core.autocrlf", "false"), ("add", "."), ("commit", "-m", "baseline")):
        git(repo, *args)


_DISPATCH_GRANTS = {}
_CREDENTIAL_FIELDS = ("lease_token", "expected_attempt", "expected_revision")


def prepare(repo, key, **kwargs):
    args = dict(access="write", agent="writer", write_scope=["value.txt"], risk="medium")
    args.update(kwargs)
    reply = json.loads(mcp.oh_bros_prepare(RUN, key, str(repo), key, **args))
    if reply.get("lease_token"):
        _DISPATCH_GRANTS[reply["task_id"]] = {k: reply[k] for k in _CREDENTIAL_FIELDS}
    return reply


def ok(reply):
    assert reply["ok"] is True, reply
    return reply


def denied(reply, error):
    assert (reply["ok"], reply.get("error")) == (False, error), reply


def submit(receipt_or_tid, summary="done"):
    if isinstance(receipt_or_tid, str):
        tid = receipt_or_tid
        grant = _DISPATCH_GRANTS[tid]
    else:
        tid = receipt_or_tid["task_id"]
        grant = {k: receipt_or_tid[k] for k in _CREDENTIAL_FIELDS if k in receipt_or_tid}
    return ok(json.loads(mcp.oh_bros_report_submit(RUN, tid, REPORT + summary, **grant)))


def accept(tid):
    return ok(json.loads(mcp.oh_bros_decide(RUN, tid, db().get_task(tid)["revision"], "accept")))


def observed(tid):
    return json.loads(db().get_task(tid)["result_json"])["observed"]


def review(repo, target, key="review", agent="reader", **kwargs):
    return prepare(repo, key, role="verify_review", access="read_only", write_scope=[], agent=agent,
                   review_target=target, **kwargs)


@pytest.mark.parametrize("scope", [[], [""], ["   "], ["."], ["./"], [".\\"], ["/"], ["*"], ["**"],
                                   ["**/*"], [".\\**\\*"], ["value.txt", "./"]])
@pytest.mark.parametrize("reason", [None, REASON], ids=["plain", "routing-override"])
def test_prepare_rejects_whole_repo_even_with_routing_override(repo, scope, reason):
    denied(prepare(repo, "scope", write_scope=scope, acceptance_criteria=[CHECK], override_reason=reason),
           "invalid_write_scope")


@pytest.mark.parametrize("risk", ["medium", "high"])
@pytest.mark.parametrize("acs", [[], [{"id": "manual", "check": None}], [{"id": "spaces", "check": "   "}]])
def test_prepare_requires_executable_evidence(repo, risk, acs):
    args = dict(risk=risk, acceptance_criteria=acs)
    denied(prepare(repo, "checks", **args), "missing_verification_checks")
    denied(prepare(repo, "checks", override_reason=REASON, **args), "missing_verification_checks")
    ok(prepare(repo, "checks", safety_override_reason=REASON, **args))


def test_broad_scope_safety_waiver_and_overlap_precedence(repo):
    ok(prepare(repo, "wide", write_scope=["**/*"], acceptance_criteria=[CHECK], safety_override_reason=REASON))
    denied(prepare(repo, "overlap"), "write_scope_conflict")


def test_project_policy_and_effective_path_checks(repo):
    contract(repo, require_checks="all", path_gates=[{"id": "gate", "cmd": VERIFY, "paths": ["src/**"]}])
    denied(prepare(repo, "low", risk="low"), "missing_verification_checks")
    ok(prepare(repo, "covered", risk="low", write_scope=["src/x"]))
    contract(repo, require_checks="none")
    ok(prepare(repo, "disabled", risk="high"))


def test_prepare_retains_new_brief_fields_and_idempotency_view(repo):
    args = dict(task_profile="bugfix", requires_shell=True, competing_group="race", review_paths=["src/"],
                max_changed_lines=11, max_changed_files=2, max_inner_heal=1, allow_dependency_changes=True,
                safety_override_reason=REASON, acceptance_criteria=[dict(CHECK, mode="red_to_green")])
    tid = ok(prepare(repo, "fields", **args))["task_id"]
    brief = TaskBrief.model_validate_json(db().get_task(tid)["brief_json"])
    assert {k: v for k, v in mcp._spec_view(brief).items() if k in args} == args
    assert ok(prepare(repo, "fields", **args))["task_id"] == tid
    assert not prepare(repo, "fields", **dict(args, max_changed_files=3))["ok"]


def test_native_workspace_sql_error_is_a_recoverable_receipt(repo, monkeypatch):
    def busy(*args, **kwargs):
        raise sqlite3.OperationalError("fixture database locked")

    monkeypatch.setattr(mcp, "prepare_native_write_workspace", busy)
    reply = prepare(repo, "db-error", agent="native:self", acceptance_criteria=[CHECK])
    assert not reply["ok"] and "fixture database locked" in reply["error"]
    # v0.5 atomic rollback leaves zero leaked task rows or scope leases so a retry recovers cleanly.
    assert db().find_task_by_request(RUN, "db-error") is None
    assert db().list_scope_leases(RUN) == []


def test_dirty_workspace_warning_observes_main(repo):
    init_git(repo)
    args = dict(access="read_only", role="explore", write_scope=[])
    assert not ok(prepare(repo, "clean", **args)).get("dirty_workspace_warning")
    (repo / "value.txt").write_bytes(b"local edit\n")
    assert ok(prepare(repo, "dirty", **args))["dirty_workspace_warning"]


@pytest.mark.parametrize("state", ["pending", "failed", "partial", "green", "no-checks"])
def test_review_task_needs_positive_evidence_for_every_check(repo, state):
    acs = [] if state == "no-checks" else [CHECK, dict(CHECK, id="second")]
    task = ok(prepare(repo, "target", agent="native:self", risk="low", acceptance_criteria=acs))
    tid = task["task_id"]
    if state != "pending":
        (Path(task["worktree_path"]) / "value.txt").write_bytes(b"red\n" if state == "failed" else b"green\n")
        assert submit(task)["state"] == ("failed" if state == "failed" else "succeeded")
    if state == "partial":
        result = json.loads(db().get_task(tid)["result_json"])
        result["observed"]["checks"].pop()
        query("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(result), tid))
    if state in ("green", "no-checks"):
        ok(review(repo, tid))
    elif state == "failed":
        # v0.5 AC-P2.4 Shift-Left gate: failed checks block task-ID blind review even with safety_override_reason.
        denied(review(repo, tid, override_reason=REASON), "review_blocked_unverified")
        denied(review(repo, tid, safety_override_reason=REASON), "review_blocked_unverified")
    else:
        denied(review(repo, tid, override_reason=REASON), "review_blocked_unverified")
        ok(review(repo, tid, safety_override_reason=REASON))


def land(repo, key="impl", **kwargs):
    task = ok(prepare(repo, key, **{"acceptance_criteria": [CHECK], **kwargs}))
    result = execute_task(task["task_id"])
    assert result.state.value == "succeeded", result.observed
    merged = accept(task["task_id"])["integration"]
    assert merged["merged"] == [task["task_id"]] and not merged["conflicts"], merged
    return task["task_id"]


@pytest.fixture(params=[False, True], ids=["snapshot", "git"])
def project(repo, request):
    if request.param:
        init_git(repo)
    return repo


def area():
    return resolve_paths().runs_dir / RUN / "integration"


def tree():
    return Path(db().get_run(RUN)["integration_worktree"])


def binding():
    ledger = db()
    briefs = [TaskBrief.model_validate_json(t["brief_json"]) for t in ledger.list_tasks(RUN)
              if t["integrated"] and json.loads(t["brief_json"])["access"] == "write"]
    state = integrator._integration_state_id(area().parent, tree(), git=bool(ledger.get_run(RUN)["base_commit"]))
    return state, compute_spec_digest(briefs)


def proof():
    state, digest = binding()
    [row] = query("SELECT * FROM integration_verifications WHERE run_id=? AND integration_state_id=? AND spec_digest=?",
                  (RUN, state, digest))
    return row


def apply(mode="apply", **kwargs):
    return integrator.apply_run_to_main(RUN, mode=mode, ledger=db(), **kwargs)


@pytest.mark.parametrize("git_repo", [True, False], ids=["git", "snapshot"])
def test_red_then_green_drains_hydrates_and_persists_current_evidence(repo, tmp_path, git_repo):
    fault = tmp_path / "fault"
    with (repo / "probe.py").open("a", encoding="utf-8") as out:
        out.write(f"if name == 'global':\n    assert not Path({str(fault)!r}).exists()\n")
    contract(repo, {"mode": "custom", "custom_commands": [f"{PY} probe.py hydrate"]}, baseline_required=True,
             frozen_checks=[{"id": "global", "cmd": f"{PY} probe.py global", "mode": "must_pass"}],
             path_gates=[{"id": "gate", "paths": ["value.txt"], "cmd": f"{PY} probe.py gate"},
                         {"id": "unrelated", "paths": ["docs/**"], "cmd": f"{PY} probe.py fail-unrelated"}])
    if git_repo:
        init_git(repo)
    red = {"id": "spec-red", "text": "reproduce the value regression", "mode": "expect_red",
           "check": f"{PY} regression.py red"}
    spec = ok(prepare(repo, "spec", agent="native:self", write_scope=["regression.py"], acceptance_criteria=[red]))
    (Path(spec["worktree_path"]) / "regression.py").write_text("from probe import value\nassert value() == b'green'\n", encoding="utf-8")
    sid = spec["task_id"]
    assert submit(spec)["state"] == "succeeded"
    check = next(c for c in observed(sid)["checks"] if c["id"] == "spec-red")
    assert (check["mode"], check["exit_code"], check["passed"]) == ("expect_red", 1, True)
    fault.touch()  # The worker succeeded, but the integration check now actually fails.
    first = accept(sid)["integration"]
    assert first["merged"] == [sid] and not first["verification_passed"]
    old_state, _ = binding()
    assert proof()["passed"] == 0
    marker = area() / "verification-failure.txt"
    old_marker = marker.read_text(encoding="utf-8")
    assert f"integration_state: {old_state}" in old_marker
    fault.unlink()

    impl = ok(prepare(repo, "repair", agent="native:self", depends_on=[sid],
                      acceptance_criteria=[dict(CHECK, mode="red_to_green")]))
    (Path(impl["worktree_path"]) / "value.txt").write_bytes(b"green\n")
    iid = impl["task_id"]
    assert submit(impl)["state"] == "succeeded"
    check = next(c for c in observed(iid)["checks"] if c["id"] == CHECK["id"])
    assert (check["mode"], check["baseline_exit_code"], check["exit_code"], check["passed"]) == (
        "red_to_green", 1, 0, True)
    second = accept(iid)["integration"]
    assert second["merged"] == [iid] and second["verification_passed"]
    assert (tree() / "regression.py").is_file() and (tree() / "value.txt").read_bytes() == b"green\n"
    log = [json.loads(line) for line in (tmp_path / "trace.jsonl").read_text(encoding="utf-8").splitlines()]
    actual = [name for cwd, name in log if Path(cwd) == tree()]
    assert actual.index("hydrate") < actual.index("global")
    assert {"gate", "green"} <= set(actual) and not {"red", "fail-unrelated"}.intersection(actual)
    row = proof()
    assert row["passed"] == 1 and row["integration_state_id"] != old_state
    assert {c.get("original_id") or c["id"] for c in json.loads(row["checks_json"])} == {"global", "gate", "spec-green"}
    export = area() / "proof.json"
    exported = json.dumps(json.loads(export.read_text(encoding="utf-8")))
    assert all(value in exported for value in binding()) and not (export.stat().st_mode & stat.S_IWUSR)
    marker.write_text(old_marker, encoding="utf-8")
    assert integrator.integrate_accepted_tasks(RUN, ledger=db()).verification_passed
    complete_review(repo, "reader")
    marker.write_text(old_marker, encoding="utf-8")  # Exercise apply independently of drain's cleanup.
    ok(apply())
    assert (repo / "value.txt").read_bytes() == b"green\n"


@pytest.mark.parametrize("evidence", ["absent", "failed", "green", "no-checks"])
def test_review_integration_requires_current_proof(project, evidence):
    land(project, risk="low", acceptance_criteria=[] if evidence == "no-checks" else [CHECK])
    if evidence == "absent":
        query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))
    elif evidence == "failed":
        assert query("UPDATE integration_verifications SET passed=0 WHERE run_id=? RETURNING spec_digest", (RUN,))
    if evidence in ("absent", "failed"):
        denied(review(project, "integration", override_reason=REASON), "review_blocked_unverified")
        ok(review(project, "integration", safety_override_reason=REASON))
    else:
        ok(review(project, "integration"))


def complete_review(project, agent, key="review", verdict="pass", *, review_mode="auto"):
    task = ok(review(project, "integration", key, agent, review_mode=review_mode))
    tid = task["task_id"]
    if agent.startswith("native:"):
        assert submit(task, f"Inspected value.txt:1.\nVerdict: {verdict}")["state"] == "succeeded"
    else:
        assert execute_task(tid).state.value == "succeeded"
    obs = observed(tid)
    assert (obs["review_target"], obs["review_verdict"]) == ("integration", verdict)
    assert (obs["integration_state_id"], obs["spec_digest"]) == binding()
    assert len(obs["diff_sha256"]) == 64 and obs["diff_sha256"] in Path(task["blind_review_pack"]).read_text("utf-8")
    return tid


@pytest.mark.parametrize("risk,agent,accepted", [("medium", "reader", True), ("high", "native:research", False)])
def test_release_requires_independent_review_and_applies_reviewed_bytes(project, risk, agent, accepted):
    writer = land(project, risk=risk)
    denied(apply(), "release_gate_blocked")
    assert (project / "value.txt").read_bytes() == b"red\n"
    neg = complete_review(project, "native:research", "negative", "fail")
    denied(apply(), "release_gate_blocked")
    tid = complete_review(project, agent)
    if accepted:
        accept(tid)
    assert db().get_task(writer)["family"] != db().get_task(tid)["family"]
    if risk == "high":
        # Wave 1A: HIGH requires proof and 1 independent cross-family passing review, not 2.
        ok(apply())
        assert (project / "value.txt").read_bytes() == b"green\n"
        return
    # Unresolved failing review from another family blocks release until superseded/cancelled.
    denied(apply(), "release_gate_blocked")
    ok(json.loads(mcp.oh_bros_decide(RUN, neg, db().get_task(neg)["revision"], "cancel")))
    ok(apply())
    assert (project / "value.txt").read_bytes() == b"green\n"


@pytest.mark.parametrize("change", ["tree", "spec"])
def test_release_rejects_stale_review_even_with_current_passing_proof(project, change):
    tid = land(project)
    complete_review(project, "native:research")
    previous = proof()
    if change == "spec":
        brief = json.loads(db().get_task(tid)["brief_json"])
        brief["acceptance_criteria"][0]["text"] += " after trimming whitespace"
        query("UPDATE tasks SET brief_json=? WHERE task_id=?", (json.dumps(brief), tid))
    else:
        value = tree() / "value.txt"
        value.write_bytes(b"green\n\n")
        if (project / ".git").exists():
            git(tree(), "commit", "-am", "change integrated bytes after review")
        else:
            manifest = area() / "manifest.json"
            data = json.loads(manifest.read_text("utf-8"))
            data["files"]["value.txt"]["new_sha256"] = hashlib.sha256(value.read_bytes()).hexdigest()
            manifest.write_text(json.dumps(data), encoding="utf-8")
    state, digest = binding()
    assert (state != previous["integration_state_id"], digest != previous["spec_digest"]) == (
        change == "tree", change == "spec")
    subprocess.run([sys.executable, "-E", "-B", "probe.py", "green"], cwd=tree(), check=True, timeout=30)
    getattr(db(), "record_integration_verification")(RUN, integration_state_id=state, spec_digest=digest,
                                                    passed=True, checks=json.loads(previous["checks_json"]))
    denied(apply(), "release_gate_blocked")
    assert (project / "value.txt").read_bytes() == b"red\n"
    complete_review(project, "native:research", "fresh", review_mode="full")
    ok(apply())
    assert (project / "value.txt").read_bytes() == (tree() / "value.txt").read_bytes()


def test_missing_proof_or_same_family_review_cannot_release(project):
    tid = land(project)
    rid = complete_review(project, "native:research")
    result = json.loads(db().get_task(rid)["result_json"])
    family = db().get_task(tid)["family"]
    result["observed"]["family"] = family
    query("UPDATE tasks SET family=?, result_json=? WHERE task_id=?", (family, json.dumps(result), rid))
    denied(apply(), "release_gate_blocked")
    complete_review(project, "reader", "independent")
    query("DELETE FROM integration_verifications WHERE run_id=?", (RUN,))
    denied(apply(), "release_gate_blocked")
    assert (project / "value.txt").read_bytes() == b"red\n"
    denied(apply(override_reason=REASON), "release_gate_blocked")
    assert (project / "value.txt").read_bytes() == b"red\n"


def test_cli_apply_override_is_forwarded_and_audited(project):
    land(project, risk="high")
    complete_review(project, "native:research")
    # Wave 1A: HIGH is release-ready with one independent family; the override is still audited.
    argv = ["apply", RUN, "--mode", "apply", "--override-reason", REASON]
    assert cli.build_parser().parse_args(argv).override_reason == REASON
    record = getattr(Ledger, "record_apply_override")
    with patch.object(Ledger, "record_apply_override", autospec=True, side_effect=record) as audit:
        assert cli.main(argv) == 0
    assert any(call.kwargs.get("reason") == REASON for call in audit.call_args_list)
    assert db().get_run(RUN)["apply_override_reason"] == REASON
    assert (project / "value.txt").read_bytes() == b"green\n"


@pytest.mark.parametrize("problem", ["ledger", "marker", "test_tampering_detected", "scope_violations", "reparse_violations"])
def test_override_never_waives_active_failure_and_exports_remain_available(project, problem):
    tid = land(project)
    if problem == "ledger":
        query("UPDATE integration_verifications SET passed=0 WHERE run_id=?", (RUN,))
    elif problem == "marker":
        (area() / "verification-failure.txt").write_text(f"failed\nintegration_state: {binding()[0]}\n", encoding="utf-8")
    else:
        result = json.loads(db().get_task(tid)["result_json"])
        result["observed"][problem] = True if problem == "test_tampering_detected" else ["outside.txt"]
        query("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(result), tid))
    reply = apply(override_reason=REASON)
    assert reply["ok"] is False and reply["error"], reply
    for mode in ("branch", "patch"):
        response = apply(mode)
        if mode == "branch" and not (project / ".git").exists() and not response["ok"]:
            assert "git" in response["error"].lower() and "branch" in response["error"].lower()
            continue
        metadata = json.dumps(ok(response)).lower()
        assert ("verif" in metadata or "proof" in metadata) and "review" in metadata
    assert (project / "value.txt").read_bytes() == b"red\n"


def test_ready_tasks_reflect_dependencies_and_native_running_lease(repo):
    args = dict(agent="native:research", access="read_only", write_scope=[], role="explore")
    prepared = ok(prepare(repo, "parent", **args))
    parent, other = prepared["task_id"], ok(prepare(repo, "other", **args))["task_id"]
    child = ok(prepare(repo, "child", depends_on=[parent], **args))["task_id"]
    ok(prepare(repo, "both", depends_on=[parent, other], **args))
    assert set(ok(json.loads(mcp.oh_bros_status(RUN)))["ready_tasks"]) == {parent, other}
    assert db().get_task(parent)["state"] == "prepared"
    acked = ok(json.loads(mcp.oh_bros_native_ack(RUN, parent, note="starting", lease_token=prepared["lease_token"])))
    assert db().get_task(parent)["state"] == "running"
    assert [lease["task_id"] for lease in db().list_active_leases()] == [parent]
    assert set(ok(json.loads(mcp.oh_bros_status(RUN)))["ready_tasks"]) == {other}
    assert submit(acked)["state"] == "succeeded" and not db().list_active_leases()
    assert set(accept(parent)["ready_tasks"]) == {other, child}
    assert set(ok(json.loads(mcp.oh_bros_status(RUN)))["ready_tasks"]) == {other, child}


async def test_native_ack_is_discoverable_as_mcp_tool():
    assert "oh_bros_native_ack" in {tool.name for tool in await mcp.mcp.list_tools()}


def test_native_digest_counts_untracked_and_fits_utf8(repo):
    init_git(repo)
    task = ok(prepare(repo, "digest", agent="native:self", write_scope=["value.txt", "new.txt"], acceptance_criteria=[CHECK]))
    tid, work = task["task_id"], Path(task["worktree_path"])
    (work / "value.txt").write_bytes(b"green\n")
    (work / "new.txt").touch()
    assert submit(task, "验证通过" * 180)["state"] == "succeeded"
    obs = observed(tid)
    assert obs["diff_files"] == ["value.txt"] and obs["untracked_files"] == ["new.txt"]
    digest = db().get_task(tid)["digest"]
    assert " files=2 " in digest and "验证" in digest and "\ufffd" not in digest
    assert len(digest.encode("utf-8")) <= 512


def test_native_failure_receipt_has_bounded_actionable_check_excerpts(repo):
    acs = [dict(CHECK, id=f"spec-fail-{i}", check=f"{PY} probe.py fail-{i}") for i in range(7)]
    acs.append(dict(CHECK, id="spec-ok", check=f"{PY} probe.py ok"))
    task = ok(prepare(repo, "fail", agent="native:self", acceptance_criteria=acs))
    raw = mcp.oh_bros_report_submit(RUN, task["task_id"], REPORT + "done", lease_token=task["lease_token"])
    reply = ok(json.loads(raw))
    assert reply["state"] == "failed" and len(raw.encode("utf-8")) <= 4096
    checks = reply["failed_checks"]
    assert 1 <= len(checks) == len({c["id"] for c in checks}) <= 5
    for c in checks:
        assert c["id"] in {a["id"] for a in acs[:-1]} and c["rc"] == 7
        assert c["id"].removeprefix("spec-") in c["excerpt"]


@pytest.mark.parametrize("policy,native,strict", [("medium_high", False, False), ("all", False, True),
                                                   ("medium_high", True, True)])
def test_low_risk_release_policy_and_custom_regression_paths(project, policy, native, strict):
    (resolve_paths().config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8",
    )
    contract(project, require_checks=policy, regression_test_paths=["value.txt"])
    args = dict(risk="low", task_profile="bugfix", acceptance_criteria=[dict(CHECK, id="unit", mode="must_pass")])
    if native:
        task = ok(prepare(project, "core", agent="native:self", **args))
        (Path(task["worktree_path"]) / "value.txt").write_bytes(b"green\n")
        assert submit(task)["state"] == "succeeded"
        assert accept(task["task_id"])["integration"]["merged"] == [task["task_id"]]
    else:
        land(project, **args)
    if strict:
        denied(apply(), "release_gate_blocked")
    else:
        ok(apply())
