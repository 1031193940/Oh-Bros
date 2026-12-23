"""Executable specification for docs/dev/v0.5-speed-contracts.md, section 1."""

import inspect
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from collections import namedtuple
from contextlib import closing
from functools import wraps
from unittest.mock import Mock

import pytest

from oh_bros.contracts import AcceptanceCriterion, AccessMode, AgentRecord, ObservedReport, TaskBrief, VerificationCheckResult
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.project_contract import ProjectContract

SECONDS = "prepare_s worktree_s hydrate_s ttft_s agent_exec_s checks_s integration_s total_s dead_air_s".split()
HITS = ["process_warm_hit", "session_resume_hit"]
CORE = "q.sql app.yaml app.yml app.toml app.json go.sh go.ps1 .oh-bros.yaml AGENTS.md SKILL.md".split()
RUN = "r-foundation"


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch, _hermetic_oh_bros_env):
    for key in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "DSH_HOME", "CODEX_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME"):
        monkeypatch.setenv(key, str(tmp_path))
    monkeypatch.delenv("OH_BROS_SUBAGENT", raising=False)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))


def check(key="unit"):
    return AcceptanceCriterion(id=key, text=key, mode="must_pass", check=key)


def task(repo, brief=None, agent_id="codex"):
    db = Ledger(resolve_paths().db_path)
    agent = AgentRecord(agent_id=agent_id, adapter=agent_id, display_name=agent_id, vendor=agent_id,
                        family=agent_id, selected_binary=sys.executable, version="1.2.3", health="L2",
                        auth_state="verified", default_model="default", capabilities=["code_read", "code_write"])
    db.save_agent_record(agent)
    row, _ = db.prepare_task(run_id=RUN, request_id="req", project_root=str(repo), brief=brief or TaskBrief(goal="Inspect"),
                             agent_id=agent_id, family=agent.family, model=None, effort=None)
    return db, row["task_id"]


def git(repo, *args):
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


def init_repo(repo, names):
    repo.mkdir()
    git(repo, "init")
    for rel in names:
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"original\n")
    git(repo, "add", ".")
    git(repo, "-c", "user.name=Spec", "-c", "user.email=test@example.invalid", "commit", "-m", "seed")


def test_p01_contract_defaults_and_independent_reports():
    from oh_bros.contracts import AttemptPhaseTimings, RiskLevel

    assert RiskLevel.CRITICAL.value == "critical"
    fields = AttemptPhaseTimings().model_dump()
    for name, cls in [(s, float) for s in SECONDS] + [(h, bool) for h in HITS]:
        assert type(fields[name]) is cls and fields[name] == cls()
    duration = VerificationCheckResult(id="c", cmd="c", passed=True, exit_code=0).duration_s
    assert type(duration) is float and duration == 0.0
    left, right = (ObservedReport(agent_id="a", family="f", cwd=".", exit_code=0, duration_s=0) for _ in range(2))
    assert left.phase_timings == {}
    left.phase_timings["checks_s"] = 3.0
    assert right.phase_timings == {}


def legacy_db(repo):
    """Restore the affected tables to their v5 layout; retain actual run/task rows."""
    ledger, tid = task(repo)
    with closing(sqlite3.connect(ledger.db_path)) as conn, conn:
        for table in ("attempt_phases", "check_runs", "risk_ratchet"):
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        conn.executescript("""
            DROP TABLE telemetry;
            CREATE TABLE telemetry(id INTEGER PRIMARY KEY AUTOINCREMENT, agent_id TEXT NOT NULL,
                family TEXT NOT NULL, role TEXT NOT NULL, model TEXT, effort TEXT, attempt INTEGER NOT NULL,
                succeeded INTEGER NOT NULL, scope_violated INTEGER NOT NULL DEFAULT 0,
                tool_degraded INTEGER NOT NULL DEFAULT 0, failure_kind TEXT NOT NULL DEFAULT 'none',
                duration_s REAL NOT NULL DEFAULT 0.0, created_at TEXT NOT NULL);
            CREATE INDEX idx_telemetry_agent_role ON telemetry(agent_id,role);
            INSERT INTO telemetry(agent_id,family,role,attempt,succeeded,duration_s,created_at)
                VALUES('old','family','explore',2,1,3.75,'yesterday');
            UPDATE schema_meta SET value='5' WHERE key='version';
        """)
    return ledger.db_path, tid, ledger.get_task(tid), ledger.get_run(RUN)


def test_p01_v5_migration_atomic_idempotent_and_lossless(tmp_path, monkeypatch):
    from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION

    path, tid, old_task, old_run = legacy_db(tmp_path)
    assert SCHEMA_VERSION == 7
    schema = "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"
    with closing(sqlite3.connect(path)) as conn:
        before = conn.execute(schema).fetchall()
    connect = Ledger._connect

    def deny_version_write(self):
        conn = connect(self)

        def authorize(op, table, *args):
            if table == "schema_meta" and op in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE):
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        conn.set_authorizer(authorize)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(Ledger, "_connect", deny_version_write)
        with pytest.raises(sqlite3.DatabaseError):
            Ledger(path)
    version = "SELECT value FROM schema_meta WHERE key='version'"
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(schema).fetchall() == before
        assert conn.execute(version).fetchone() == ("5",)
    for _ in range(2):
        db = Ledger(path)
        assert db.get_task(tid) == old_task and db.get_run(RUN) == old_run
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute(version).fetchone() == ("7",)
            assert conn.execute("SELECT agent_id,duration_s,task_id,run_id,tool_use_count,input_tokens,"
                                "output_tokens FROM telemetry").fetchall() == [("old", 3.75, "", "", 0, None, None)]
            tables = {"attempt_phases": ["attempt", *SECONDS, *HITS],
                      "check_runs": "attempt check_id mode exit_code passed duration_s cache_hit".split(),
                      "risk_ratchet": "trigger_id old_risk new_risk evidence_ref detail".split()}
            for table, extra in tables.items():
                cols = {r[1]: r for r in conn.execute(f"PRAGMA table_info({table})")}
                assert cols["id"][2].upper() == "INTEGER" and cols["id"][5] == 1
                for key in ["run_id", "task_id", "created_at", *extra]:
                    expected = ("REAL" if key in [*SECONDS, "duration_s"] else "INTEGER"
                                if key in [*HITS, "attempt", "passed", "cache_hit", "exit_code"] else "TEXT")
                    assert (cols[key][2].upper(), cols[key][3]) == (expected, 1)
            cols = {r[1]: r for r in conn.execute("PRAGMA table_info(telemetry)")}
            for key in ("task_id", "run_id", "tool_use_count", "input_tokens", "output_tokens"):
                assert cols[key][2].upper() == ("TEXT" if key in ("task_id", "run_id") else "INTEGER")
                assert bool(cols[key][3]) == (key not in ("input_tokens", "output_tokens"))


def test_p01_attempt_and_check_storage_is_scoped(tmp_path):
    db, tid = task(tmp_path)
    for attempt in (1, 2):
        db.record_attempt_phases(run_id=RUN, task_id=tid, attempt=attempt, timings={"checks_s": attempt + .25})
        result = VerificationCheckResult(id="unit", cmd="test", mode="must_pass", exit_code=attempt-1,
                                         passed=attempt == 1, duration_s=attempt + .25)
        db.record_check_runs(run_id=RUN, task_id=tid, attempt=attempt, checks=[result])
    with closing(sqlite3.connect(db.db_path)) as conn, pytest.raises(sqlite3.IntegrityError):
        conn.execute("INSERT INTO attempt_phases(run_id,task_id,attempt,created_at) VALUES(?,?,1,'now')", (RUN, tid))
    for getter in (db.get_attempt_phases, db.get_check_runs):
        assert {r["attempt"] for r in getter(tid)} == {1, 2}
        assert getter("another-task") == []
    (phase,) = db.get_attempt_phases(tid, 2)
    assert phase["checks_s"] == 2.25 and not any(phase[k] for k in SECONDS + HITS if k != "checks_s")
    (row,) = db.get_check_runs(tid, 2)
    assert [row[k] for k in ("run_id", "check_id", "mode", "exit_code", "passed", "duration_s", "cache_hit")] == [
        RUN, "unit", "must_pass", 1, 0, 2.25, 0]


def test_p01_ratchet_rejects_stale_and_explicit_downgrades(tmp_path):
    db, tid = task(tmp_path)
    assert db.get_effective_risk(tid) == "medium"

    def append(trigger, old, new):
        return db.append_risk_ratchet(run_id=RUN, task_id=tid, trigger_id=trigger, old_risk=old,
                                      new_risk=new, evidence_ref="artifact", detail="finding")

    assert append("T1", "medium", "high") is True
    append("T2", "high", "high")
    assert append("T3", "high", "critical") is True
    records = db.get_risk_ratchet(tid)
    assert [(r["trigger_id"], r["old_risk"], r["new_risk"]) for r in records] == [
        ("T1", "medium", "high"), ("T2", "high", "high"), ("T3", "high", "critical")]
    assert all((r["evidence_ref"], r["detail"]) == ("artifact", "finding") for r in records)
    for old, new in [("critical", "high"), ("low", "medium"), ("low", "high")]:
        with pytest.raises(ValueError):
            append("rejected", old, new)
    assert db.get_risk_ratchet(tid) == records and db.get_effective_risk(tid) == "critical"
    assert db.get_effective_risk("unrelated", default_risk="low") == "low"
    with pytest.raises(ValueError):
        db.append_risk_ratchet(run_id=RUN, task_id="fresh", trigger_id="T4", old_risk="high", new_risk="medium")


def test_p02_verifier_times_each_command(tmp_path, monkeypatch):
    from oh_bros.quality import verifier

    now = [100.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])

    def run(cmd, **kwargs):
        now[0] += {"pass": .123456, "fail": .987654, "backwards": -.25}[cmd]
        return int(cmd == "fail"), "", []

    monkeypatch.setattr(verifier, "run_trusted_check_command", run)
    result = verifier.verify_with_frozen_overlay(work_dir=tmp_path, project_root=tmp_path,
        checks=list(map(check, ["pass", "fail", "backwards"])), contract=ProjectContract())
    assert [(c.id, c.passed, c.duration_s) for c in result.checks] == [
        ("pass", True, .1235), ("fail", False, .9877), ("backwards", True, 0.0)]


def test_p02_adapter_usage():
    from oh_bros.adapters.base import NormalizedEvent

    empty = NormalizedEvent(kind="other")
    assert (empty.input_tokens, empty.output_tokens, empty.cost_usd) == (None, None, None)
    from oh_bros.adapters.codex import CodexAdapter
    from oh_bros.adapters.deepseek_harness import DeepSeekHarnessAdapter
    cases = [(CodexAdapter(), {"type": "turn.completed"}, ("input_tokens", "output_tokens"))]
    for event in [{"type": "status", "phase": "step_end"}, {"type": "final"}]:
        for keys in [("inputTokens", "outputTokens"), ("input_tokens", "output_tokens")]:
            cases.append((DeepSeekHarnessAdapter(), event, keys))
    for adapter, event, (i, o) in cases:
        parsed = adapter.parse_event_line(json.dumps({**event, "usage": {i: 123, o: 0}}))
        assert (parsed.input_tokens, parsed.output_tokens) == (123, 0)


@pytest.mark.parametrize("agent", ["codex", "deepseek-harness"])
def test_p02_runner_persists_phases_checks_and_usage(tmp_path, monkeypatch, agent):
    from oh_bros import runner
    from oh_bros.quality import verifier
    from test_windows_sandbox_policy import _RecordedWorker

    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".oh-bros.yaml").write_text('{"hydration":{"mode":"none"},"verification":{"baseline_required":false}}')
    db, tid = task(repo, TaskBrief(goal="Inspect module", access="write", write_scope=["app.py"],
                                   acceptance_criteria=[check()]), agent)
    report = "## Status\ndone\n\n## Summary\nChecked module."
    if agent == "codex":
        events = [{"type": "item.started", "item": {"type": "command_execution", "id": "call"}},
                  {"type": "turn.completed", "usage": {"input_tokens": 2, "output_tokens": 3}},
                  {"type": "item.completed", "item": {"type": "agent_message", "text": report}},
                  {"type": "turn.completed", "usage": {"input_tokens": 31, "output_tokens": 7}}]
    else:
        events = [{"type": "tool_start", "tool": "read", "callId": "call"},
                  {"type": "tool_end", "tool": "read", "callId": "call", "result": "ok"},
                  *[{"type": "status", "phase": "step_end", "usage": {"inputTokens": i, "outputTokens": o}}
                    for i, o in [(10, 2), (21, 5)]], {"type": "final", "text": report}]
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: _RecordedWorker(events))
    clock, offset = time.monotonic, [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock() + offset[0])

    def measured(fn, delay):
        @wraps(fn)
        def call(*a, **kw):
            offset[0] += delay
            return fn(*a, **kw)
        return call

    for name in ("prepare_isolated_workspace", "hydrate_workspace", "_run_stdout_reader"):
        monkeypatch.setattr(runner, name, measured(getattr(runner, name), 1.0))
    monkeypatch.setattr(verifier, "run_trusted_check_command", measured(lambda *a, **kw: (0, "ok", []), 1.0))
    result = runner.execute_task(tid, paths=resolve_paths())
    obs = result.observed
    assert result.state.value == "succeeded", obs.failure_detail
    assert (obs.input_tokens, obs.output_tokens, obs.tool_use_count) == (31, 7, 1)
    (phase,), (row,) = db.get_attempt_phases(tid, result.attempt), db.get_check_runs(tid, result.attempt)
    for k in SECONDS:
        v = obs.phase_timings[k]
        assert type(v) is float and math.isfinite(v) and 0 <= v == phase[k]
    assert all(phase[k] >= 1.0 for k in ("worktree_s", "hydrate_s", "ttft_s", "checks_s"))
    assert phase["total_s"] >= 4.0
    assert obs.phase_timings["total_s"] >= max(obs.phase_timings[k] for k in SECONDS)
    (observed_check,) = obs.checks
    assert observed_check.duration_s >= 1.0
    assert (row["check_id"], row["passed"], row["duration_s"]) == ("unit", 1, observed_check.duration_s)
    with closing(sqlite3.connect(db.db_path)) as conn:
        assert conn.execute("SELECT tool_use_count,input_tokens,output_tokens FROM telemetry "
                            "WHERE run_id=? AND task_id=? AND attempt=?", (RUN, tid, result.attempt)).fetchall() == [
                                (1, 31, 7)]


def session(root, access, **kwargs):
    from oh_bros.execution.acp_bridge import ACPClientSession

    return ACPClientSession(binary="fixture", work_dir=root, attempt_dir=root, env={}, access=access,
        sandbox_mode="native", disable_shell_tools=False, watchdog=Mock(), tracker=Mock(),
        events_file=root / "wire.jsonl", stderr_file=root / "stderr", append_logs=False,
        lease_lost=threading.Event(), **kwargs)


def test_p03_permission_enforcing_mode_and_read_only_policy(tmp_path):
    from oh_bros.execution.acp_bridge import evaluate_acp_permission

    for access in (AccessMode.WRITE, AccessMode.READ_ONLY):
        steps = session(tmp_path, access)._desired_config_steps(model=None, effort=None)
        assert [values for key, values in steps if key == "mode"] == [["default"]]
    for name, kind in [("WriteFile", "edit"), ("EditFile", "edit"), ("Shell", "execute"),
                       ("ExitPlanMode", "switch_mode"), ("Delete", "delete")]:
        assert not evaluate_acp_permission({"name": name, "kind": kind, "rawInput": {"path": "app.py"}},
            access=AccessMode.READ_ONLY, work_dir=tmp_path, attempt_dir=tmp_path,
            sandbox_mode="worktree_unconfined", disable_shell_tools=False)


def test_p03_strict_negotiation_stops_before_prompt(tmp_path, monkeypatch):
    from oh_bros.execution import acp_bridge as acp

    signatures = [inspect.signature(f).parameters for f in (acp.ACPClientSession, acp.ACPClientSession.run_turn)]
    assert any("strict_config" in params and params["strict_config"].default is True for params in signatures)
    mp = Mock()
    mp.poll.return_value = 0
    monkeypatch.setattr(acp, "spawn_managed_process", lambda *a, **kw: mp)
    for key in ("model", "thinking", "mode"):
        for failure in ("unavailable", "unconfirmed"):
            client = session(tmp_path, AccessMode.READ_ONLY)
            requested = {"model": "model-A", "thinking": "high", "mode": "default"}
            options = [{"id": k, "currentValue": "other", "options": [{"value": v}, {"value": "other"}]}
                       for k, v in requested.items()]
            bad = next(o for o in options if o["id"] == key)
            if failure == "unavailable":
                bad["options"] = [{"value": "other"}]
            calls = []

            def rpc(method, params, **kwargs):
                calls.append(method)
                if method == "session/set_config_option":
                    opt = next(o for o in options if o["id"] == params["configId"])
                    if opt is not bad or failure != "unconfirmed":
                        opt["currentValue"] = params["value"]
                return {"result": {"sessionId": "s", "configOptions": options}}, "ok"

            monkeypatch.setattr(client, "_call_rpc", rpc)
            for name in ("_stdin_writer", "_stdout_reader", "_stderr_reader"):
                monkeypatch.setattr(client, name, lambda: None)
            client._watchdog.check.return_value = (False, "")
            send = Mock(return_value=False)
            monkeypatch.setattr(client, "_send_packet", send)
            result = client.run_turn(prompt_text="inspect", model="model-A", effort="high", resume_session_id=None)
            assert "session/new" in calls and not send.called, (key, failure)
            diagnostic = result.fallback_reason or " ".join(result.event_errors)
            assert re.search("thinking|effort" if key == "thinking" else key, diagnostic, re.I), diagnostic
            assert result.fallback_to_cli or result.exit_code != 0


def test_p04_worker_prompt_constrains_reads_and_globs_to_cwd(tmp_path):
    from oh_bros.quality.report_parser import render_worker_prompt

    for access in (AccessMode.READ_ONLY, AccessMode.WRITE):
        prompt = render_worker_prompt(TaskBrief(goal="Inspect module", access=access),
                                     task_id="t-1", attempt=1, workspace_dir=str(tmp_path)).lower()
        assert str(tmp_path).lower() in prompt
        assert re.search(r"\bcwd\b|current working directory", prompt)
        assert "relative path" in prompt
        boundary = next((p for p in re.split(r"\n\s*\n", prompt) if ".oh-bros-wt/pool" in p), "")
        assert "sibling" in boundary and "worktree" in boundary
        assert re.search(r"never|do not|must not|forbid|prohibit", boundary)
        assert all(word in boundary for word in ("glob", "read", "inspect"))


def test_p05_direct_edits_of_each_core_format_require_review(tmp_path):
    from oh_bros import hooks_cmd as hooks

    for i, name in enumerate(CORE):
        payload = {
            "workspaceRoot": str(tmp_path),
            "conversationId": f"format{i}",
            "lastUserInput": "/bros-orchestrate guardrail test",
        }
        for rel in ("app.py", name):
            hooks.handle_post_tool({**payload, "toolCall": {"name": "edit_file", "args": {"Path": rel}}})
        assert hooks.handle_stop(payload)["decision"] == "continue", name


def test_p05_stop_discovers_tracked_and_untracked_shell_writes(tmp_path, monkeypatch):
    from oh_bros import hooks_cmd as hooks

    repo = tmp_path / "repo"
    init_repo(repo, ["tracked.sql"])
    payload = {
        "workspaceRoot": str(repo),
        "conversationId": "shellwrites",
        "lastUserInput": "/bros-orchestrate guardrail test",
    }
    hooks.handle_post_tool({**payload, "toolCall": {"name": "run_command", "args": {"command": "fixture"}}})
    state = resolve_paths().data_dir / "hook_sessions" / "shellwrites.json"
    assert json.loads(state.read_text(encoding="utf-8"))["core_files"] == []
    assert hooks.handle_stop(payload)["decision"] == "allow"
    (repo / "tracked.sql").write_bytes(b"changed\n")
    (repo / "release notes.yaml").write_bytes(b"new\n")
    run = subprocess.run
    timeouts = []

    def traced(argv, *args, **kwargs):
        if isinstance(argv, (list, tuple)) and any(x in argv for x in ("status", "diff")):
            timeouts.append(kwargs.get("timeout"))
        return run(argv, *args, **kwargs)

    monkeypatch.setattr(subprocess, "run", traced)
    assert hooks.handle_stop(payload)["decision"] == "continue"
    assert timeouts and all(t is not None and 0 < t <= hooks._STOP_GIT_TIMEOUT_S for t in timeouts)


def test_p06_cache_key_binds_effective_inputs(tmp_path, monkeypatch):
    from oh_bros.quality.baseline import BASELINE_CACHE_VERSION, baseline_cache_key

    ac = check()
    contract = ProjectContract(verification={"env_allowlist": ["A", "B"]})
    secret = "fixture-private-value"
    env = {"A": secret, "B": "2", "IGNORED": "no"}

    def key(**kwargs):
        return baseline_cache_key(kwargs.pop("ac", ac), contract, project_root=tmp_path,
                                  effective_env=kwargs.pop("env", env), **kwargs)

    assert BASELINE_CACHE_VERSION != "v2"
    assert baseline_cache_key(ac, contract) == baseline_cache_key(ac, contract)
    original = key()
    assert secret not in original and key(env={**env, "A": "changed"}) != original
    assert key(env={**env, "IGNORED": "changed"}) == original
    contract.verification.env_allowlist.reverse()
    assert key() == original
    contract.verification.env_allowlist.remove("A")
    assert key() != original
    contract.verification.env_allowlist.append("A")
    assert key(ac=ac.model_copy(update={"check": "  unit  "})) == original
    for field, value in [("check", "different"), ("mode", "expect_red")]:
        assert key(ac=ac.model_copy(update={field: value})) != original
    assert len({original, key(frozen_digest="freeze1"), key(frozen_digest="freeze2")}) == 3
    for name in ("uv.lock", "pyproject.toml", "package-lock.json", "Cargo.lock", "go.sum"):
        path = tmp_path / name
        path.write_bytes(b"first")
        first = key()
        path.write_bytes(b"other")
        assert len({original, first, key()}) == 3, name
        path.unlink()
    with monkeypatch.context() as patch:
        patch.setattr(sys, "platform", "other-platform")
        assert key() != original
    version = namedtuple("Version", "major minor micro releaselevel serial")(*sys.version_info)
    with monkeypatch.context() as patch:
        patch.setattr(sys, "version_info", version._replace(minor=version.minor + 1))
        assert key() != original


def test_p07_workspace_reads_one_batched_content_diff(tmp_path, monkeypatch):
    from oh_bros.quality import blind_review as review

    repo = tmp_path / "repo"
    names = [f"src/file {i}.py" for i in range(25)]
    init_repo(repo, [*names, "hidden.txt"])
    for i, name in enumerate([*names, "hidden.txt"]):
        (repo / name).write_text(f"updated-{i}!\n", encoding="utf-8")
    real = review._run_git
    calls = []

    def observe(root, args, **kwargs):
        if "diff" in args and not {"--name-status", "--name-only", "--stat", "--numstat"}.intersection(args):
            calls.append(args)
        return real(root, args, **kwargs)

    monkeypatch.setattr(review, "_run_git", observe)
    diff, files = review._workspace_diff_git(repo, ["src/**"], "HEAD")
    assert files == set(names)
    assert all(f"+updated-{i}!" in diff for i in range(25)) and "+updated-25!" not in diff
    assert len(calls) == 1, calls


def pack(tmp_path, names, patch):
    from oh_bros.quality.blind_review import build_blind_review_pack

    db, tid = task(tmp_path)
    path = tmp_path / "fixture.patch"
    path.write_text(patch, encoding="utf-8")
    result = {"observed": {"diff_files": names, "diff_artifact_ref": str(path)}}
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(result), tid))
    built = build_blind_review_pack(RUN, target=tid, ledger=db, paths=resolve_paths())
    return built.pack_path.read_text(encoding="utf-8")


def test_p07_no_unlabelled_or_mismatched_patch_leak(tmp_path):
    for patch in ["+PRIVATE_MARKER\n", "diff --git a/else.py b/else.py\n+++ b/else.py\n+PRIVATE_MARKER\n"]:
        assert "PRIVATE_MARKER" not in pack(tmp_path, ["src/app.py"], patch)


def test_p07_risk_order_precedes_truncation(tmp_path, monkeypatch):
    from oh_bros.quality import blind_review as review

    groups = [["src/hooks_cmd.py", "src/sandbox.py", "src/security.py", "src/auth.py", "src/policy.py",
               "src/router.py", "src/integrator.py", "src/verifier.py", "src/ledger.py", "migrations/v6.sql",
               "src/contracts.py", ".oh-bros.yaml", "pyproject.toml", "uv.lock", "Cargo.lock"],
              ["src/main.py", "lib/z.py"], ["tests/test_a.py", "__tests__/other.js"], ["assets/img.txt", "docs/z.md"]]
    order = [name for group in groups for name in sorted(group)]
    sections = {name: f"diff --git a/{name} b/{name}\n--- a/{name}\n+++ b/{name}\n@@ -0,0 +1 @@\n+line\n"
                for name in order}
    reverse_patch = "".join(sections[name] for name in reversed(order))
    for budget in (len(reverse_patch) + 1, sum(len(sections[n]) for n in order[:-2])):
        monkeypatch.setattr(review, "_MAX_DIFF_CHARS", budget)
        text = pack(tmp_path, order, reverse_patch)
        assert re.findall(r"(?m)^diff --git a/(\S+) b/", text) == (order if budget > len(reverse_patch) else order[:-2])


def test_p08_ready_requires_a_list_of_string_ids():
    from oh_bros.mcp_server import _compute_ready_tasks

    rows = [{"task_id": "1", "state": "accepted", "access": "read_only"}]
    inputs = {"free": "[]", "after": '["1"]', "bad": "[", "empty": "", "object": "{}", "null": "null",
              "string": '"1"', "number": "[1]", "mixed": '["1",1]', "unknown": '["other"]'}
    rows.extend(dict(task_id=key, state="prepared", depends_on_json=value) for key, value in inputs.items())
    assert set(_compute_ready_tasks(rows)) == {"free", "after"}


def test_p08_prepare_discovery_ttl_and_invalidation(tmp_path, monkeypatch):
    from oh_bros import mcp_server as server
    from oh_bros.contracts import AgentRecord, ModelOption

    agent = AgentRecord(agent_id="reader", display_name="Reader", vendor="example", family="example",
        selected_binary=sys.executable, health="L3", capabilities=["code_read"],
        model_options=[ModelOption(slug="reader-high", family="example", tier="flagship",
                                   credential="verified", efforts=["high", "xhigh"])])
    scans = []

    def discover(self, *, mode, **kwargs):
        scans.append(mode)
        return [agent]

    monkeypatch.setattr(server.DiscoveryEngine, "discover", discover)
    clock, offset = time.monotonic, [0]
    monkeypatch.setattr(time, "monotonic", lambda: clock() + offset[0])
    if getattr(server, "monotonic", None) is clock:
        monkeypatch.setattr(server, "monotonic", time.monotonic)
    repo = tmp_path / "repo"
    repo.mkdir()

    def prepare(i):
        receipt = json.loads(server.oh_bros_prepare(RUN, str(i), str(repo), "Inspect", role="explore", risk="low",
                                                    access="read_only", agent="reader", tier="flagship"))
        assert receipt["ok"], receipt
        return receipt

    first = prepare(1)
    offset[0] = 15
    prepare(2)
    assert scans == ["quick"]
    offset[0] = 31
    prepare(3)
    assert scans == ["quick", "quick"]
    for i, invalidate in enumerate((lambda: server.oh_bros_discover(refresh=True),
                                    lambda: server.oh_bros_discover(reset_breaker="reader"),
                                    lambda: server.oh_bros_decide(RUN, first["task_id"], first["revision"], "cancel"))):
        response = json.loads(invalidate())
        assert response.get("ok", True), response
        before = len(scans)
        prepare(4 + i)
        assert scans[before:] == ["quick"]
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "another-ledger"))
    before = len(scans)
    prepare(10)
    assert scans[before:] == ["quick"]


def bench(suite, tmp_path, capsys):
    __import__("oh_bros.bench")
    from oh_bros.cli import main
    if suite == "speed":
        rc = main(["bench", "--suite", suite, "--json"])
        return rc, json.loads(capsys.readouterr().out)
    dest = tmp_path / f"{suite}.json"
    rc = main(["bench", "--suite", suite, "--json", "--output", str(dest)])
    report = json.loads(dest.read_text(encoding="utf-8"))
    capsys.readouterr()
    return rc, report


def objects(tree):
    if isinstance(tree, dict):
        yield tree
        tree = list(tree.values())
    if isinstance(tree, list):
        for child in tree:
            yield from objects(child)


def test_p09_speed_reports_percentiles_for_the_three_workloads(tmp_path, capsys):
    rc, result = bench("speed", tmp_path, capsys)
    assert rc == 0
    timings = [v for v in objects(result) if {"p50_ms", "p95_ms"} <= v.keys()]
    assert len(timings) >= 3
    for v in timings:
        assert 0 <= v["p50_ms"] <= v["p95_ms"] and math.isfinite(v["p95_ms"])
    description = json.dumps(result).lower()
    assert all(word in description for word in ("prepare", "diff", "baseline"))


def test_p09_telemetry_detects_regressed_persisted_timings(tmp_path, capsys, monkeypatch):
    rc, _ = bench("telemetry", tmp_path, capsys)
    assert rc == 0
    init = Ledger._init_db

    def corrupt(self):
        init(self)
        with closing(sqlite3.connect(self.db_path)) as conn, conn:
            conn.execute("CREATE TRIGGER IF NOT EXISTS bad_timing AFTER INSERT ON check_runs BEGIN "
                         "UPDATE check_runs SET duration_s=999999 WHERE id=NEW.id; END")

    monkeypatch.setattr(Ledger, "_init_db", corrupt)
    for suite in ("telemetry", "all"):
        rc, _ = bench(suite, tmp_path, capsys)
        assert rc != 0, "elapsed check time cannot exceed the wall clock by days"


def test_p09_quality_corpus_evidence(tmp_path, capsys, monkeypatch):
    from oh_bros import hooks_cmd

    rc, result = bench("quality", tmp_path, capsys)
    assert rc == 0
    text = json.dumps(result).lower()
    for pattern in (r"api", r"concurren|lock|race", r"security|shell", r"error|exception",
                    r"weaken|tamper", r"hook", r"secret|scope", r"baseline|env.drift"):
        assert re.search(pattern, text), pattern
    rows = list(objects(result))
    sizes = [v for row in rows for k, v in row.items() if type(v) is int and re.search("total|fixture|corpus|cases", k)]
    verdicts = [v for row in rows for k, v in row.items() if k in ("caught", "detected") and type(v) is bool]
    counts = [v for row in rows for k, v in row.items() if k in ("caught", "detected") and type(v) is int]
    rates = [v for row in rows for k, v in row.items() if "catch_rate" in k]
    size = max([len(verdicts), *sizes])
    assert size >= 30 and all(verdicts)
    assert all(v in (1, 100, "100%") for v in rates)
    assert len(verdicts) == size or size in counts or rates, "missing evidence of 100% catch rate"
    monkeypatch.setattr(hooks_cmd, "_has_fresh_passing_external_review", lambda *a, **kw: True)
    assert bench("quality", tmp_path, capsys)[0] != 0, "disabled Stop gate must miss the shell-write fixtures"


def test_p09_meta_exercises_passing_and_failing_controls(tmp_path, capsys):
    rc, report = bench("meta", tmp_path, capsys)
    assert rc == 0
    controls = {}
    for obj in objects(report):
        for key, value in obj.items():
            if type(value) is int and re.search(r"code|return|exit|rc|good|regress", key, re.I):
                controls[" ".join([key, *(v for v in obj.values() if isinstance(v, str))])] = value
            elif isinstance(value, dict):
                for field, code in value.items():
                    if re.search(r"code|return|exit|rc", field, re.I) and type(code) is int:
                        controls[key + " " + field] = code
    assert any(re.search(r"good|healthy|base|control|pass", k, re.I) and v == 0 for k, v in controls.items()), report
    assert any(re.search(r"regress|bad|broken|fail", k, re.I) and v != 0 for k, v in controls.items()), report
