"""Oh-Bros MCP App: dashboard resource, entrypoint + 8 app-only tools (wire contract and backend service)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time
from importlib import resources
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from oh_bros import __version__, mcp_server
from oh_bros.adapters.base import NormalizedEvent
from oh_bros.contracts import (
    AccessMode, AgentRecord, AuthState, BreakerState, CircuitBreakerRecord, CredentialStatus, ExecutorKind,
    FailureKind, HealthLevel, ModelOption, ModelTier, ModeProbeResult, TaskBrief,
)
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import app_tools
from oh_bros.ui import service as svc
from oh_bros.ui.live_state import LiveActivityTracker

CORE_TOOLS = {"oh_bros_discover", "oh_bros_prepare", "oh_bros_prepare_dag", "oh_bros_status", "oh_bros_decide",
              "oh_bros_artifact", "oh_bros_report_submit", "oh_bros_native_ack", "oh_bros_queue"}
ROLES = {"explore", "design", "implement", "verify_review", "verify_ui"}


def _record(agent_id: str, family: str, options: list[tuple[str, str]], *, native: bool = False,
            caps: tuple[str, ...] = ("code_read", "code_write")) -> AgentRecord:
    vendor, channel = ("google", "google:default") if native else ("openai", "openai:default")
    return AgentRecord(
        agent_id=agent_id, adapter=None if native else agent_id, display_name=agent_id, vendor=vendor, family=family,
        executor=ExecutorKind.NATIVE if native else ExecutorKind.CLI, provider_channel=channel,
        selected_binary="native" if native else sys.executable, version="host-builtin" if native else "1.0",
        capabilities=list(caps), auth_state=AuthState.VERIFIED, health=HealthLevel.L3, default_model=options[0][0],
        efforts=["high"], mode_probes={} if native else {"write": ModeProbeResult(mode="write", passed=True)},
        model_options=[ModelOption(slug=slug, provider=vendor, provider_channel=channel, family=family,
                                   tier=ModelTier(tier), credential=CredentialStatus.VERIFIED, efforts=["high"])
                       for slug, tier in options],
    )


def _roster() -> list[AgentRecord]:
    return [
        _record("codex", "openai", [("gpt-pro", "flagship"), ("gpt-chat-preview", "workhorse"), ("gpt-mini", "fast")]),
        _record("native:research", "google", [("host-default", "workhorse")], native=True, caps=("code_read", "web")),
        _record("native:browser", "google", [("host-default", "workhorse")], native=True, caps=("browser", "ui_verify")),
        _record("native:self", "google", [("host-default", "flagship")], native=True,
                caps=("code_read", "code_write", "shell")),
    ]


@pytest.fixture
def env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    for var, sub in {"OH_BROS_DATA_DIR": "data", "OH_BROS_CONFIG_DIR": "config", "OH_BROS_CACHE_DIR": "cache",
                     "OH_BROS_WORKTREE_ROOT": "wt"}.items():
        monkeypatch.setenv(var, str(tmp_path / sub))
    for var in ("OH_BROS_DEPTH", "OH_BROS_UI_HTML"):
        monkeypatch.delenv(var, raising=False)
    calls: list[tuple[str, str | None]] = []

    def discover(self, *, mode="quick", reset_breaker=None, **_):
        calls.append((mode, reset_breaker))
        if reset_breaker:
            self.breakers.reset(reset_breaker)
        return _roster()

    monkeypatch.setattr(DiscoveryEngine, "discover", discover)
    svc._JOBS.clear()
    paths = resolve_paths()
    ensure_dirs(paths)
    project = tmp_path / "project"
    project.mkdir()
    return SimpleNamespace(paths=paths, ledger=Ledger(paths.db_path), calls=calls, tmp=tmp_path, project=project)


def call(name: str, **kwargs) -> dict:
    result = getattr(app_tools, name)(**kwargs)
    assert isinstance(result.structured_content, dict), name
    return result.structured_content


def _prepare_row(env, request: str, *, agent: str = "codex", family: str = "openai", access: str = "read_only",
             scope: list[str] | None = None, run_id: str = "run-a") -> dict:
    row, _ = env.ledger.prepare_task(
        run_id=run_id, request_id=request, project_root=str(env.project),
        brief=TaskBrief(goal=f"goal {request}", access=AccessMode(access), write_scope=scope or []),
        agent_id=agent, family=family, model="gpt-pro", effort="high", provider_channel="openai:default",
        tier="flagship",
    )
    return row


def _prepare(env, request: str, **kwargs) -> str:
    return _prepare_row(env, request, **kwargs)["task_id"]


def _set_result(env, task_id: str, state: str, result: dict) -> None:
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state = ?, result_json = ?, revision = revision + 1 WHERE task_id = ?",
                     (state, json.dumps(result), task_id))


def _tracker(env, task_id: str, attempt: int = 1) -> LiveActivityTracker:
    return LiveActivityTracker(env.paths.runs_dir / "run-a" / "tasks" / task_id / f"a{attempt}", run_id="run-a",
                               task_id=task_id, attempt=attempt, agent_id="codex", family="openai")


# ─────────────────────────────────────────────────────────────────────────────


async def test_mcp_wire_contract(env, monkeypatch):
    tools = {tool.name: tool for tool in await mcp_server.mcp.list_tools()}
    app_only = {name for name, tool in tools.items() if (tool.meta or {}).get("ui", {}).get("visibility") == ["app"]}
    assert app_only == set(app_tools.UI_TOOL_NAMES)
    action_schema = tools["oh_bros_ui_run_action"].input_schema
    for key in ("expected_state_id", "expected_spec_digest"):
        assert key in action_schema["properties"] and key not in action_schema["required"]
    assert set(tools) - app_only == CORE_TOOLS | {"oh_bros_dashboard"}  # model-visible surface
    assert all(tools[name].meta == {"ui": {"visibility": ["app"]}} for name in app_only)
    dashboard = tools["oh_bros_dashboard"]
    assert dashboard.title == "Oh-Bros" and dashboard.meta == app_tools.DASHBOARD_META
    wire = dashboard.model_dump(by_alias=True, exclude_none=True)
    assert wire["_meta"]["ui"]["resourceUri"] == "ui://oh-bros/dashboard.html"
    entrypoints = wire["_meta"]["com.google.antigravity/ui"]["entrypoints"]
    assert [(e["type"], e["title"]) for e in entrypoints] == [("aux_pane", "Oh-Bros"), ("global", "Oh-Bros")]
    assert not dashboard.input_schema.get("required")

    [resource] = [r for r in await mcp_server.mcp.list_resources() if str(r.uri) == app_tools.APP_URI]
    assert resource.mime_type == "text/html;profile=mcp-app" and resource.meta == {"ui": {"prefersBorder": False}}
    default_html = list(await mcp_server.mcp.read_resource(app_tools.APP_URI))[0]
    bundled = resources.files("oh_bros") / "assets" / "ui" / "dashboard.html"
    expected = bundled.read_text(encoding="utf-8") if bundled.is_file() else svc.FALLBACK_HTML
    assert default_html.content == expected and default_html.mime_type == "text/html;profile=mcp-app"
    override = env.tmp / "dev.html"
    override.write_text("<html>dev build</html>", encoding="utf-8")
    monkeypatch.setenv("OH_BROS_UI_HTML", str(override))
    assert list(await mcp_server.mcp.read_resource(app_tools.APP_URI))[0].content == "<html>dev build</html>"
    monkeypatch.setenv("OH_BROS_UI_HTML", str(env.tmp))  # a directory is not a regular file -> next source
    assert svc.load_dashboard_html() == expected

    arguments = {
        "oh_bros_dashboard": {},
        "oh_bros_ui_snapshot": {},
        "oh_bros_ui_queue_snapshot": {},
        "oh_bros_ui_queue_mutate": {"action": "hold", "item_id": "missing", "expected_revision": 0},
        "oh_bros_ui_task_detail": {"run_id": "missing", "task_id": "t-x"},
        "oh_bros_ui_task_decide": {"run_id": "missing", "task_id": "t-x", "revision": 1, "decision": "accept"},
        "oh_bros_ui_run_action": {"action": "apply_preview", "run_id": "missing"},
        "oh_bros_ui_agent_action": {"action": "poll_job", "job_id": "nope"},
        "oh_bros_ui_config_get": {},
        "oh_bros_ui_config_preview": {},
        "oh_bros_ui_config_save": {"target": "nope"},
    }
    for name, args in arguments.items():
        result = await mcp_server.mcp.call_tool(name, args)
        assert isinstance(result.structured_content, dict) and "ok" in result.structured_content, name
        if name == "oh_bros_ui_snapshot":
            compact = json.loads(result.content[0].text)
            assert compact == {
                "ok": True, "compact": True, "run_id": None,
                "counts": result.structured_content["summary_counts"],
                "runs_count": len(result.structured_content["runs"]),
            }
            assert len(result.content[0].text.encode("utf-8")) <= 2048
        elif name == "oh_bros_ui_queue_snapshot":
            assert json.loads(result.content[0].text) == {"ok": True, "count": len(result.structured_content["items"])}
        elif name != "oh_bros_dashboard":
            assert json.loads(result.content[0].text) == result.structured_content, name
    opened = await mcp_server.mcp.call_tool("oh_bros_dashboard", {})
    assert opened.structured_content["ok"] and opened.structured_content["initial_tab"] == "monitor"
    assert opened.content[0].text.startswith("Oh-Bros v") and len(opened.content[0].text) < 600
    assert len(json.dumps(opened.structured_content).encode()) <= svc.SNAPSHOT_MAX_BYTES


def test_snapshot_workers_queue_blocked_tiers_and_telemetry(env):
    p = env.paths
    (p.config_dir / "preferences.yaml").write_text(
        "routing:\n  min_tier: workhorse\n  denied_models: ['*-preview']\nconcurrency:\n  max_global: 3\n",
        encoding="utf-8")
    t_run = _prepare(env, "w", access="write", scope=["a.py"])
    t_queue = _prepare(env, "q")
    t_native = _prepare(env, "n", agent="native:research", family="google")
    t_done = _prepare(env, "d")
    env.ledger.claim_task_attempt(task_id=t_run, account_key="openai:default", pid=os.getpid())
    env.ledger.enqueue_task_wait(task_id=t_queue, bucket_key="openai:default", pid=os.getpid())
    _tracker(env, t_run).set_phase("hydrating", "Hydrating workspace", sandbox_mode="native")
    _set_result(env, t_done, "succeeded", {"attempt": 0, "claimed": {"findings": [{"severity": "low"}]}, "observed": {
        "duration_s": 4.5, "diff_files": ["a.py"], "untracked_files": ["b.py"], "reverted_violations": ["c.py"],
        "test_tampering_detected": True,
        "checks": [{"id": "AC1", "cmd": "pytest", "exit_code": 0, "passed": True},
                   {"id": "AC2", "cmd": "ruff", "exit_code": 1, "passed": False}]}})
    with env.ledger._tx() as conn:
        for agent, ok in (("codex", 1), ("codex", 0)):
            conn.execute("INSERT INTO telemetry(agent_id, family, role, attempt, succeeded, duration_s, created_at) "
                         "VALUES (?, 'openai', 'implement', 1, ?, 2.0, '')", (agent, ok))
    (p.default_worktree_root / f"run-a-{t_run}-a1").mkdir(parents=True)
    stale = p.default_worktree_root / "old-t-dead-a1"
    stale.mkdir()
    (stale / "blob.bin").write_bytes(b"x" * 60000)

    snap = call("oh_bros_ui_snapshot")
    assert snap["ok"] and snap["version"] == __version__ and snap["initial_tab"] == "monitor"
    assert snap["paths"]["worktree_root"] == str(p.default_worktree_root)
    assert snap["summary_counts"] == {
        "running": 1, "queued": 1, "needs_decision": 0,
        "cli_running": 2, "native_dispatched": 0, "prepared_pending": 1, "native_active": 1,
        "failed": 0, "open_breakers": 0,
    }
    assert snap["concurrency"] == {"max_global": 3, "max_per_account": 2, "per_channel": {}, "active_slots": 1,
                                   "queued_count": 1}
    assert snap["policy"]["compact"]["min_tier"] == "workhorse" and snap["policy"]["error"] is None
    workers = {w["task_id"]: w for w in snap["active_workers"]}
    assert set(workers) == {t_run, t_queue, t_native}
    running = workers[t_run]
    assert running["lease"]["pid"] == os.getpid() and running["lease"]["slot_id"] == f"lease-{t_run}-1"
    assert running["live_state"]["phase"] == "hydrating" and running["sandbox_mode"] == "native"
    assert running["write_scope"] == ["a.py"] and running["project_root"] == str(env.project)
    assert workers[t_queue]["queue_position"] == 1 and workers[t_queue]["lease"] is None
    assert workers[t_queue]["live_state"] is None
    assert workers[t_native]["is_native"] and workers[t_native]["state"] == "prepared"

    selected = snap["selected_run"]
    assert selected["run"]["run_id"] == "run-a" and selected["run"]["task_counts"]["total"] == 4
    assert [r["run_id"] for r in snap["runs"]] == ["run-a"] and not selected["can_apply"]
    tasks = {t["task_id"]: t for t in selected["tasks"]}
    assert tasks[t_run]["allowed_actions"] == ["cancel"] and tasks[t_run]["scope_leases"] == ["a.py"]
    assert tasks[t_native]["allowed_actions"] == ["cancel", "reroute"]
    done = tasks[t_done]
    assert done["allowed_actions"] == ["accept", "continue", "reroute", "cancel"]
    assert (done["files_count"], done["checks_passed"], done["checks_total"], done["findings_count"],
            done["reverted_count"], done["test_tampering"], done["duration_s"]) == (2, 1, 2, 1, 1, True, 4.5)

    agents = {a["agent_id"]: a for a in snap["agents"]}
    codex = {t["tier"]: t for t in agents["codex"]["tiers"]}
    assert [codex[t]["blocked"] for t in ("flagship", "workhorse", "fast")] == [False, False, True]
    assert codex["workhorse"]["models"][0] == {"slug": "gpt-chat-preview", "channel": "openai:default",
                                               "family": "openai", "credential": "verified",
                                               "tier_src": "inferred", "denied": True}
    assert not any(t["blocked"] for t in agents["native:research"]["tiers"])  # exempt_specialized
    assert {t["tier"]: t["blocked"] for t in agents["native:self"]["tiers"]}["fast"] is True
    assert agents["codex"]["probes"]["write"]["status"] == "ok" and agents["codex"]["disabled"] is False
    assert snap["telemetry"]["totals"]["count"] == 2 and snap["telemetry"]["by_agent"][0]["agent_id"] == "codex"
    worktrees = snap["telemetry"]["worktrees"]
    assert (worktrees["count"], worktrees["cleanable_count"]) == (2, 1) and worktrees["approx_mb"] > 0

    elsewhere = env.tmp / "elsewhere"
    elsewhere.mkdir()
    filtered = call("oh_bros_ui_snapshot", project_root=str(elsewhere))
    assert filtered["runs"] == [] and filtered["selected_run"] is None
    assert not call("oh_bros_ui_snapshot", run_id="../evil")["ok"]
    assert "not found" in call("oh_bros_ui_snapshot", run_id="ghost")["error"]
    opened = app_tools.oh_bros_dashboard(tab="agents")
    assert opened.structured_content["initial_tab"] == "agents"
    assert "1 running, 1 queued" in opened.content[0].text and not opened.content[0].text.startswith("{")


def test_task_detail_incremental_pagination_and_sensitive_refs(env):
    (env.project / "a.py").write_text("x = 1\n", encoding="utf-8")
    tid = _prepare(env, "w", access="write", scope=["a.py"])
    env.ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    tracker = _tracker(env, tid)
    tracker.set_phase("running", "Thinking")
    for i in range(3):
        tracker.record_event(NormalizedEvent("message", text=f"m{i}"))
    first = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid)
    assert [e["seq"] for e in first["events"]] == [1, 2, 3, 4] and first["last_seq"] == 4
    assert first["live_state"]["phase"] == "running" and first["diff"] is None and first["report"] is None
    tracker.record_event(NormalizedEvent("message", text="late"))
    newer = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, since_seq=4)
    assert [e["summary"] for e in newer["events"]] == ["late"] and newer["last_seq"] == 5
    idle = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, since_seq=5)
    assert idle["events"] == [] and idle["last_seq"] == 5
    assert call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, since_seq=999)["events"][0]["seq"] == 1

    adir = env.paths.runs_dir / "run-a" / "tasks" / tid / "a1"
    diff_text = "".join(f"+行{i} äöü\n" for i in range(300))
    (adir / "diff.patch").write_bytes(diff_text.encode("utf-8"))
    (adir / "report.md").write_bytes(b"## Status\ndone")
    _set_result(env, tid, "succeeded", {"attempt": 1, "observed": {
        "diff_artifact_ref": str(adir / "diff.patch"), "report_artifact_ref": str(adir / "report.md"),
        "diff_files": ["a.py", "../escape.txt"], "reverted_violations": ["b.py"],
        "checks": [{"id": "AC1", "cmd": "pytest", "exit_code": 0, "passed": True, "excerpt": "ok"}]},
        "claimed": {"findings": [{"severity": "high", "kind": "bug", "location": "a.py:1", "detail": "boom"}],
                    "open_questions": ["q?"]}})
    pages, offset = [], 0
    while True:
        page = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, include_diff=True, diff_offset=offset,
                    diff_limit=1000)["diff"]
        assert page["total_bytes"] == len(diff_text.encode("utf-8")) and page["offset"] == offset
        pages.append(page["text"])
        if not page["has_more"]:
            break
        offset = page["next_offset"]
    assert len(pages) > 3 and "".join(pages) == diff_text  # pages never split a UTF-8 character

    full = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, include_report=True)
    assert full["report"]["text"] == "## Status\ndone" and not full["report"]["has_more"]
    assert full["checks"] == [{"id": "AC1", "command": "pytest", "passed": True, "exit_code": 0, "excerpt": "ok"}]
    assert full["findings"] == [{"severity": "high", "category": "bug", "location": "a.py:1", "message": "boom"}]
    assert full["open_questions"] == ["q?"] and full["reverted_files"] == ["b.py"]
    files = {f["path"]: f for f in full["files"]}
    assert files["a.py"] == {"path": "a.py", "file_uri": (env.project / "a.py").resolve().as_uri(), "exists": True}
    assert files["../escape.txt"]["file_uri"] is None and full["task"]["allowed_actions"][0] == "accept"

    (adir / "dsh_overlay.yml").write_text("token: x", encoding="utf-8")
    (env.paths.runs_dir / "leak.sqlite").write_bytes(b"SQLite")
    for ref in (adir / "dsh_overlay.yml", env.paths.runs_dir / "leak.sqlite", env.paths.db_path, adir / ".env"):
        _set_result(env, tid, "succeeded", {"attempt": 1, "claimed": {},
                                            "observed": {"report_artifact_ref": str(ref), "diff_artifact_ref": str(ref)}})
        denied = call("oh_bros_ui_task_detail", run_id="run-a", task_id=tid, include_diff=True, include_report=True)
        for page in (denied["diff"], denied["report"]):
            assert page["error"].startswith("Access denied") and page["text"] == "", ref
    assert not call("oh_bros_ui_task_detail", run_id="../x", task_id=tid)["ok"]
    assert "not found" in call("oh_bros_ui_task_detail", run_id="run-a", task_id="t-missing")["error"]


def test_task_decide_cas_accept_and_cancel(env):
    prepared = _prepare_row(env, "n", agent="native:research", family="google")
    tid = prepared["task_id"]
    submitted = json.loads(mcp_server.oh_bros_report_submit(run_id="run-a", task_id=tid, lease_token=prepared["lease_token"],
                                                            raw_report="## Status\ndone\n## Summary\nok"))
    assert submitted["ok"] and submitted["state"] == "succeeded"
    stale = call("oh_bros_ui_task_decide", run_id="run-a", task_id=tid, revision=submitted["revision"] - 1,
                 decision="accept")
    assert not stale["ok"] and "Revision mismatch" in stale["error"]
    accepted = call("oh_bros_ui_task_decide", run_id="run-a", task_id=tid, revision=submitted["revision"],
                    decision="accept")
    assert accepted["ok"] and accepted["state"] == "accepted"
    assert not call("oh_bros_ui_task_decide", run_id="run-a", task_id=tid, revision=accepted["revision"],
                    decision="explode")["ok"]
    other = _prepare(env, "c")
    cancelled = call("oh_bros_ui_task_decide", run_id="run-a", task_id=other,
                     revision=env.ledger.get_task(other)["revision"], decision="cancel")
    assert cancelled["ok"] and cancelled["state"] == "cancelled"
    again = call("oh_bros_ui_task_decide", run_id="run-a", task_id=other, revision=cancelled["revision"],
                 decision="continue")
    assert not again["ok"] and "cancelled" in again["error"]
    tasks = {t["task_id"]: t for t in call("oh_bros_ui_snapshot", run_id="run-a")["selected_run"]["tasks"]}
    assert tasks[other]["allowed_actions"] == []


@pytest.mark.parametrize(("state", "native", "has_result", "integrated", "expected"), [
    ("cancelled", False, True, False, []),
    ("queued", False, False, False, ["cancel"]),
    ("succeeded", True, True, False, ["accept", "reroute", "cancel"]),
    ("failed", False, False, False, ["continue", "reroute", "cancel"]),
    ("needs_decision", False, True, False, ["accept", "continue", "reroute", "cancel"]),
    ("accepted", False, True, True, []),
    ("accepted", False, True, False, ["continue", "reroute"]),
])
def test_allowed_actions(state, native, has_result, integrated, expected):
    assert svc.allowed_actions(state, is_native=native, has_result=has_result, integrated=integrated) == expected


@pytest.mark.skipif(shutil.which("git") is None, reason="git is required")
def test_run_action_preview_confirm_and_execute(env, monkeypatch):
    repo = env.project

    def git(*args: str) -> str:
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false",
                               *args], cwd=repo, check=True, capture_output=True, text=True).stdout.strip()

    git("init", "-q", "-b", "main")
    (repo / "a.txt").write_text("a\n", encoding="utf-8")
    git("add", ".")
    git("commit", "-qm", "base")
    base = git("rev-parse", "HEAD")
    git("checkout", "-qb", "oh-bros/run-a")
    (repo / "a.txt").write_text("b\n", encoding="utf-8")
    (repo / "new.txt").write_text("n\n", encoding="utf-8")
    git("add", ".")
    git("commit", "-qm", "integration")
    git("checkout", "-q", "main")
    worktree = env.tmp / "integration"
    git("worktree", "add", str(worktree), "oh-bros/run-a")
    env.ledger.ensure_run("run-a", str(repo), base_commit=base)
    env.ledger.set_run_integration_info("run-a", branch="oh-bros/run-a", worktree=str(worktree))

    preview = call("oh_bros_ui_run_action", action="apply_preview", run_id="run-a")
    assert preview["ok"] and preview["workspace_clean"] is True and preview["apply_lock_holder"] is None
    assert (preview["base_commit"], preview["integration_branch"]) == (base, "oh-bros/run-a")
    assert {f["path"]: f["status"] for f in preview["changed_files"]} == {"a.txt": "M", "new.txt": "A"}
    assert "new.txt" in preview["diff_stat"] and preview["changed_files"][0]["file_uri"].startswith("file:")
    (repo / "dirty.txt").write_text("x", encoding="utf-8")
    assert env.ledger.acquire_apply_lock(repo, "run-a", os.getpid())
    busy = call("oh_bros_ui_run_action", action="apply_preview", run_id="run-a")
    assert busy["workspace_clean"] is False and busy["apply_lock_holder"]["run_id"] == "run-a"
    env.ledger.release_apply_lock(repo, "run-a")
    assert not call("oh_bros_ui_run_action", action="apply_preview", run_id="../x")["ok"]

    for action in ("apply", "rollback", "clean_worktrees"):
        assert call("oh_bros_ui_run_action", action=action, run_id="run-a") == {"ok": False,
                                                                                "error": "confirm=True required"}
    assert "Invalid mode" in call("oh_bros_ui_run_action", action="apply", run_id="run-a", mode="merge",
                                  confirm=True)["error"]
    recorded = []
    monkeypatch.setattr(svc, "apply_run_to_main",
                        lambda rid, *, mode, ledger, paths, **binding:
                        recorded.append(("apply", rid, mode, binding)) or {"ok": True})
    monkeypatch.setattr(svc, "rollback_run",
                        lambda rid, *, ledger, paths: recorded.append(("rollback", rid)) or {"ok": True})
    apply = dict(action="apply", run_id="run-a", mode="branch", confirm=True)
    assert call("oh_bros_ui_run_action", **apply)["error"] == "preview_binding_required"
    keys = dict(expected_state_id=preview["state_id"], expected_spec_digest=preview["spec_digest"])
    assert call("oh_bros_ui_run_action", **apply, **keys)["ok"]
    assert call("oh_bros_ui_run_action", action="rollback", run_id="run-a", confirm=True)["ok"]
    assert recorded == [("apply", "run-a", "branch", {**keys, "require_preview_binding": True}), ("rollback", "run-a")]

    leftover = env.paths.default_worktree_root / "oh-bros--t-old-a1"
    leftover.mkdir(parents=True)
    tid = _prepare(env, "w", access="write", scope=["x.txt"])
    active_wt = env.paths.default_worktree_root / f"oh-bros--{tid}-a1"
    active_wt.mkdir(parents=True)
    _, slot = env.ledger.claim_task_attempt(task_id=tid, account_key="k", pid=os.getpid())
    partial = call("oh_bros_ui_run_action", action="clean_worktrees", confirm=True)
    assert partial["ok"] and str(leftover) in partial["removed"] and str(active_wt) in partial["skipped"]
    assert not leftover.exists() and active_wt.is_dir()
    env.ledger.release_lease(slot)
    cleaned = call("oh_bros_ui_run_action", action="clean_worktrees", confirm=True)
    assert cleaned["ok"] and str(active_wt) in cleaned["removed"] and not active_wt.exists()
    assert env.paths.default_worktree_root.is_dir()
    assert not call("oh_bros_ui_run_action", action="nope")["ok"]


def _wait_job(job_id: str) -> dict:
    deadline = time.monotonic() + 10
    while (job := call("oh_bros_ui_agent_action", action="poll_job", job_id=job_id))["status"] == "running":
        assert time.monotonic() < deadline
        time.sleep(0.01)
    return job


def test_agent_actions_refresh_reset_toggle_and_probe_job(env, monkeypatch):
    assert call("oh_bros_ui_agent_action", action="refresh") == {"ok": True, "count": 4}
    assert env.calls[-1] == ("full", None)
    env.ledger.save_breaker(CircuitBreakerRecord(key="mode:codex:1.0:write", state=BreakerState.OPEN,
                                                 failure_kind=FailureKind.SANDBOX_BROKEN, reason="acl"))
    snap = call("oh_bros_ui_snapshot")
    codex = next(a for a in snap["agents"] if a["agent_id"] == "codex")
    assert [b["key"] for b in codex["breakers"]] == ["mode:codex:1.0:write"]
    assert snap["summary_counts"]["open_breakers"] == 1
    assert call("oh_bros_ui_agent_action", action="reset_breaker", agent_id="codex") == {
        "ok": True, "reset": "codex", "cleared_keys": ["mode:codex:1.0:write"]}
    assert env.ledger.list_breakers() == [] and env.calls[-1] == ("quick", None)
    assert call("oh_bros_ui_agent_action", action="reset_breaker")["reset"] == "all"
    assert env.calls[-1] == ("quick", "all")

    prefs = env.paths.config_dir / "preferences.yaml"
    original = "# keep me\nrouting:\n  preset: default\n"
    prefs.write_text(original, encoding="utf-8")
    on = call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id="codex")
    assert on["ok"] and on["disabled"] is True and Path(on["backup_path"]).read_text(encoding="utf-8") == original
    assert yaml.safe_load(prefs.read_text(encoding="utf-8"))["disabled_agents"] == ["codex"]
    assert next(a for a in call("oh_bros_ui_snapshot")["agents"] if a["agent_id"] == "codex")["disabled"]
    off = call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id="codex")
    assert off["disabled"] is False and yaml.safe_load(prefs.read_text(encoding="utf-8"))["disabled_agents"] == []
    prefs.write_text("a: 1\na: 2\n", encoding="utf-8")
    broken = call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id="codex")
    assert not broken["ok"] and "duplicate" in broken["error"] and prefs.read_text(encoding="utf-8") == "a: 1\na: 2\n"
    for bad in ("*", None):
        assert not call("oh_bros_ui_agent_action", action="toggle_disabled", agent_id=bad)["ok"]

    gate, started = threading.Event(), []

    def doctor(*, probe, paths):
        started.append(probe)
        assert gate.wait(10)
        return {"agents": [{"agent_id": "codex"}]}

    monkeypatch.setattr(svc, "run_doctor", doctor)
    first = call("oh_bros_ui_agent_action", action="start_probe")
    assert first["ok"] and first["status"] == "running"
    assert call("oh_bros_ui_agent_action", action="start_probe")["job_id"] == first["job_id"]  # single probe job
    assert call("oh_bros_ui_agent_action", action="poll_job", job_id=first["job_id"])["status"] == "running"
    gate.set()
    done = _wait_job(first["job_id"])
    assert done["status"] == "done" and done["result"] == {"agents": [{"agent_id": "codex"}]}
    assert done["finished_at"] and done["error"] is None and started == [True]

    def explode(**_):
        raise RuntimeError("probe exploded")

    monkeypatch.setattr(svc, "run_doctor", explode)
    failed = _wait_job(call("oh_bros_ui_agent_action", action="start_probe")["job_id"])
    assert failed["status"] == "error" and "probe exploded" in failed["error"]
    assert call("oh_bros_ui_agent_action", action="poll_job", job_id="nope") == {"ok": False,
                                                                                 "error": "Unknown job_id"}
    assert not call("oh_bros_ui_agent_action", action="dance")["ok"]


def test_config_get_preview_and_save(env):
    cfg = env.paths.config_dir
    prefs, machine = cfg / "preferences.yaml", cfg / "machine.yaml"
    prefs_text, machine_text = "# my comment\nrouting:\n  preset: no_fast\n", "sandbox:\n  per_agent:\n    codex: native\n"
    prefs.write_text(prefs_text, encoding="utf-8")
    machine.write_text(machine_text, encoding="utf-8")
    got = call("oh_bros_ui_config_get")
    assert got["preferences"]["raw_yaml"] == prefs_text and got["preferences"]["parsed"] == {"routing": {"preset": "no_fast"}}
    assert got["preferences"]["routing_policy"]["min_tier"] == "workhorse" and got["preferences"]["error"] is None
    assert got["presets"]["no_fast"] == {"min_tier": "workhorse", "min_effort": None}
    assert got["machine"]["parsed"] == {"sandbox": {"per_agent": {"codex": "native"}}}
    assert got["machine"]["has_active_unconfined_workers"] is False and got["machine"]["active_unconfined_task_ids"] == []
    assert got["presets"]["flagship"]["min_tier"] == "flagship" and got["machine_path"] == str(machine)

    before = {f.name: f.read_bytes() for f in cfg.iterdir()}
    preview = call("oh_bros_ui_config_preview", raw_preferences_yaml=(
        "routing:\n  min_tier: flagship\n  denied_models: [gpt-pro]\nmodel_tiers:\n  gpt-mini: flagship\n"))
    assert preview["valid"] and preview["error"] is None and preview["policy_compact"]["min_tier"] == "flagship"
    routes = {r["role"]: r for r in preview["routes"]}
    assert set(routes) == ROLES and routes["verify_review"]["exclude_families"] == ["google"]
    assert all(r["risk"] == "medium" for r in preview["routes"])
    review = routes["verify_review"]
    assert review["ok"] and (review["agent_id"], review["model"], review["tier"]) == ("codex", "gpt-mini", "flagship")
    assert {f.name: f.read_bytes() for f in cfg.iterdir()} == before  # dry run: config dir untouched
    assert call("oh_bros_ui_config_preview", preferences_data={"routing": {"preset": "flagship"}})["valid"]
    for raw, needle in [("routing: [", "Invalid YAML"), ("routing: {}\nrouting: {}\n", "duplicate"),
                        ("concurrency:\n  max_global: 0\n", "max_global"),
                        ("concurrency:\n  max_per_account: -1\n", "max_per_account"),
                        ("routing:\n  min_tier: high\n", "min_tier")]:
        invalid = call("oh_bros_ui_config_preview", raw_preferences_yaml=raw)
        assert {**invalid, "error": None} == {"ok": True, "valid": False, "error": None, "policy_compact": {},
                                              "routes": [], "warnings": []} and needle in invalid["error"], raw

    raw = "# keep comment\nrouting:\n  preset: flagship\n"
    saved = call("oh_bros_ui_config_save", target="preferences", raw_yaml=raw)
    assert saved["ok"] and saved["preview"]["valid"] and prefs.read_text(encoding="utf-8") == raw
    assert Path(saved["backup_path"]).read_text(encoding="utf-8") == prefs_text
    for bad in ({"raw_yaml": "a: 1\na: 2\n"}, {"data": {"concurrency": {"max_global": 0}}}, {}):
        assert not call("oh_bros_ui_config_save", target="preferences", **bad)["ok"]
    assert prefs.read_text(encoding="utf-8") == raw
    data = {"routing": {"preset": "no_fast"}, "disabled_agents": ["codex"]}
    assert call("oh_bros_ui_config_save", target="preferences", data=data)["ok"]
    assert yaml.safe_load(prefs.read_text(encoding="utf-8")) == data

    for bad, needle in [({"sandbox": {"per_agent": {"*": "worktree_unconfined"}}}, "wildcard"),
                        ({"sandbox": {"mode": "worktree_unconfined"}}, "only per_agent"),
                        ({"telemetry": True}, "unsupported"), ({"worktree_root": ""}, "worktree_root"),
                        ({"sandbox": {"per_agent": {"codex": "yolo"}}}, "'native' or 'worktree_unconfined'")]:
        rejected = call("oh_bros_ui_config_save", target="machine", data=bad)
        assert not rejected["ok"] and needle in rejected["error"], bad
    assert "duplicate" in call("oh_bros_ui_config_save", target="machine", raw_yaml="sandbox: {}\nsandbox: {}\n")["error"]
    opt_in = {"sandbox": {"per_agent": {"codex": "worktree_unconfined"}}}
    gated = call("oh_bros_ui_config_save", target="machine", data=opt_in)
    assert gated["error"] == "Explicit confirm_unconfined=True required to enable worktree_unconfined."
    assert machine.read_text(encoding="utf-8") == machine_text
    confirmed = call("oh_bros_ui_config_save", target="machine", data=opt_in, confirm_unconfined=True)
    assert confirmed["ok"] and Path(confirmed["backup_path"]).read_text(encoding="utf-8") == machine_text
    assert yaml.safe_load(machine.read_text(encoding="utf-8")) == opt_in

    tid = _prepare(env, "w", access="write", scope=["a.py"])
    env.ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    active = call("oh_bros_ui_config_get")["machine"]
    assert active["has_active_unconfined_workers"] is True and active["active_unconfined_task_ids"] == [tid]
    blocked = call("oh_bros_ui_config_save", target="machine", data={"worktree_root": str(env.tmp / "w2")},
                   confirm_unconfined=True)
    assert blocked["error"].startswith("Cannot modify machine.yaml while unconfined worker(s) are running: ")
    assert tid in blocked["error"] and yaml.safe_load(machine.read_text(encoding="utf-8")) == opt_in
    _tracker(env, tid).set_phase("hydrating", "Hydrating", sandbox_mode="native")  # cwd guard fell back to native
    assert call("oh_bros_ui_config_get")["machine"]["has_active_unconfined_workers"] is False


def test_reset_breaker_clears_every_breaker_surfaced_for_the_agent(env):
    owned = ["account:openai:default", "channel:openai:default", "mode:codex:1.0:write",
             "model:openai:default#gpt-5"]
    for key in [*owned, "channel:google:default"]:
        env.ledger.save_breaker(CircuitBreakerRecord(key=key, state=BreakerState.OPEN,
                                                     failure_kind=FailureKind.RATE_LIMITED, reason="429"))
    codex = next(a for a in call("oh_bros_ui_snapshot")["agents"] if a["agent_id"] == "codex")
    assert sorted(b["key"] for b in codex["breakers"]) == owned
    reset = call("oh_bros_ui_agent_action", action="reset_breaker", agent_id="codex")
    assert reset == {"ok": True, "reset": "codex", "cleared_keys": owned}
    assert [b.key for b in env.ledger.list_breakers()] == ["channel:google:default"]
    assert env.calls[-1] == ("quick", None)  # discovery cache refreshed after the deletes
    codex = next(a for a in call("oh_bros_ui_snapshot")["agents"] if a["agent_id"] == "codex")
    assert codex["breakers"] == []


def test_machine_yaml_agents_preserved_and_non_mapping_per_agent_rejected(env):
    machine = env.paths.config_dir / "machine.yaml"
    machine.write_text("agents:\n  codex:\n    binary: C:/codex.exe\nsandbox:\n  per_agent:\n    codex: native\n",
                       encoding="utf-8")
    parsed = call("oh_bros_ui_config_get")["machine"]["parsed"]
    assert parsed["agents"] == {"codex": {"binary": "C:/codex.exe"}}
    edited = {**parsed, "sandbox": {"per_agent": {**parsed["sandbox"]["per_agent"], "codex": "worktree_unconfined"}}}
    assert call("oh_bros_ui_config_save", target="machine", data=edited, confirm_unconfined=True)["ok"]
    assert yaml.safe_load(machine.read_text(encoding="utf-8")) == {
        "agents": {"codex": {"binary": "C:/codex.exe"}}, "sandbox": {"per_agent": {"codex": "worktree_unconfined"}}}
    saved_text = machine.read_text(encoding="utf-8")
    for bad, needle in [({"sandbox": {"per_agent": []}}, "sandbox.per_agent"),
                        ({"sandbox": {"per_agent": ""}}, "sandbox.per_agent"),
                        ({"agents": []}, "agents must be a mapping"), ({"agents": None}, "agents must be a mapping"),
                        ({"agents": {"*": {"binary": "x"}}}, "wildcard"),
                        ({"agents": {"codex": "C:/codex.exe"}}, "agents.codex must be a mapping"),
                        ({"agents": {"codex": {"path": "x"}}}, "agents.codex must be a mapping"),
                        ({"agents": {"codex": {"binary": 1}}}, "agents.codex.binary"),
                        ({"agents": {"codex": {"candidates": "C:/codex.exe"}}}, "agents.codex.candidates"),
                        ({"agents": {"codex": {"candidates": ["ok", 2]}}}, "agents.codex.candidates")]:
        rejected = call("oh_bros_ui_config_save", target="machine", data=bad)
        assert not rejected["ok"] and needle in rejected["error"], bad
    assert "sandbox.per_agent" in call("oh_bros_ui_config_save", target="machine",
                                       raw_yaml="sandbox:\n  per_agent: []\n")["error"]
    assert machine.read_text(encoding="utf-8") == saved_text
    for ok in ({"agents": {"codex": {"binary": None, "candidates": ["C:/a.exe", "C:/b.exe"]}}},
               {"sandbox": {"per_agent": None}}):
        assert call("oh_bros_ui_config_save", target="machine", data=ok)["ok"], ok


def test_worktree_summary_and_clean_use_configured_machine_root(env, monkeypatch):
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT")
    custom = (env.tmp / "custom-wt").resolve()
    (env.paths.config_dir / "machine.yaml").write_text(yaml.safe_dump({"worktree_root": str(custom)}),
                                                       encoding="utf-8")
    default_root = resolve_paths().default_worktree_root
    tid = _prepare(env, "w", access="write", scope=["a.py"])
    _, slot = env.ledger.claim_task_attempt(task_id=tid, account_key="openai:default", pid=os.getpid())
    active_wt = custom / f"oh-bros--{tid}-a1"
    stale = custom / "oh-bros--t-stale-a1"
    integration = custom / "tok-int"
    gone_default = default_root / "oh-bros--t-gone-a1"
    for directory in (active_wt, stale, integration, gone_default):
        directory.mkdir(parents=True)
    (stale / "blob.bin").write_bytes(b"x" * 60000)
    env.ledger.set_run_integration_info("run-a", branch="oh-bros/tok/integration", worktree=str(integration))

    snap = call("oh_bros_ui_snapshot")
    worktrees = snap["telemetry"]["worktrees"]
    assert worktrees["root"] == snap["paths"]["worktree_root"] == str(custom)
    assert worktrees["roots"] == [str(custom), str(default_root)]
    assert (worktrees["count"], worktrees["cleanable_count"]) == (4, 2) and worktrees["approx_mb"] > 0
    during_lease = call("oh_bros_ui_run_action", action="clean_worktrees", confirm=True)
    assert during_lease["ok"] and during_lease["approx_mb_freed"] > 0
    assert set(during_lease["removed"]) == {str(stale), str(gone_default)}
    assert set(during_lease["skipped"]) == {str(active_wt), str(integration)}
    assert active_wt.is_dir() and integration.is_dir() and not stale.exists() and not gone_default.exists()

    env.ledger.release_lease(slot)
    cleaned = call("oh_bros_ui_run_action", action="clean_worktrees", confirm=True)
    assert cleaned["ok"] and cleaned["removed"] == [str(active_wt)] and cleaned["skipped"] == [str(integration)]
    assert integration.is_dir() and not active_wt.exists() and default_root.is_dir()
    env.ledger.set_run_applied("run-a", applied_state="applied")  # applied: integration worktree is now cleanable
    assert call("oh_bros_ui_snapshot")["telemetry"]["worktrees"]["cleanable_count"] == 1
    again = call("oh_bros_ui_run_action", action="clean_worktrees", project_root=str(env.project), confirm=True)
    assert again["ok"] and again["removed"] == [str(integration)] and again["skipped"] == []
    assert not integration.exists() and custom.is_dir()


def test_recursion_guard_blocks_mutating_ui_tools(env, monkeypatch):
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    mutating = [
        ("oh_bros_ui_task_decide", {"run_id": "run-a", "task_id": "t-x", "revision": 1, "decision": "cancel"}),
        ("oh_bros_ui_run_action", {"action": "apply", "run_id": "run-a", "confirm": True}),
        ("oh_bros_ui_run_action", {"action": "rollback", "run_id": "run-a", "confirm": True}),
        ("oh_bros_ui_run_action", {"action": "clean_worktrees", "confirm": True}),
        ("oh_bros_ui_agent_action", {"action": "refresh"}),
        ("oh_bros_ui_agent_action", {"action": "reset_breaker", "agent_id": "codex"}),
        ("oh_bros_ui_agent_action", {"action": "toggle_disabled", "agent_id": "codex"}),
        ("oh_bros_ui_agent_action", {"action": "start_probe"}),
        ("oh_bros_ui_config_save", {"target": "preferences", "raw_yaml": "routing: {}\n"}),
        ("oh_bros_ui_config_save", {"target": "machine", "data": {}}),
    ]
    for name, kwargs in mutating:
        result = call(name, **kwargs)
        assert not result["ok"] and "Recursion blocked" in result["error"], (name, kwargs)
    assert env.calls == [] and not (env.paths.config_dir / "preferences.yaml").exists() and not svc._JOBS
    assert call("oh_bros_ui_snapshot")["ok"] and call("oh_bros_ui_config_get")["ok"]
    assert "Recursion" not in call("oh_bros_ui_run_action", action="apply_preview", run_id="ghost")["error"]
    assert call("oh_bros_ui_agent_action", action="poll_job", job_id="x")["error"] == "Unknown job_id"


def test_fit_snapshot_preserves_long_run_id_under_heavy_trim(env):
    long_run_id = "run-" + "x" * 61
    assert len(long_run_id) == 65
    huge_scope = [f"src/module_{i:04d}/{'path_' * 20}{i}.py" for i in range(1200)]
    snap = svc.build_snapshot(paths=env.paths)
    snap["runs"] = [{"run_id": long_run_id, "objective": "材" * 90000}]
    snap["selected_run"] = {
        "run": {"run_id": long_run_id, "objective": "材" * 90000},
        "tasks": [
            {"task_id": "t-" + "y" * 70, "goal": "材" * 90000, "write_scope": huge_scope, "diff_files": []}
            for _ in range(10)
        ],
        "decisions": [],
        "integrations": [],
    }
    fitted = svc._fit_snapshot(snap)
    assert fitted["ok"] and fitted.get("truncated") is True
    assert len(json.dumps(fitted, ensure_ascii=False).encode("utf-8")) <= svc.SNAPSHOT_MAX_BYTES
    assert fitted["selected_run"]["run"]["run_id"] == long_run_id
    assert fitted["runs"][0]["run_id"] == long_run_id
    assert fitted["selected_run"]["tasks"][0]["task_id"] == "t-" + "y" * 70
    assert len(fitted["selected_run"]["tasks"][0]["write_scope"]) <= 20

    # Force tight 64-byte string truncation tier and confirm 65-char run_id & 72-char task_id remain intact.
    tight_src = svc.build_snapshot(paths=env.paths)
    tight_src["agents"] = []
    tight_src["runs"] = [{"run_id": long_run_id, "objective": "材" * 5000}]
    tight_src["selected_run"] = {
        "run": {"run_id": long_run_id, "objective": "材" * 5000},
        "tasks": [
            {"task_id": "t-" + "y" * 70, "goal": "材" * 5000, "write_scope": huge_scope[:40], "diff_files": []}
            for _ in range(15)
        ],
        "decisions": [],
        "integrations": [],
    }
    tight = svc._fit_snapshot(tight_src, limit=6000)
    assert tight["ok"] and len(json.dumps(tight, ensure_ascii=False).encode("utf-8")) <= 6000
    assert tight["selected_run"] is not None
    assert len(tight["selected_run"]["tasks"][0]["goal"].encode("utf-8")) <= 64
    assert tight["selected_run"]["run"]["run_id"] == long_run_id
    assert tight["selected_run"]["tasks"][0]["task_id"] == "t-" + "y" * 70


def test_fit_snapshot_enforces_hard_utf8_cap_on_oversized_metadata(env):
    snap = svc.build_snapshot(paths=env.paths)
    snap["concurrency"] = {
        "max_global": 6,
        "max_per_account": 2,
        "active_slots": 0,
        "queued_count": 0,
        "per_channel": {f"{'渠' * 90}-{i}": 2 for i in range(1000)},
    }
    snap["paths"] = {"data_dir": "路" * 100000, "config_dir": "配" * 100000}
    bounded = svc._fit_snapshot(snap)
    assert bounded["ok"] and bounded.get("truncated") is True
    assert len(json.dumps(bounded, ensure_ascii=False).encode("utf-8")) <= svc.SNAPSHOT_MAX_BYTES
    assert isinstance(bounded["concurrency"], dict) and isinstance(bounded["paths"], dict)

    # Even an unexpected oversized top-level field triggers the unconditional final fallback guard.
    pathological = svc.build_snapshot(paths=env.paths)
    pathological["unexpected_blob"] = "数" * 120000
    guarded = svc._fit_snapshot(pathological)
    assert guarded["ok"] and guarded["truncated"] is True and guarded["audit"] is None
    assert guarded["version"] == __version__
    assert svc.dashboard_summary(guarded).startswith(f"Oh-Bros v{__version__}")
    assert len(json.dumps(guarded, ensure_ascii=False).encode("utf-8")) <= svc.SNAPSHOT_MAX_BYTES
    for key in ("paths", "policy", "concurrency", "summary_counts", "active_workers", "runs", "agents", "telemetry"):
        assert key in guarded


def test_release_gate_cache_invalidates_on_oh_bros_yml_edit(env):
    env.ledger.ensure_run("run-yml", str(env.project))
    env.ledger.set_run_integration_info("run-yml", worktree=str(env.project))
    row, _ = env.ledger.prepare_task(
        run_id="run-yml", request_id="low-writer", project_root=str(env.project),
        brief=TaskBrief(goal="low risk edit", risk="low", access=AccessMode.WRITE, write_scope=["a.py"]),
        agent_id="codex", family="openai", model="gpt-pro", effort="high",
    )
    with env.ledger._tx() as conn:
        conn.execute("UPDATE tasks SET state = 'accepted', integrated = 1 WHERE task_id = ?", (row["task_id"],))
    first = svc.build_snapshot("run-yml", paths=env.paths)["selected_run"]["release_gate"]
    assert first["strict"] is True
    yml = env.project / ".oh-bros.yml"
    yml.write_text(
        "verification:\n  require_checks: all\n  frozen_checks:\n    - id: unit\n      cmd: echo ok\n",
        encoding="utf-8",
    )
    second = svc.build_snapshot("run-yml", paths=env.paths)["selected_run"]["release_gate"]
    assert second["strict"] is True
    assert second["effective_spec_digest"] != first["effective_spec_digest"]
    assert second["input_digest"] != first["input_digest"]
