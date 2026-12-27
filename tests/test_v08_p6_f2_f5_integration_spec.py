"""P6 F2+F5: bundled dashboard binding, UI apply races, and zero-cycle cold start."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros.check_rules import compute_spec_digest
from oh_bros.ui import app_tools
from test_m4_apply_mark_applied_spec import RUN, _audits, _git, _init_env, _make_integration
from test_v08_f02_backend_binding_spec import advance, delivery_state
from test_v08_f03_f04_f13_release_and_review_spec import _verify_and_review
from test_v08_p0_p1_arch_guards_spec import (
    REMAINING_COMPONENTS,
    REMAINING_UPWARD,
    _components,
    _graph,
    _upward_edges,
)

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "src" / "oh_bros" / "assets" / "ui" / "dashboard.html"
F2_TOKENS = ("expected_state_id", "expected_spec_digest", "preview_stale", "preview_binding_required")
CSP_RE = re.compile(r'<meta http-equiv="Content-Security-Policy" content="([^"]+)">')


@pytest.fixture
def git_run(tmp_path, monkeypatch):
    env = _init_env(tmp_path, monkeypatch)
    tip = _make_integration(env)
    env.ledger.record_integration_verification(
        RUN, integration_state_id=f"git:{tip}", spec_digest=compute_spec_digest([]), passed=True, checks=[],
    )
    return env


def _ui(action: str, **kwargs):
    payload = app_tools.oh_bros_ui_run_action(action, **kwargs).structured_content
    assert isinstance(payload, dict)
    return payload


def _preview_keys(run_id: str = RUN) -> tuple[dict, dict[str, str]]:
    preview = _ui("apply_preview", run_id=run_id)
    assert preview["ok"], preview
    return preview, {"expected_state_id": preview["state_id"], "expected_spec_digest": preview["spec_digest"]}


def _ready(env):
    tip = _git(Path(env.ledger.get_run(RUN)["integration_worktree"]), "rev-parse", "HEAD")
    _verify_and_review(env, RUN, tip)
    for row in env.ledger.list_tasks(RUN):
        if row["role"] != "verify_review":
            continue
        brief = json.loads(row["brief_json"])
        refs = brief.setdefault("upstream_refs", [])
        if "blind-integration-full.md" not in refs:
            refs.append("blind-integration-full.md")
            with env.ledger._tx() as db:
                db.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (json.dumps(brief), row["task_id"]))
    return env


def test_bundled_dashboard_has_csp_and_f2_dual_key_tokens() -> None:
    assert DASHBOARD.is_file()
    html = DASHBOARD.read_text(encoding="utf-8")
    match = CSP_RE.search(html)
    assert match and match.group(1).strip()
    assert "default-src" in match.group(1)
    for token in F2_TOKENS:
        assert token in html


@pytest.mark.parametrize("mode", ["apply", "branch", "patch"])
def test_ui_apply_rejects_missing_preview_keys_without_writes(git_run, mode):
    env = _ready(git_run)
    before = delivery_state(env)
    result = _ui("apply", run_id=RUN, mode=mode, confirm=True)
    assert result["error"] == "preview_binding_required" and result["retryable"] and result["mode"] == mode
    assert result["required"] == ["expected_state_id", "expected_spec_digest"]
    assert delivery_state(env) == before
    assert (env.repo / "src" / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"


def test_ui_preview_then_apply_succeeds_when_keys_match_and_gate_passes(git_run):
    env = _ready(git_run)
    preview, keys = _preview_keys()
    assert preview["release_gate"]["allowed"]
    result = _ui("apply", run_id=RUN, confirm=True, **keys)
    assert result["ok"] and result["mode"] == "apply"
    assert env.ledger.get_run(RUN)["applied_state"] == "applied"
    assert (env.repo / "src" / "app.py").read_text(encoding="utf-8").strip() == "VALUE = 2"


def test_ui_apply_rejects_stale_preview_after_integration_advances(git_run):
    env = _ready(git_run)
    _, keys = _preview_keys()
    tip = advance(Path(env.ledger.get_run(RUN)["integration_worktree"]), "new-file")
    before = delivery_state(env)
    result = _ui("apply", run_id=RUN, confirm=True, override_reason="attempted override", **keys)
    assert result["error"] == "preview_stale" and result["retryable"]
    assert result["stale_fields"] == ["state_id"]
    assert result["current_state_id"] == f"git:{tip}"
    assert delivery_state(env) == before and not _audits(env, RUN)


def test_ui_apply_rejects_stale_preview_after_spec_only_change(git_run):
    env = _ready(git_run)
    preview, keys = _preview_keys()
    assert preview["release_gate"]["allowed"]
    writer = next(row for row in env.ledger.list_tasks(RUN) if row["agent_id"] == "writer")
    brief = json.loads(writer["brief_json"])
    brief["acceptance_criteria"][0]["text"] += " under the revised spec"
    with env.ledger._tx() as db:
        db.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (json.dumps(brief), writer["task_id"]))
    before = delivery_state(env)
    result = _ui("apply", run_id=RUN, confirm=True, override_reason="attempted override", **keys)
    assert result["error"] == "preview_stale" and result["stale_fields"] == ["spec_digest"]
    assert result["current_state_id"] == keys["expected_state_id"]
    assert result["current_spec_digest"] != keys["expected_spec_digest"]
    assert delivery_state(env) == before and not _audits(env, RUN)


def test_ui_apply_rejects_when_main_head_advances(git_run):
    env = _ready(git_run)
    _, keys = _preview_keys()
    current = advance(env.repo, "main-change")
    local = env.repo / "local"
    local.write_bytes(b"staged")
    _git(env.repo, "add", "local")
    local.write_bytes(b"unstaged")
    before = delivery_state(env)
    result = _ui("apply", run_id=RUN, confirm=True, override_reason="attempt", **keys)
    assert result["error"] == "base_moved" and result["mode"] == "apply" and result["current"] == current
    assert delivery_state(env) == before and local.read_bytes() == b"unstaged"
    assert env.ledger.get_run(RUN)["applied_state"] == "unapplied"


def test_f5_zero_scc_upward_edges_and_ui_cold_start() -> None:
    assert REMAINING_UPWARD == {} and REMAINING_COMPONENTS == ()
    assert not _upward_edges()
    assert not [sorted(component) for component in _components(_graph()) if len(component) > 1]
    for module in ("oh_bros.ui.service", "oh_bros.ui.app_tools"):
        script = (
            f"import sys; import {module}\n"
            "assert 'oh_bros.mcp_server' not in sys.modules, sorted(sys.modules)"
        )
        subprocess.run([sys.executable, "-c", script], check=True, cwd=ROOT, timeout=120)
    registered = subprocess.run(
        [sys.executable, "-c",
         "import asyncio, sys\n"
         "from oh_bros.mcp_server import mcp\n"
         "from oh_bros.ui.app_tools import UI_TOOL_NAMES\n"
         "tools = asyncio.run(mcp.list_tools())\n"
         "app_only = {t.name for t in tools if ((t.meta or {}).get('ui') or {}).get('visibility') == ['app']}\n"
         "assert app_only == set(UI_TOOL_NAMES) and len(UI_TOOL_NAMES) == 10\n"
         "assert 'oh_bros.ui.service' in sys.modules and 'oh_bros.ui.app_tools' in sys.modules\n"],
        check=True, cwd=ROOT, timeout=120, capture_output=True, text=True,
    )
    assert registered.returncode == 0
