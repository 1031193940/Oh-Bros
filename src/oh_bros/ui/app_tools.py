"""MCP App wiring: the `ui://oh-bros/dashboard.html` resource, the `oh_bros_dashboard` entrypoint and 10 app-only tools.

- `oh_bros_dashboard` is model-visible and advertises Antigravity `aux_pane` + `global` entrypoints.
- Every `oh_bros_ui_*` tool carries `_meta.ui.visibility = ["app"]` (hidden from the model, callable by the iframe).
- Every UI tool returns `CallToolResult` with `structured_content` (a plain `dict` return leaves it empty).
- Mutating UI tools enforce the same fail-closed recursion guard as the core tools.
"""

from __future__ import annotations

import copy
import inspect
import json
from typing import Any, Callable

from mcp.types import CallToolResult, TextContent
from pydantic import StrictBool, StrictInt

from oh_bros.recursion_guard import _check_recursion_guard
from oh_bros.ui import service as svc

APP_URI = "ui://oh-bros/dashboard.html"
APP_MIME_TYPE = "text/html;profile=mcp-app"
APP_ONLY_META: dict[str, Any] = {"ui": {"visibility": ["app"]}}
DASHBOARD_META: dict[str, Any] = {
    "ui": {"resourceUri": APP_URI},
    "com.google.antigravity/ui": {
        "entrypoints": [
            {"type": "aux_pane", "title": "Oh-Bros"},
            {"type": "global", "title": "Oh-Bros"},
        ]
    },
}
UI_TOOL_NAMES: tuple[str, ...] = (
    "oh_bros_ui_snapshot",
    "oh_bros_ui_queue_snapshot",
    "oh_bros_ui_queue_mutate",
    "oh_bros_ui_task_detail",
    "oh_bros_ui_task_decide",
    "oh_bros_ui_run_action",
    "oh_bros_ui_agent_action",
    "oh_bros_ui_config_get",
    "oh_bros_ui_config_preview",
    "oh_bros_ui_config_save",
)
_MUTATING_RUN_ACTIONS = frozenset({"apply", "rollback", "clean_worktrees"})
_MUTATING_AGENT_ACTIONS = frozenset(
    {"refresh", "reset_breaker", "toggle_disabled", "start_probe", "launch_login", "check_login", "verify_login"},
)
_STRUCTURED_FIELD = "structured_content" if "structured_content" in CallToolResult.model_fields else "structuredContent"


def tool_result(payload: dict[str, Any], text: str | None = None, *, normalized: bool = False) -> CallToolResult:
    data: Any = payload if normalized else svc.jsonable(payload)
    body = text if text is not None else json.dumps(data, ensure_ascii=False)
    return CallToolResult(content=[TextContent(type="text", text=body)], **{_STRUCTURED_FIELD: data})


def _guard_error() -> str | None:
    return _check_recursion_guard()


def _run(fn: Callable[[], dict[str, Any]], *, guarded: bool = False, normalized: bool = False) -> CallToolResult:
    if guarded and (err := _guard_error()):
        return tool_result({"ok": False, "error": err}, normalized=True)
    try:
        payload = fn()
    except Exception as exc:  # the iframe always gets a structured error, never a bare exception
        return tool_result({"ok": False, "error": f"{type(exc).__name__}: {exc}"[:600]}, normalized=True)
    return tool_result(payload, normalized=normalized)


def _compact_snapshot_text(payload: dict[str, Any]) -> str:
    selected = payload.get("selected_run")
    selected_run = selected.get("run") if isinstance(selected, dict) else None
    run_id = selected_run.get("run_id") if isinstance(selected_run, dict) else None
    raw_counts = payload.get("summary_counts")
    counts: dict[str, Any] = raw_counts if isinstance(raw_counts, dict) else {}
    raw_runs = payload.get("runs")
    runs: list[Any] = raw_runs if isinstance(raw_runs, list) else []
    compact: dict[str, Any] = {
        "ok": True,
        "compact": True,
        "run_id": run_id,
        "counts": counts,
        "runs_count": len(runs),
    }
    body = json.dumps(compact, ensure_ascii=False)
    if len(body.encode("utf-8")) > 2048:
        compact["counts"] = {}
        body = json.dumps(compact, ensure_ascii=False)
    return body


# ─────────────────────────────────────────────────────────────────────────────
# Resource + entrypoint
# ─────────────────────────────────────────────────────────────────────────────


def oh_bros_dashboard_html() -> str:
    """Oh-Bros MCP App dashboard (single-file HTML bundle)."""
    return svc.load_dashboard_html()


def oh_bros_dashboard(run_id: str | None = None, tab: str | None = None) -> CallToolResult:
    """Open the Oh-Bros dashboard (live workers, runs, agents, routing/config) in the host's MCP App pane.
    All arguments are optional: `{}` opens the default monitor view; `run_id` preselects a run.
    """
    try:
        snapshot = svc.build_snapshot(run_id)
    except Exception as exc:
        snapshot = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:600]}
    initial_tab = str(tab).strip()[:32] if tab is not None and str(tab).strip() else "monitor"
    payload = {**snapshot, "initial_tab": initial_tab}
    return tool_result(payload, text=svc.dashboard_summary(payload), normalized=True)


# ─────────────────────────────────────────────────────────────────────────────
# App-only tools
# ─────────────────────────────────────────────────────────────────────────────


def oh_bros_ui_snapshot(run_id: str | None = None, project_root: str | None = None) -> CallToolResult:
    """[app-only] Full dashboard snapshot (optionally filtered by project_root / preselected run_id)."""
    try:
        payload = svc.build_snapshot(run_id, project_root)
    except Exception as exc:
        return tool_result({"ok": False, "error": f"{type(exc).__name__}: {exc}"[:600]}, normalized=True)
    if payload.get("ok"):
        return tool_result(payload, text=_compact_snapshot_text(payload), normalized=True)
    return tool_result(payload, normalized=True)


def oh_bros_ui_queue_snapshot(
    cursor: str | None = None, limit: StrictInt = 25, state_filter: str | None = None, project_root: str | None = None,
) -> CallToolResult:
    """[app-only] Independent queue page. Restart without cursor on cursor_stale."""
    payload = svc.queue_snapshot(cursor, limit, state_filter, project_root)
    text = json.dumps({"ok": True, "count": len(payload["items"])}) if payload["ok"] else None
    return tool_result(payload, text=text, normalized=True)


def oh_bros_ui_queue_mutate(
    action: str, item_id: str | None = None, expected_revision: StrictInt | str | None = None,
    project_root: str | None = None, prompt: str = "", owner: str = "", ttl: StrictInt = 120,
    before_id: str | None = None, blocker: str | None = None, max_concurrent: StrictInt | None = None,
    p4_staging_client: str | None = None, changelist: str | None = None,
    confirm_release: StrictBool = False, confirm_destroy: StrictBool = False,
) -> CallToolResult:
    """[app-only] Queue writes require the displayed revision and explicit release/destroy confirmations."""
    params = locals()
    return _run(lambda: svc.queue_mutate(**params), guarded=True, normalized=True)


def oh_bros_ui_task_detail(
    run_id: str,
    task_id: str,
    since_seq: int = 0,
    include_diff: bool = False,
    include_report: bool = False,
    diff_offset: int = 0,
    diff_limit: int = 32768,
) -> CallToolResult:
    """[app-only] Task detail with incremental live events (`since_seq`) and paginated diff / report."""
    return _run(lambda: svc.task_detail(
        run_id, task_id, since_seq=since_seq, include_diff=include_diff, include_report=include_report,
        diff_offset=diff_offset, diff_limit=diff_limit,
    ))


def oh_bros_ui_task_decide(
    run_id: str,
    task_id: str,
    revision: int,
    decision: str,
    feedback: str = "",
    reroute_agent: str | None = None,
    escalate_tier: bool = False,
    rework_reason: str = "",
    override_reason: str = "",
) -> CallToolResult:
    """[app-only] accept | continue | reroute | cancel with revision CAS (delegates to `oh_bros_decide`)."""
    return _run(lambda: svc.task_decide(
        run_id, task_id, revision, decision, feedback=feedback, reroute_agent=reroute_agent,
        escalate_tier=escalate_tier, rework_reason=rework_reason, override_reason=override_reason,
    ), guarded=True)


def oh_bros_ui_run_action(
    action: str,
    run_id: str | None = None,
    mode: str = "apply",
    project_root: str | None = None,
    confirm: bool = False,
    override_reason: str = "",
    expected_state_id: str | None = None,
    expected_spec_digest: str | None = None,
) -> CallToolResult:
    """[app-only] apply_preview | apply | rollback | clean_worktrees. Mutations require confirm=True.
    For apply, pass expected_state_id and expected_spec_digest from the preview's state_id and spec_digest.
    """
    return _run(lambda: svc.run_action(
        action, run_id=run_id, mode=mode, project_root=project_root, confirm=confirm, override_reason=override_reason,
        expected_state_id=expected_state_id, expected_spec_digest=expected_spec_digest,
        require_preview_binding=(action == "apply"),
    ), guarded=action in _MUTATING_RUN_ACTIONS)


def oh_bros_ui_agent_action(action: str, agent_id: str | None = None, job_id: str | None = None) -> CallToolResult:
    """[app-only] refresh | reset_breaker | toggle_disabled | start_probe | poll_job |
    launch_login | check_login | verify_login."""
    return _run(lambda: svc.agent_action(action, agent_id=agent_id, job_id=job_id),
                guarded=action in _MUTATING_AGENT_ACTIONS)


def oh_bros_ui_config_get() -> CallToolResult:
    """[app-only] preferences.yaml + machine.yaml (raw + parsed), routing policy, presets, unconfined workers."""
    return _run(svc.config_get, normalized=True)


def oh_bros_ui_config_preview(
    preferences_data: dict[str, Any] | None = None,
    raw_preferences_yaml: str | None = None,
) -> CallToolResult:
    """[app-only] Dry-run a candidate preferences.yaml through the real Router (never writes config)."""
    return _run(lambda: svc.config_preview(preferences_data, raw_preferences_yaml), normalized=True)


def oh_bros_ui_config_save(
    target: str,
    data: dict[str, Any] | None = None,
    raw_yaml: str | None = None,
    confirm_unconfined: bool = False,
    preset: str | None = None,
    expected_sha256: str | None = None,
) -> CallToolResult:
    """[app-only] Validate + back up (`.bak`) + atomically save preferences.yaml or machine.yaml.

    `preset` switches `routing.preset` conflict-safely (stale global min_tier/min_effort removed, everything else
    preserved); `expected_sha256` (from `config_get`) turns concurrent edits into a clean `conflict: True` response.
    """
    return _run(lambda: svc.config_save(target, data, raw_yaml, confirm_unconfined, preset, expected_sha256),
                guarded=True)


_APP_ONLY_TOOLS: tuple[Callable[..., CallToolResult], ...] = (
    oh_bros_ui_snapshot,
    oh_bros_ui_queue_snapshot,
    oh_bros_ui_queue_mutate,
    oh_bros_ui_task_detail,
    oh_bros_ui_task_decide,
    oh_bros_ui_run_action,
    oh_bros_ui_agent_action,
    oh_bros_ui_config_get,
    oh_bros_ui_config_preview,
    oh_bros_ui_config_save,
)


def _accepted(decorator: Callable[..., Any], **kwargs: Any) -> dict[str, Any]:
    """Keep only decorator kwargs this `mcp` version understands (`meta` / `title` / `mime_type` on mcp<2)."""
    try:
        params = inspect.signature(decorator).parameters
    except (TypeError, ValueError):
        return {}
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return kwargs
    return {k: v for k, v in kwargs.items() if k in params}


def register_ui_app(mcp: Any) -> None:
    """Register the dashboard resource, the `oh_bros_dashboard` entrypoint and the 10 app-only tools."""
    mcp.resource(APP_URI, **_accepted(
        mcp.resource, name="Oh-Bros Dashboard", mime_type=APP_MIME_TYPE, meta={"ui": {"prefersBorder": False}},
        description="Oh-Bros MCP App dashboard",
    ))(oh_bros_dashboard_html)
    entry = _accepted(mcp.tool, name="oh_bros_dashboard", title="Oh-Bros", meta=copy.deepcopy(DASHBOARD_META))
    mcp.tool(**entry)(oh_bros_dashboard)
    for fn in _APP_ONLY_TOOLS:
        mcp.tool(**_accepted(mcp.tool, name=fn.__name__, meta=copy.deepcopy(APP_ONLY_META)))(fn)
