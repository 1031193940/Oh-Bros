"""Native submissions can measure artifacts, but cannot observe a model context window."""

import hashlib
import json
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import mcp_server, native_verify
from oh_bros.contracts import TaskBrief, load_context_budget_config, resolve_effective_context_policy
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.mark.parametrize("agent,access", [
    ("native:self", "read_only"), ("native:self", "write"),
    ("native:research", "read_only"), ("native:browser", "read_only"),
])
@pytest.mark.parametrize("mode", ["shadow", "off"])
def test_native_submission_context_and_replay(tmp_path, agent, access, mode):
    paths = resolve_paths()
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    preferences = paths.config_dir / "preferences.yaml"
    preferences.write_text(f"context_budget:\n  mode: {mode}\n", encoding="utf-8")
    ledger = Ledger(paths.db_path)
    project = tmp_path / "project"
    project.mkdir()
    writer = access == "write"
    touched = ["value.py"] if writer else []
    brief = TaskBrief(goal="check value", access=access, write_scope=touched)
    row, _ = ledger.prepare_task(
        run_id="run", request_id="request", project_root=str(project), brief=brief,
        agent_id=agent, family="google", model="test-model", effort=None, provider_channel="test-channel",
    )
    task_id = row["task_id"]
    prompt_bytes = None
    if writer:
        prepared = native_verify.prepare_native_write_workspace(
            row, ledger.get_run("run"), brief, ledger=ledger, paths=paths,
        )
        (Path(prepared["worktree_path"]) / "value.py").write_text("value = 2\n", encoding="utf-8")
        # Native workspace metadata occupies prompt_path but is not a dispatched prompt.
        assert Path(prepared["prompt_path"]).name == "native_workspace.json"
    else:
        prompt = paths.runs_dir / "run" / "tasks" / task_id / "a1" / "prompt.md"
        prompt.parent.mkdir(parents=True, exist_ok=True)
        prompt.write_bytes("检查数值\n".encode())
        prompt_bytes = prompt.stat().st_size
        if agent == "native:research":
            alternate = prompt.with_name("dispatch.txt")
            prompt.rename(alternate)
            ledger.set_task_paths(task_id, prompt_path=str(alternate))

    raw_report = "## Status\ndone\n## Summary\n检查完成 🎯\n"
    grant = {key: row[key] for key in ("lease_token", "expected_attempt", "expected_revision")}

    def submit():
        return json.loads(mcp_server.oh_bros_report_submit("run", task_id, raw_report, touched, **grant))

    first = submit()
    assert first["ok"] and first["state"] == "succeeded", first
    stored = ledger.get_task(task_id)["result_json"]
    context = json.loads(stored)["observed"]["context"]
    with ledger._tx() as connection:
        telemetry = connection.execute("SELECT context_json FROM telemetry WHERE task_id = ?", (task_id,)).fetchall()
        digest = connection.execute(
            "SELECT consumed_payload_sha256 FROM native_dispatch_grants WHERE task_id = ?", (task_id,),
        ).fetchone()[0]
    assert len(telemetry) == 1
    payload = json.dumps(["run", task_id, raw_report, touched, 0.0, True], separators=(",", ":"))
    assert digest == hashlib.sha256(payload.encode()).hexdigest()
    if mode == "off":
        assert context is None and telemetry[0][0] is None
    else:
        assert context is not None and json.loads(telemetry[0][0]) == context
        assert context["confidence"] == context["peak_source"] == context["epoch_action"] == "none"
        assert context["pressure_state"] == "unknown"
        assert context["peak_input_tokens"] is context["context_size"] is context["peak_ratio"] is None
        assert context["visible_history_bytes"] == context["tool_output_bytes"] == 0
        assert context["prompt_mode"] == "fresh_full" and context["prompt_bytes"] == prompt_bytes
        assert context["workspace_reused"] is False
        assert "report_bytes" not in context
        policy = resolve_effective_context_policy(
            load_context_budget_config(paths), agent_id=agent, adapter_kind="native",
            resolved_model="test-model", provider_channel="test-channel", access=access,
        )
        assert context["measurement"] == {
            "adapter_kind": "native", "resolved_model": "test-model", "provider_channel": "test-channel",
            "measurement_status": "unavailable", "window_source": "unknown", "effective_mode": mode,
            "policy_sha256": policy.policy_sha256, "dispatch_bytes": prompt_bytes,
            "report_bytes": len(raw_report.encode("utf-8")),
        }

    preferences.write_text("context_budget:\n  mode: enforce\n", encoding="utf-8")
    assert submit() == {**first, "idempotent_replay": True}
    assert ledger.get_task(task_id)["result_json"] == stored


def test_native_adapter_off_disables_observation(tmp_path):
    paths = resolve_paths()
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    (paths.config_dir / "preferences.yaml").write_text(
        "context_budget: {mode: enforce, adapters: {native: {mode: off}}}", encoding="utf-8",
    )
    assert native_verify.native_submission_context(
        {"agent_id": "native:self"}, TaskBrief(goal="inspect"), paths=paths, attempt_dir=tmp_path, raw_report="done",
    ) is None


def test_native_invalid_yaml_warns_and_uses_default(tmp_path, caplog):
    paths = resolve_paths()
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    (paths.config_dir / "preferences.yaml").write_text("context_budget: [", encoding="utf-8")
    context = native_verify.native_submission_context(
        {"agent_id": "native:self"}, TaskBrief(goal="inspect"), paths=paths, attempt_dir=tmp_path, raw_report="done",
    )
    assert context.measurement.effective_mode == "shadow"
    assert "preferences.yaml" in caplog.text


def test_blind_review_uses_current_attempt_and_effective_mode(tmp_path):
    paths = resolve_paths()
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    (paths.config_dir / "preferences.yaml").write_text(
        "context_budget:\n  mode: enforce\n  adapters:\n    native:\n      mode: shadow\n", encoding="utf-8",
    )
    previous_prompt = tmp_path / "a1" / "prompt.md"
    previous_prompt.parent.mkdir()
    previous_prompt.write_bytes(b"prior CLI prompt")
    row = {"agent_id": "native:self", "prompt_path": str(previous_prompt)}
    brief = TaskBrief(goal="review", role="verify_review", review_target="integration")
    context = native_verify.native_submission_context(
        row, brief, paths=paths, attempt_dir=tmp_path / "a2", raw_report="done",
    )
    assert context.prompt_mode == "blind_review"
    assert context.measurement.effective_mode == "shadow"
    assert context.prompt_bytes is context.measurement.dispatch_bytes is None


@pytest.mark.parametrize("prior_workspace,reused", [("work", True), ("other", False)])
def test_native_workspace_reuse_requires_matching_prior_cwd(tmp_path, prior_workspace, reused):
    row = {
        "agent_id": "native:self", "worktree_path": "work",
        "result_json": json.dumps({"observed": {"cwd": prior_workspace}}),
    }
    context = native_verify.native_submission_context(
        row, TaskBrief(goal="edit", access="write", write_scope=["value.py"]),
        paths=resolve_paths(), attempt_dir=tmp_path / "a2", raw_report="done",
    )
    assert context.workspace_reused is reused


@pytest.mark.parametrize("kind,attributes", [
    (stat.S_IFDIR, 0), (stat.S_IFLNK, 0), (stat.S_IFREG, stat.FILE_ATTRIBUTE_REPARSE_POINT),
])
def test_prompt_diagnostics_skip_unsafe_files(tmp_path, monkeypatch, kind, attributes):
    # Model both platforms without requiring Windows symlink privileges.
    info = SimpleNamespace(st_mode=kind, st_file_attributes=attributes, st_size=123)
    monkeypatch.setattr(Path, "lstat", lambda self: info)
    assert native_verify._native_prompt_bytes(tmp_path, None) is None
