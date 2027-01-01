import hashlib
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from oh_bros.contracts import (
    ContextBudgetConfig,
    ContextObservation,
    FileDelivery,
    ObservedReport,
    load_context_budget_config,
)
from oh_bros.paths import OhBrosPaths
from oh_bros.storage.host_context import (
    get_host_projection_bytes,
    get_run_checkpoint_epoch,
    host_context_dir,
    load_conversation_cursor,
    record_checkpoint_invalidation,
    record_host_projection_bytes,
    save_conversation_cursor,
)


@pytest.fixture
def paths(tmp_path: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path, config_dir=tmp_path, cache_dir=tmp_path, db_path=tmp_path / "db",
        runs_dir=tmp_path / "runs", default_worktree_root=tmp_path, global_plugin_dir=tmp_path,
    )


def test_budget_defaults() -> None:
    budget = ContextBudgetConfig()
    assert budget.mode == "shadow" and budget.shadow_cut_rate_warn == 0.30
    assert budget.pressure_ratio.model_dump() == {"recovery": 0.5, "soft": 0.6, "high": 0.75, "critical": 0.85}
    assert budget.proxy_history_bytes.model_dump() == {"soft": 262_144, "high": 524_288}
    assert budget.worker.model_dump() == {
        "prompt_bytes_by_role": {
            "explore": 32_768, "design": 49_152, "implement": 65_536, "verify_review": 131_072, "verify_ui": 49_152,
        },
        "pack_stream_hard_bytes": 2_097_152, "p0_p1_omitted_prompt_cap": 50, "epoch_card_max_chars": 4_000,
        "max_epochs_per_task": 3, "allow_write_fresh_reuse": False,
    }
    assert budget.host.model_dump() == {
        "transcript_polling": True, "compact_ceiling_tokens": 500_000,
        "soft_ratio": 0.6, "high_ratio": 0.75, "artifact_default_view": "index",
    }


@pytest.mark.parametrize("section", [
    {"mode": "invalid"}, {"mode": False}, {"shadow_cut_rate_warn": True},
    {"pressure_ratio": {"critical": True}}, {"pressure_ratio": {"recovery": 0}},
    {"pressure_ratio": {"critical": 1.1}}, {"pressure_ratio": {"soft": 0.8}},
    {"proxy_history_bytes": {"soft": True}}, {"proxy_history_bytes": {"high": 2}},
    {"worker": {"prompt_bytes_by_role": {"explore": True}}}, {"worker": {"max_epochs_per_task": False}},
    {"worker": {"pack_stream_hard_bytes": 0}}, {"worker": {"epoch_card_max_chars": -1}},
    {"host": {"compact_ceiling_tokens": True}}, {"host": {"compact_ceiling_tokens": 0}},
    {"host": {"high_ratio": True}}, {"host": {"soft_ratio": 0.8}},
])
def test_invalid_budget(section: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        ContextBudgetConfig.model_validate(section)


def test_preferences(paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch) -> None:
    preferences = paths.config_dir / "preferences.yaml"
    preferences.write_text(
        "context_budget:\n  mode: enforce\n  worker: {max_epochs_per_task: 5}\n"
        "  host: {transcript_polling: false, artifact_default_view: raw}\n", encoding="utf-8",
    )
    monkeypatch.setattr("oh_bros.paths.resolve_paths", lambda: paths)
    budget = load_context_budget_config()
    assert budget.mode == "enforce" and budget.worker.max_epochs_per_task == 5
    assert not budget.host.transcript_polling and budget.host.artifact_default_view == "raw"
    preferences.write_text("context_budget: {host: {high_ratio: 1}}", encoding="utf-8")
    partial = load_context_budget_config(paths)
    assert partial.host.high_ratio == 1 and partial.host.soft_ratio == 0.6
    assert partial.worker == ContextBudgetConfig().worker
    for mode in ("off", '"off"'):
        preferences.write_text(f"context_budget:\n  mode: {mode}\n", encoding="utf-8")
        assert load_context_budget_config(paths).mode == "off"


@pytest.mark.parametrize("contents", [
    None, "context_budget: [", "unrelated: 1", "context_budget: []",
    "context_budget: {mode: invalid}", "context_budget: {mode: enforce, worker: {max_epochs_per_task: true}}",
])
def test_preferences_fail_safe(paths: OhBrosPaths, contents: str | None) -> None:
    if contents is not None:
        (paths.config_dir / "preferences.yaml").write_text(contents, encoding="utf-8")
    assert load_context_budget_config(paths) == ContextBudgetConfig()
    assert not (paths.config_dir / ".oh-bros.yaml").exists()


def test_unreadable_preferences(paths: OhBrosPaths) -> None:
    with patch("oh_bros.paths.load_yaml_file", side_effect=PermissionError) as load:
        assert load_context_budget_config(paths) == ContextBudgetConfig()
    load.assert_called_once_with(paths.config_dir / "preferences.yaml")


def test_delivery_and_report_compatibility() -> None:
    delivery = FileDelivery(path="a.py", representation="ranges")
    assert delivery.rendered_bytes == 0 and delivery.content_sha256 is None and delivery.reason is None
    with pytest.raises(ValidationError):
        FileDelivery.model_validate({"path": "a.py", "representation": "invalid"})
    default = ContextObservation()
    assert default.peak_input_tokens is None and default.pressure_state == "unknown"
    assert default.peak_source == default.confidence == default.epoch_action == "none"
    legacy = {"agent_id": "test", "family": "test", "cwd": ".", "exit_code": 0, "duration_s": 1}
    assert ObservedReport.model_validate(legacy).context is None
    context = {
        "prompt_bytes": 42, "prompt_mode": "resume_delta", "peak_input_tokens": 80, "context_size": 100,
        "peak_ratio": 0.8, "peak_source": "dsh_step", "confidence": "per_step_total", "visible_history_bytes": 60,
        "tool_output_bytes": 18, "model_requests_observed": 2, "pressure_state": "high", "epoch_id": 1,
        "epoch_action": "shadow_would_cut", "epoch_reason": "pressure", "workspace_reused": True,
        "requires_context_decision": True, "summary_ref": "summary.json",
    }
    report = ObservedReport.model_validate({**legacy, "context": context})
    assert report.model_dump()["context"] == context


def test_peak_sources() -> None:
    for source in ("claude_assistant", "dsh_step", "acp_context_used", "omp_message", "host_transcript", "history_bytes"):
        assert ContextObservation.model_validate({"peak_source": source}).peak_source == source
    for source in ("codex_turn", "cursor_result"):
        with pytest.raises(ValidationError):
            ContextObservation.model_validate({"peak_source": source})


def test_cursor_and_corruption(paths: OhBrosPaths) -> None:
    identifier = "会话/1"
    cursor = {"offset": 123, "last_step": 5, "file_hash": "a" * 64}
    assert load_conversation_cursor(paths, identifier) == {}
    save_conversation_cursor(paths, identifier, {**cursor, "thinking": "private text", "secret": "private"})
    assert load_conversation_cursor(paths, identifier) == cursor
    assert load_conversation_cursor(paths, "other") == {}
    with patch("oh_bros.storage.host_context.os.replace", side_effect=PermissionError):
        save_conversation_cursor(paths, identifier, {"offset": 999})
    assert load_conversation_cursor(paths, identifier) == cursor
    key = hashlib.sha256(identifier.encode("utf-8")).hexdigest()[:24]
    directory = paths.data_dir / "host_context"
    assert host_context_dir(paths) == directory
    assert "private" not in (directory / f"conv-{key}.json").read_text(encoding="utf-8")
    for prefix in ("conv", "run"):
        (directory / f"{prefix}-{key}.json").write_text("{", encoding="utf-8")
    assert load_conversation_cursor(paths, identifier) == {}
    # Corrupt run checkpoint state MUST force full text (`-1`), never fold to epoch 0 (Phase 1 R2-05).
    assert get_run_checkpoint_epoch(paths, identifier) == -1
    assert get_host_projection_bytes(paths, identifier) == {}


def test_checkpoints_and_projections(paths: OhBrosPaths) -> None:
    assert get_run_checkpoint_epoch(paths, "a") == 0
    record_checkpoint_invalidation(paths, "first", 3, ["a", "b", "b", " "])
    record_checkpoint_invalidation(paths, "first", 3, ["a"])
    assert get_run_checkpoint_epoch(paths, "a") == get_run_checkpoint_epoch(paths, "b") == 1
    record_host_projection_bytes(paths, "a", channel="status", byte_count=len("好".encode("utf-8")))
    record_checkpoint_invalidation(paths, "second", 3, ["a"])
    record_checkpoint_invalidation(paths, "first", 2, ["a"])
    record_checkpoint_invalidation(paths, "first", 3, ["a"])
    for channel, count in (("status", 2), ("artifact", 20), ("hook_inject", 7), ("status", 0), ("artifact", -1)):
        record_host_projection_bytes(paths, "a", channel=channel, byte_count=count)
    assert get_host_projection_bytes(paths, "a") == {"status": 5, "artifact": 20, "hook_inject": 7, "total": 32}
    assert get_host_projection_bytes(paths, "b") == {}
    assert get_run_checkpoint_epoch(paths, "a") == 3
    assert get_run_checkpoint_epoch(paths, "b") == 1
