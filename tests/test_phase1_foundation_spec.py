"""Phase 1 foundation spec tests (R2-02, R2-05, R2-07, R2-09 journal, R2-12)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest

from oh_bros import hooks_cmd
from oh_bros.contracts import (
    NATIVE_PROTOCOL_ACK_V2,
    AccessMode,
    ClaimedReport,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskRole,
    TaskState,
)
from oh_bros.native_verify import (
    cleanup_native_read_workspace,
    finalize_pending_native_recovery,
    prepare_native_read_workspace,
    stage_native_ack_rollback_recovery,
    verify_native_read_workspace,
)
from oh_bros.paths import (
    OhBrosPaths,
    ensure_cache_dir,
    ensure_state_dirs,
    host_config_lock,
    validate_lexical_dir_safe,
)
from oh_bros.quality.review_orchestrator import resolve_expected_read_roots
from oh_bros.sandbox_rules import (
    STOP_DISPATCH_CONTROL_NAME,
    diff_critical_host_metadata,
    is_authorized_stop_dispatch_transition,
    read_stop_dispatch_record,
    snapshot_critical_host_metadata,
)
from oh_bros.setup_cmd import run_clean, run_uninstall
from oh_bros.storage.artifacts import (
    MARKDOWN_PROJECTION_MAX_INDEX_JSON_BYTES,
    MARKDOWN_PROJECTION_MAX_SECTIONS,
    build_sharded_markdown_projection,
    cap_native_credential_json,
    index_artifact_file,
    is_sensitive_artifact,
)
from oh_bros.storage.dispatch_journal import (
    append_dispatch_event,
    build_expected_dispatches,
    dispatch_journal_path,
    has_unresolved_unknown_dispatch,
    read_dispatch_journal,
)
from oh_bros.storage.host_context import (
    FORCE_FULL_CHECKPOINT_EPOCH,
    get_run_checkpoint_epoch,
    is_run_checkpoint_force_full,
    load_conversation_cursor,
    mark_runs_poll_status,
)
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.task_ops import prepare_dag_operation
from oh_bros.ui import service as ui_service


def _make_paths(tmp_path: Path) -> OhBrosPaths:
    data = tmp_path / "data"
    cfg = tmp_path / "config"
    cache = tmp_path / "cache"
    return OhBrosPaths(
        data_dir=data,
        config_dir=cfg,
        cache_dir=cache,
        db_path=data / "oh-bros.sqlite",
        runs_dir=data / "runs",
        default_worktree_root=cache / "wt",
        global_plugin_dir=tmp_path / "plugin",
        raw_cache_dir=cache,
    )


def test_dispatch_journal_monotonic_reconcile_and_sensitive_block(tmp_path: Path) -> None:
    run_dir = tmp_path / "run-j1"
    ev1 = append_dispatch_event(
        run_dir, run_id="run-j1", task_id="t-aaaaaaaaaa", attempt=1, state="intent", transport="native_ack"
    )
    ev2 = append_dispatch_event(
        run_dir,
        run_id="run-j1",
        task_id="t-aaaaaaaaaa",
        attempt=1,
        state="pre_dispatch_abort",
        dispatch_id=ev1["dispatch_id"],
        reason="unmet_dep",
    )
    ev3 = append_dispatch_event(
        run_dir, run_id="run-j1", task_id="t-aaaaaaaaaa", attempt=2, state="intent", transport="native_ack"
    )
    ev4 = append_dispatch_event(
        run_dir,
        run_id="run-j1",
        task_id="t-aaaaaaaaaa",
        attempt=2,
        state="sent",
        dispatch_id=ev3["dispatch_id"],
    )
    assert [ev1["sequence"], ev2["sequence"], ev3["sequence"], ev4["sequence"]] == [1, 2, 3, 4]
    entries, corrupt = read_dispatch_journal(run_dir)
    assert corrupt == 0 and len(entries) == 4
    reconciled = build_expected_dispatches(run_dir)
    assert reconciled["certifiable"] is True
    assert len(reconciled["expected_sent"]) == 1
    assert len(reconciled["aborted_pre_dispatch"]) == 1
    assert not has_unresolved_unknown_dispatch(run_dir, task_id="t-aaaaaaaaaa")
    assert is_sensitive_artifact(dispatch_journal_path(run_dir))

    # Unknown dispatch blocks certification and re-claim
    append_dispatch_event(
        run_dir, run_id="run-j1", task_id="t-aaaaaaaaaa", attempt=2, state="unknown", reason="crash_ambiguous"
    )
    assert has_unresolved_unknown_dispatch(run_dir, task_id="t-aaaaaaaaaa")
    assert build_expected_dispatches(run_dir)["certifiable"] is False


def test_lossless_native_credential_serializer_and_dag_preflight(tmp_path: Path) -> None:
    payload = {
        "ok": True,
        "run_id": "run-cred",
        "task_id": "t-1234567890",
        "executor": "native",
        "agent": "native:research",
        "state": "running",
        "revision": 2,
        "attempt": 1,
        "protocol_version": NATIVE_PROTOCOL_ACK_V2,
        "lease_token": "tok_" + "a" * 40,
        "expected_attempt": 1,
        "expected_revision": 2,
        "worktree_path": str(tmp_path / ("deep_" * 20) / "readonly-src-abcdef"),
        "view_kind": "readonly_source",
        "view_id": "readonly-src-abcdef",
        "state_digest": "f" * 64,
        "note": "x" * 5000,
        "next_step": "y" * 5000,
    }
    raw = cap_native_credential_json(payload)
    assert len(raw.encode("utf-8")) <= 4096
    parsed = json.loads(raw)
    for key in (
        "lease_token",
        "expected_attempt",
        "expected_revision",
        "worktree_path",
        "view_kind",
        "view_id",
        "state_digest",
        "protocol_version",
    ):
        assert parsed[key] == payload[key]

    # Oversized core must fail closed
    with pytest.raises(ValueError, match="native_credential_core_exceeds_cap"):
        cap_native_credential_json({**payload, "worktree_path": "p" * 4500})

    # DAG preflight fails with zero created tasks when aggregate credential core exceeds 4 KiB
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    project = tmp_path / "proj"
    project.mkdir()
    slices = [
        {
            "slice_id": f"slice-{i:03d}-long-identifier-name",
            "goal": f"Goal {i}",
            "summary": f"切片任务摘要编号{i:03d}测试",
            "role": "implement",
            "access": "write",
            "risk": "low",
            "write_scope": [f"src/f{i}.py"],
            "acceptance_criteria": [{"id": f"AC-{i}", "text": "ok", "check": "pytest -q"}],
        }
        for i in range(45)
    ]
    slice_order = [s["slice_id"] for s in slices]
    plan = {
        "run_id": "run-dag-cap",
        "project_root": str(project),
        "objective": "Test DAG cap",
        "wave_count": 1,
        "max_parallelism": 4,
        "stage1_slices": slices,
    }
    res = json.loads(prepare_dag_operation(plan, slice_order, paths=paths))
    assert res["ok"] is False
    assert "native_credential_budget_exceeded" in res["error"]
    ledger = Ledger(paths.db_path)
    assert ledger.list_tasks("run-dag-cap") == []


def test_sharded_markdown_projection_dual_caps(tmp_path: Path) -> None:
    sections = [
        (f"中文标题章节-{i:03d}-\"quotes\"-\\escape\\-" + "很长标题" * 10, f"```python\nx = {i}\n```")
        for i in range(95)
    ]
    manifest = build_sharded_markdown_projection(tmp_path, "code_context.abcd1234", sections)
    assert manifest["acyclic"] is True
    assert manifest["volume_count"] >= 2
    for vol in manifest["volumes"]:
        assert vol["total_sections"] <= MARKDOWN_PROJECTION_MAX_SECTIONS
        assert vol["index_json_bytes"] <= MARKDOWN_PROJECTION_MAX_INDEX_JSON_BYTES
        assert vol["sections_truncated"] is False
        idx = index_artifact_file(Path(vol["path"]), max_json_bytes=MARKDOWN_PROJECTION_MAX_INDEX_JSON_BYTES)
        assert not idx.get("sections_truncated")


def test_readonly_source_view_protocol_v2_and_review_root_binding(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    project = tmp_path / "proj"
    project.mkdir()
    (project / "app.py").write_text("def hello():\n    return 1\n", encoding="utf-8")

    ledger = Ledger(paths.db_path)
    brief = TaskBrief(
        role=TaskRole.EXPLORE,
        access=AccessMode.READ_ONLY,
        goal="Inspect app",
        summary="只读源码探索任务测试",
        protocol_version=NATIVE_PROTOCOL_ACK_V2,
    )
    task, _ = ledger.prepare_task(
        run_id="run-ro",
        request_id="req-ro",
        project_root=str(project),
        brief=brief,
        agent_id="native:research",
        family="google",
        model="host-default",
        effort=None,
    )
    run = ledger.get_run("run-ro")
    assert run is not None
    prepared = prepare_native_read_workspace(task, run, brief, ledger=ledger, paths=paths)
    assert prepared["view_kind"] == "readonly_source"
    assert Path(prepared["worktree_path"]).name.startswith("readonly-src-")
    binding = verify_native_read_workspace(
        ledger.get_task(task["task_id"]), run, brief, ledger=ledger, paths=paths
    )
    assert binding["view_kind"] == "readonly_source"

    # Protocol v2 forbids direct report_submit from prepared state
    result = TaskExecutionResult(
        task_id=task["task_id"],
        run_id="run-ro",
        attempt=1,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done"),
        observed=ObservedReport(agent_id="native:research", family="google", cwd=str(project), exit_code=0, duration_s=0.1),
    )
    with pytest.raises(ConflictError, match="native_ack_required"):
        ledger.submit_native_result(
            result,
            lease_token=task["lease_token"],
            expected_attempt=task["expected_attempt"],
            expected_revision=task["expected_revision"],
        )

    # Ordinary explore readonly_source view (empty review_binding_proof) NEVER counts for blind review roots
    roots_unproven = resolve_expected_read_roots(
        review_target="integration",
        run_row={"integration_worktree": ""},
        project_root=project,
        integration_state_id="git:" + "a" * 40,
        readonly_source_binding=binding,
    )
    assert binding["worktree_path"] not in roots_unproven

    # Cryptographically bound review_binding_proof IS included
    proven_binding = {**binding, "review_binding_proof": "git:" + "a" * 40}
    roots_proven = resolve_expected_read_roots(
        review_target="integration",
        run_row={"integration_worktree": ""},
        project_root=project,
        integration_state_id="git:" + "a" * 40,
        readonly_source_binding=proven_binding,
    )
    assert binding["worktree_path"] in roots_proven

    # Staged a1 -> a2 rollback recovery revokes a1 and publishes a2 cleanly
    claimed = ledger.ack_native_task(
        "run-ro",
        task["task_id"],
        lease_token=task["lease_token"],
        expected_attempt=task["expected_attempt"],
        expected_revision=task["expected_revision"],
    )
    regrant = ledger.release_native_ack_claim("run-ro", task["task_id"], claimed)
    assert regrant["expected_attempt"] == 2
    current = ledger.get_task(task["task_id"])
    assert current is not None
    rebuilt = stage_native_ack_rollback_recovery(
        current, run, brief, ledger=ledger, paths=paths, failed_attempt=1, next_attempt=2, reason="test_rollback"
    )
    assert Path(rebuilt["worktree_path"]).parent.name == "a2"
    assert not Path(prepared["worktree_path"]).exists()
    # Finalize recovery is idempotent once complete
    assert finalize_pending_native_recovery(ledger.get_task(task["task_id"]), run, brief, ledger=ledger, paths=paths)
    cleanup_native_read_workspace(ledger.get_task(task["task_id"]), run, paths)
    assert not Path(rebuilt["worktree_path"]).exists()


def test_hook_raw_text_first_token_scanner_no_fail_open() -> None:
    # Unmanaged prompt fails open
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens("Explore src/app.py cleanly.")
    assert (has_raw, tids, viol) == (False, [], None)

    # Valid leading header token succeeds
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens("[oh-bros task=t-0123456789] inspect files")
    assert has_raw is True and tids == ["t-0123456789"] and viol is None

    # Token inside fenced code block -> violation (no fail-open!)
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens("Hello\n```\n[oh-bros task=t-0123456789]\n```")
    assert has_raw is True and viol is not None

    # Unclosed fence alongside token -> violation
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens("[oh-bros task=t-0123456789]\n```python\nx=1")
    assert has_raw is True and viol is not None

    # Malformed/unclosed token -> violation
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens("[oh-bros task=t-0123456789 missing bracket")
    assert has_raw is True and viol is not None

    # Conflicting tokens -> violation
    has_raw, tids, viol = hooks_cmd._scan_prompt_managed_tokens(
        "[oh-bros task=t-0123456789] [oh-bros task=t-abcdef0123]"
    )
    assert has_raw is True and viol is not None

    # `_payload_task_id` refuses fenced tokens
    assert hooks_cmd._payload_task_id({"prompt": "```\n[oh-bros task=t-0123456789]\n```"}) is None


def test_host_context_pending_backlog_corrupt_and_multi_run_cursor_rollback(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    assert get_run_checkpoint_epoch(paths, "r1") == 0
    assert not is_run_checkpoint_force_full(paths, "r1")

    # Pending & backlog force full text (-1), never fold to 0
    assert mark_runs_poll_status(paths, ["r1"], "pending") is True
    assert get_run_checkpoint_epoch(paths, "r1") == FORCE_FULL_CHECKPOINT_EPOCH
    assert is_run_checkpoint_force_full(paths, "r1") is True
    assert mark_runs_poll_status(paths, ["r1"], "backlog") is True
    assert get_run_checkpoint_epoch(paths, "r1") == FORCE_FULL_CHECKPOINT_EPOCH
    assert mark_runs_poll_status(paths, ["r1"], "ok") is True
    assert get_run_checkpoint_epoch(paths, "r1") == 0

    # Multi-run invalidation failure on 2nd run retains ENTIRE old cursor
    transcript = tmp_path / "transcript.jsonl"
    transcript.write_text(
        json.dumps({"step_index": 1, "type": "PLANNER_RESPONSE", "input_tokens": 100}) + "\n",
        encoding="utf-8",
    )
    hooks_cmd._poll_host_transcript(paths, conversation_id="conv-1", transcript_path=transcript, bound_run_ids=["r1", "r2"])
    old_cursor = load_conversation_cursor(paths, "conv-1")
    assert old_cursor["last_step_index"] == 1

    with transcript.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"step_index": 2, "type": "CHECKPOINT"}) + "\n")

    calls = {"n": 0}
    real_replace = hooks_cmd.os.replace

    def fail_second_run(src: str, dst: str) -> None:
        if "run-" in str(dst):
            calls["n"] += 1
            if calls["n"] == 4:  # pending r1(1), pending r2(2), invalidation r1(3), invalidation r2(4)
                raise PermissionError("simulated 2nd run lock failure")
        real_replace(src, dst)

    with patch("oh_bros.storage.host_context.os.replace", side_effect=fail_second_run):
        res = hooks_cmd._poll_host_transcript(
            paths, conversation_id="conv-1", transcript_path=transcript, bound_run_ids=["r1", "r2"]
        )
    assert res is None
    assert load_conversation_cursor(paths, "conv-1") == old_cursor
    assert is_run_checkpoint_force_full(paths, "r2") is True


def test_paths_lexical_cache_and_stop_dispatch_monitor_and_ui_guard(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    assert paths.data_dir.is_dir() and not paths.cache_dir.exists()
    idx_dir = ensure_cache_dir(paths, subdir="code_index")
    assert idx_dir == paths.cache_dir / "code_index" and idx_dir.is_dir()

    # Reject dotdot and cache/data overlap
    with pytest.raises(ValueError, match="unsafe_lexical_path_dotdot"):
        validate_lexical_dir_safe(tmp_path / "a" / ".." / "b")
    with pytest.raises(ValueError, match="unsafe_cache_root_overlap"):
        validate_lexical_dir_safe(paths.data_dir, forbidden_overlap_roots=(paths.data_dir,))

    # Config lock works cleanly
    with host_config_lock(paths.config_dir):
        pass

    # Stop-dispatch authorized monotonic de-escalation vs tamper/deletion
    proj = tmp_path / "proj"
    proj.mkdir()
    stop_file = paths.data_dir / STOP_DISPATCH_CONTROL_NAME
    before_rec = {"authorized_by": "host", "active": True, "revoked": False, "auth_seq": 1}
    stop_file.write_text(json.dumps(before_rec), encoding="utf-8")
    before_snap = snapshot_critical_host_metadata(project_root=proj, paths=paths)

    after_rec = {"authorized_by": "host", "active": False, "revoked": True, "auth_seq": 2}
    stop_file.write_text(json.dumps(after_rec), encoding="utf-8")
    after_snap = snapshot_critical_host_metadata(project_root=proj, paths=paths)
    assert is_authorized_stop_dispatch_transition(before_rec, after_rec) is True
    assert diff_critical_host_metadata(
        before_snap, after_snap, before_stop_record=before_rec, after_stop_record=read_stop_dispatch_record(paths)
    ) == []

    # Deletion is NEVER authorized
    stop_file.unlink()
    del_snap = snapshot_critical_host_metadata(project_root=proj, paths=paths)
    assert diff_critical_host_metadata(
        before_snap, del_snap, before_stop_record=before_rec, after_stop_record=read_stop_dispatch_record(paths)
    ) == [f"oh_bros:{STOP_DISPATCH_CONTROL_NAME}"]

    # UI preferences save rejects while unconfined worker is active
    with patch("oh_bros.ui.service.active_unconfined_task_ids", return_value=["t-1111111111"]):
        res = ui_service.config_save("preferences", data={"disabled_agents": []}, paths=paths)
        assert res["ok"] is False, res
        assert res.get("active_unconfined_task_ids") == ["t-1111111111"], res
        res2 = ui_service.toggle_disabled("codex", paths=paths)
        assert res2["ok"] is False, res2
        assert res2.get("active_unconfined_task_ids") == ["t-1111111111"], res2


def test_wal_group_safe_uninstall_and_clean_reclaim(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    ensure_cache_dir(paths, subdir="code_index")
    (paths.config_dir / "preferences.yaml").write_text("disabled_agents: []\n", encoding="utf-8")
    db = paths.cache_dir / "code_index" / "index.sqlite"
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("CREATE TABLE t (x INT)")
    conn.execute("INSERT INTO t VALUES (1)")
    conn.commit()
    conn.close()
    # Ensure WAL sidecar exists too
    wal = Path(f"{db}-wal")
    wal.write_bytes(b"wal-bytes")

    # Simulate locked WAL group in cache_dir -> must protect cache_dir, data_dir, config_dir intact!
    with patch("oh_bros.setup_cmd._is_file_exclusively_unlocked", side_effect=lambda p: p != db):
        res = run_uninstall(scope="global", purge=True, paths=paths)
    assert res["ok"] is False
    assert res["purged"] is False
    assert "removed" in res
    assert len(res["pending"]) >= 1
    assert len(res["errors"]) >= 1
    assert db.exists() and wal.exists()
    assert (paths.config_dir / "preferences.yaml").exists()
    assert (paths.cache_dir / ".cleanup_pending").is_file()

    # Once unlocked, `run_clean` reclaims `.cleanup_pending` and the locked cache dir cleanly!
    reclaimed = run_clean(paths=paths)
    assert any(str(paths.cache_dir) in item for item in reclaimed)
    assert not paths.cache_dir.exists()
