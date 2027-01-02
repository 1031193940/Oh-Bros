"""Phase 3 spec tests: CodeIndexingConfig, ContextPackV5 + M*, zero-SQLite S8-A EvidenceReadV2, and ACP closure."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from oh_bros import cli, runner
from oh_bros.contracts import (
    AccessMode,
    CodeIndexingConfig,
    PerfRolloutConfig,
    TaskBrief,
    TaskRole,
    load_code_indexing_config,
    load_code_indexing_config_with_diagnostics,
    load_perf_rollout_config_with_diagnostics,
)
from oh_bros.execution.acp_bridge import ACPTransportKey, ACPTurnResult, _env_digest
from oh_bros.paths import OhBrosPaths, ensure_state_dirs
from oh_bros.quality.context_projection import (
    compute_mandatory_budget_bound,
    worst_case_delivery_notice_bytes,
)
from oh_bros.storage.evidence_state import (
    EVIDENCE_STATE_ENV,
    cleanup_evidence_state_dir,
    create_isolated_evidence_root,
    load_evidence_state_safe,
    parse_evidence_read_v2_strict,
    publish_evidence_state,
    revoke_evidence_state,
    s8_a_capability_status,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.context_pack import DeliveredInterval, build_context_pack
from oh_bros.workspace.project_contract import ProjectContract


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


def test_r2_08_code_indexing_config_isolated_from_perf_rollout_9_fields(tmp_path: Path) -> None:
    # PerfRolloutConfig stays strictly frozen at 9 fields.
    assert len(PerfRolloutConfig.model_fields) == 9
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)

    cfg, diag = load_code_indexing_config_with_diagnostics(paths)
    assert diag is None
    assert (cfg.code_index, cfg.context_pack_v5, cfg.prefix_cache, cfg.micro_coalescing) == (True, True, True, False)
    assert not cfg.model_fields_set
    assert not any(CodeIndexingConfig.disabled().model_dump().values())

    # Corrupt `code_indexing:` fails closed to all-False WITHOUT polluting `PerfRolloutConfig` / `async_integration`!
    for invalid in ("{unknown_bad_key: true}", "null", "{code_index: false, code_index: true}", "{micro_coalescing: true}"):
        (paths.config_dir / "preferences.yaml").write_text(
            f"perf_rollout:\n  async_integration: true\ncode_indexing: {invalid}\n", encoding="utf-8",
        )
        bad_ci, bad_diag = load_code_indexing_config_with_diagnostics(paths)
        assert bad_diag is not None and bad_ci == CodeIndexingConfig.disabled()
        perf, perf_diag = load_perf_rollout_config_with_diagnostics(paths)
        assert perf_diag is None and perf.async_integration is True

    # Valid `code_indexing:` switches load orthogonally
    (paths.config_dir / "preferences.yaml").write_text(
        "code_indexing:\n  code_index: true\n  context_pack_v5: true\n  prefix_cache: false\n  micro_coalescing: false\n",
        encoding="utf-8",
    )
    ok_ci, ok_diag = load_code_indexing_config_with_diagnostics(paths)
    assert ok_diag is None and ok_ci.code_index is True and ok_ci.context_pack_v5 is True and ok_ci.prefix_cache is False


@pytest.mark.parametrize("text,expected", [
    (None, {}), ("", {}), ("# defaults\n", {}), ("{}", {}), ("perf_rollout: {}", {}), ("code_indexing: {}", {}),
    ("code_indexing: {code_index: false}", {"code_index": False}),
    ("code_indexing: {prefix_cache: true}", {"prefix_cache": True}),
    ("code_indexing: {prefix_cache: false, context_pack_v5: false}", {"prefix_cache": False, "context_pack_v5": False}),
    ("null", None), ("[]", None), ("invalid: [", None), ("code_indexing:", None), ("code_indexing: []", None),
    ("code_indexing: {prefix_cache: 'false'}", None), ("code_indexing: {code_index: 1}", None),
    ("code_indexing: {context_pack_v5: null}", None), ("code_indexing: {unknown: true}", None),
    ("code_indexing: {}\ncode_indexing: {}", None), ("other: 1\nother: 2", None),
    ("code_indexing: {prefix_cache: false, prefix_cache: true}", None),
    ("code_indexing: {micro_coalescing: true}", None),
])
def test_code_indexing_loader_matrix(tmp_path, text, expected):
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    if text is not None:
        (paths.config_dir / "preferences.yaml").write_text(text, encoding="utf-8")
    cfg, diag = load_code_indexing_config_with_diagnostics(paths)
    assert cfg == load_code_indexing_config(paths)
    if expected is None:
        assert diag and cfg == CodeIndexingConfig.disabled()
    else:
        assert diag is None and cfg == CodeIndexingConfig(**expected)
        assert cfg.model_fields_set == set(expected)


def test_code_indexing_nonregular_and_read_failure(tmp_path):
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    pref = paths.config_dir / "preferences.yaml"
    pref.mkdir()
    assert load_code_indexing_config(paths) == CodeIndexingConfig.disabled()
    with patch.object(Path, "lstat", side_effect=PermissionError):
        cfg, diag = load_code_indexing_config_with_diagnostics(paths)
    assert diag and cfg == CodeIndexingConfig.disabled()


def test_context_pack_v5_indexed_skeleton_targeted_ranges_and_m_star(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    proj = tmp_path / "proj"
    proj.mkdir()
    # Create a large file (>30 lines) with target function near the bottom + a caller file
    filler = "\n".join(f"def helper_{i}():\n    return {i}" for i in range(40))
    (proj / "big.py").write_text(
        f"{filler}\n\ndef target_compute(alpha: int, beta: int) -> int:\n    return alpha * beta\n",
        encoding="utf-8",
    )
    (proj / "caller.py").write_text(
        "from big import target_compute\n\ndef invoke():\n    return target_compute(3, 4)\n",
        encoding="utf-8",
    )

    brief = TaskBrief(
        role=TaskRole.IMPLEMENT,
        access=AccessMode.WRITE,
        goal="Fix target_compute edge case",
        summary="修复核心计算函数边界问题",
        write_scope=["big.py"],
        files=["caller.py"],
    )
    pack_v5 = build_context_pack(
        work_dir=proj,
        project_root=proj,
        base_commit=None,
        brief=brief,
        contract=ProjectContract(),
        cache_dir=paths.cache_dir / "context_packs",
        max_chars=24_000,
        max_lines_per_file=20,
        pack_version="v5",
        code_index_enabled=True,
        paths=paths,
    )
    assert pack_v5.pack_version == "v5"
    assert pack_v5.code_index_used is True and pack_v5.code_index_generation >= 1
    assert pack_v5.truncated is True
    big_del = next(d for d in pack_v5.deliveries if d.path == "big.py")
    assert big_del.representation == "ranges" and big_del.reason == "v5_targeted_range"
    assert "def target_compute" in pack_v5.rendered_markdown
    assert any(c["file"] == "caller.py" and c["symbol"] == "target_compute" for c in pack_v5.symbol_callers)
    assert "big.py" in pack_v5.delivered_body_files()

    # Cache hit preserves v5 isolation from v4
    pack_v5_hit = build_context_pack(
        work_dir=proj,
        project_root=proj,
        base_commit=None,
        brief=brief,
        contract=ProjectContract(),
        cache_dir=paths.cache_dir / "context_packs",
        max_chars=24_000,
        max_lines_per_file=20,
        pack_version="v5",
        code_index_enabled=True,
        paths=paths,
    )
    assert pack_v5_hit.cache_hit is True and pack_v5_hit.pack_id == pack_v5.pack_id

    # Complete $M^*$ bound accounts for worst-case 3x16 delivery notice + guidance
    notice_max = worst_case_delivery_notice_bytes(256)
    assert notice_max > 12_000
    m_star = compute_mandatory_budget_bound(
        control_bytes=1024, goal_intent_ac_bytes=2048, mandatory_skeleton_bytes=4096
    )
    assert m_star >= 1024 + 2048 + 4096 + notice_max


def test_r2_01_isolated_evidence_state_zero_sqlite_and_capability_bounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    proj = tmp_path / "proj"
    proj.mkdir()
    src_file = proj / "mod.py"
    src_file.write_bytes(b"line1\r\nline2\r\nline3\r\n")

    # Honest S8-A adapter capability bounds
    assert s8_a_capability_status(access="write", role="implement", adapter_kind="kimi_code")[0] is False
    assert s8_a_capability_status(access="write", role="implement", adapter_kind="codex", is_acp=True)[0] is False
    assert s8_a_capability_status(access="write", role="implement", adapter_kind="codex", is_wrapup=True)[0] is False
    assert s8_a_capability_status(access="write", role="implement", adapter_kind="native:self", is_native=True)[0] is False
    assert s8_a_capability_status(access="read_only", role="explore", adapter_kind="codex")[0] is False
    assert s8_a_capability_status(access="write", role="implement", adapter_kind="codex")[0] is True

    # Create isolated temp root strictly outside data/cache/config/project
    state_dir = create_isolated_evidence_root(
        forbidden_roots=(paths.data_dir, paths.cache_dir, paths.config_dir, proj)
    )
    try:
        from oh_bros.workspace.safe_io import read_file_stable_dual_digest

        sr = read_file_stable_dual_digest(proj, proj.resolve(), "mod.py")
        assert sr is not None
        iv = DeliveredInterval(rel_path="mod.py", start_line=1, end_line=3, content_sha256=sr.raw_sha256, ref="pk:mod.py")
        state_path = publish_evidence_state(
            state_dir,
            run_id="run-ev",
            task_id="t-1111111111",
            attempt=1,
            round_id="rnd-1",
            session_key="sess-1",
            counter_epoch=0,
            cursor=1,
            checkpoint_epoch=0,
            tree_key="tree1",
            protected_rules=["frozen.py"],
            confirmed_intervals=[iv.model_dump()],
            snapshot_seq=2,
        )
        raw_state = json.loads(state_path.read_text(encoding="utf-8"))
        for forbidden_key in ("data_dir", "cache_dir", "config_dir", "db_path", "checkpoint_file"):
            assert forbidden_key not in raw_state

        # Worker `oh-bros evidence` uses ZERO sqlite3 / ZERO Ledger / ZERO OH_BROS_DATA_DIR!
        monkeypatch.chdir(proj)
        monkeypatch.setenv(EVIDENCE_STATE_ENV, str(state_path))
        monkeypatch.delenv("OH_BROS_DATA_DIR", raising=False)
        with patch("oh_bros.storage.sqlite_ledger.Ledger", side_effect=AssertionError("ZERO sqlite in worker evidence!")):
            rc = cli.main(["evidence", "run-ev", "--task", "t-1111111111", "--path", "mod.py", "--json"])
        assert rc == 0
        payload_text = capsys.readouterr().out
        parsed = parse_evidence_read_v2_strict(payload_text)
        assert parsed is not None
        assert parsed["delivered_mode"] == "omitted"
        assert parsed["file_sha256"] == sr.raw_sha256
        assert parsed["rendered_sha256"] == sr.rendered_sha256
        assert len(parsed["omitted_intervals"]) == 1

        # Monotonic revocation forces silent full-text fallback with exit 0!
        assert revoke_evidence_state(state_path, reason="compacted") is True
        assert load_evidence_state_safe(state_path) is None
        rc2 = cli.main(["evidence", "run-ev", "--task", "t-1111111111", "--path", "mod.py", "--json"])
        assert rc2 == 0
        parsed2 = parse_evidence_read_v2_strict(capsys.readouterr().out)
        assert parsed2 is not None
        assert parsed2["delivered_mode"] == "full" and parsed2["omitted_intervals"] == []
        assert "line1" in parsed2["text"]
    finally:
        cleanup_evidence_state_dir(state_dir)
        assert not state_dir.exists()


def test_r2_06_acp_warm_pool_digest_and_dual_turn_usage_v2(tmp_path: Path) -> None:
    # ACP warm-pool key stays invariant (no per-round env vars injected!)
    base_env = {"PATH": "/usr/bin", "HOME": str(tmp_path)}
    k1 = ACPTransportKey("kimi", str(tmp_path), _env_digest(base_env), "write", "native", False)
    k2 = ACPTransportKey("kimi", str(tmp_path), _env_digest(dict(base_env)), "write", "native", False)
    assert k1 == k2

    # ACPTurnResult carries cached_input_tokens and reasoning_output_tokens
    turn = ACPTurnResult(input_tokens=1000, cached_input_tokens=None, output_tokens=200, reasoning_output_tokens=50)
    assert turn.cached_input_tokens is None and turn.reasoning_output_tokens == 50

    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(role=TaskRole.IMPLEMENT, access=AccessMode.WRITE, goal="ACP test", summary="ACP双轮记账测试")
    task, _ = ledger.prepare_task(
        run_id="run-acp",
        request_id="req-acp",
        project_root=str(tmp_path),
        brief=brief,
        agent_id="kimi-code",
        family="moonshot",
        model="kimi-k2",
        effort=None,
    )

    # 1. Missing cached_input_tokens -> valid completeness="partial", isolation_reason="acp_cached_tokens_missing", NO watermark bump
    evs_partial = runner.record_acp_round_usage_v2(
        ledger,
        input_tokens=1000,
        cached_input_tokens=None,
        output_tokens=200,
        reasoning_output_tokens=40,
        adapter_kind="kimi-code",
        run_id="run-acp",
        task_id=task["task_id"],
        attempt=1,
        session_id="acp-sess-1",
        round_label="acp_round:0",
    )
    assert len(evs_partial) == 1
    assert evs_partial[0].completeness == "partial"
    assert evs_partial[0].sequence is None
    assert ledger.get_usage_watermark("worker", "kimi-code", "acp-sess-1", 0, "acp_usage") is None
    with ledger._tx() as conn:
        row_partial = conn.execute(
            "SELECT completeness, isolation_reason FROM usage_events WHERE event_id = ?",
            (evs_partial[0].event_id,),
        ).fetchone()
    assert row_partial is not None
    assert row_partial["completeness"] == "partial"
    assert row_partial["isolation_reason"] == "acp_cached_tokens_missing"

    # 2. Wrap-up WITH cached_input_tokens -> completeness="complete" & watermark advances to 1
    evs_complete = runner.record_acp_round_usage_v2(
        ledger,
        input_tokens=500,
        cached_input_tokens=300,
        output_tokens=80,
        adapter_kind="kimi-code",
        run_id="run-acp",
        task_id=task["task_id"],
        attempt=1,
        session_id="acp-sess-1",
        round_label="acp_wrapup:1",
    )
    assert len(evs_complete) == 1
    assert evs_complete[0].completeness == "complete"
    assert evs_complete[0].sequence == 1
    wm = ledger.get_usage_watermark("worker", "kimi-code", "acp-sess-1", 0, "acp_usage")
    assert wm is not None and wm["sequence"] == 1
