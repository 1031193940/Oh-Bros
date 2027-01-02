"""Slice 3 integration contracts for prompt delivery, host queries and benchmark evidence."""

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import test_p0_resume_delta_fallback_spec as delta
import test_tool_budget_recovery_api_spec as recovery
import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import bench, cli, runner
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import NormalizedEvent, TaskBrief
from oh_bros.execution.acp_bridge import ACPTransportKey, ACPTurnResult, _env_digest
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.runtime_primitives import ManagedProcess, StdinWriteReceipt
from oh_bros.storage import code_index
from oh_bros.storage.evidence_state import EVIDENCE_STATE_ENV
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import index_source

isolated, worker = phase1.isolated, phase1.worker
ROUND_ENV = "OH_BROS_EVIDENCE_ROUND"
SESSION = "fixture-session"


@pytest.fixture
def lab(tmp_path, monkeypatch):
    for name in (ROUND_ENV, EVIDENCE_STATE_ENV, "OH_BROS_CTX_ARM_DISABLE_COMPOSER"):
        monkeypatch.delenv(name, raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    db = Ledger(paths.db_path)
    agent = bench._seed_agent(db)
    agent.capabilities.append("resume")
    db.save_agent_record(agent)
    repo = tmp_path / "repo"
    phase1.put(repo, "core.py", "def core():\n    return 17\n")
    return SimpleNamespace(paths=paths, repo=repo, db=db, runner=runner)


def _configure(lab, *, evidence=False, prefix=None, index=False, context="shadow"):
    indexing = {"code_index": index, "context_pack_v5": index}
    if prefix is not None:
        indexing["prefix_cache"] = prefix
    preferences = {
        "perf_rollout": {"evidence_delivery": evidence, "usage_v2": False},
        "code_indexing": indexing,
        "context_budget": {"mode": context},
    }
    phase1.put(lab.paths.config_dir, "preferences.yaml", json.dumps(preferences))


def _usage(inputs=100, cached=20, outputs=10):
    return {"type": "turn.completed", "usage": {
        "input_tokens": inputs, "cached_input_tokens": cached, "output_tokens": outputs,
    }}


@pytest.fixture
def transport(worker, monkeypatch):
    """Send the real prompt to the local fixture process and capture the environment before runner wiring."""
    invoke = CodexAdapter.build_invocation
    turns = []

    def build(self, **kw):
        spec = invoke(self, **kw)
        spec.stdin_bytes = kw["prompt_text"].encode()
        before = ACPTransportKey("fixture", str(spec.cwd), _env_digest(spec.env), kw["brief"].access.value, "native", False)
        turns.append((kw["brief"], spec, before))
        return spec

    monkeypatch.setattr(CodexAdapter, "build_invocation", build)
    return turns


def _script(worker, name, *events):
    worker.scripts[name] = "sys.stdin.buffer.read()\n" + "".join(recovery._print_json(ev) for ev in events)


def _prefix_rows(lab):
    return [r for r in lab.db.list_evidence_deliveries("phase1") if r["strategy"] == "S8-C"]


@pytest.mark.parametrize("prefix", [None, True, False, "invalid"])
@pytest.mark.parametrize("evidence", [False, True])
@pytest.mark.parametrize("access", ["read_only", "write"])
@pytest.mark.parametrize("role", ["explore", "implement", "verify_review", "verify_ui"])
def test_prefix_config_matrix(lab, worker, transport, prefix, evidence, access, role):
    _configure(lab, evidence=evidence, prefix=prefix, context="off")
    tid = phase1.task(lab, "matrix", role=role, access=access, files=["core.py"],
                      write_scope=["core.py"] if access == "write" else [])
    _script(worker, "matrix", _usage())
    with patch.object(runner, "create_isolated_evidence_root", wraps=runner.create_isolated_evidence_root) as create:
        result = runner.execute_task(tid, paths=lab.paths)
    assert transport, result.observed.failure_detail
    (_, spec, before), = transport
    (_, prompt, attempt), = worker.turns
    eligible = role not in ("verify_review", "verify_ui")
    active = evidence and access == "write" and eligible
    requested = evidence if prefix is None else prefix is True
    enabled = requested and eligible
    assert (prompt.index("Required Final Response") < prompt.index("Assignment:")) is enabled
    assert ("oh-bros evidence" in prompt) is active
    assert create.call_count == int(active)
    assert (ROUND_ENV in spec.env) is active
    rows = lab.db.list_evidence_deliveries("phase1")
    assert any(r["strategy"] == "context" for r in rows) is active
    assert any(r["strategy"] == "S8-A" for r in rows) is active
    if not active:
        assert EVIDENCE_STATE_ENV not in spec.env
        assert before.env_digest == _env_digest(spec.env)
        assert not (attempt / "context_summary.json").exists()
    usage = lab.db.list_usage_events("phase1")
    assert len(usage) == int(active or requested), result.observed.failure_detail
    receipts = _prefix_rows(lab)
    assert len(receipts) == int(enabled), result.observed.failure_detail
    if enabled:
        receipt, = receipts
        assert receipt["transport_confirmed"] and receipt["delivered_mode"] == "cache_hit"
        assert receipt["source_digest"] == runner._static_prompt_prefix(prompt)[1]
        assert receipt["usage_event_id"] == usage[0]["id"]


@pytest.mark.parametrize("prefs,v5,prefix", [
    (None, True, True),
    ("code_indexing: {prefix_cache: false}", True, False),
    ("code_indexing: {code_index: false, context_pack_v5: false}", False, True),
    ("code_indexing: null", False, False),
    ("code_indexing: {micro_coalescing: true, prefix_cache: true}", False, False),
])
def test_read_only_default_prefix_and_invalid_preference_fallback(lab, worker, transport, prefs, v5, prefix):
    if prefs is not None:
        phase1.put(lab.paths.config_dir, "preferences.yaml", "perf_rollout: {evidence_delivery: true}\n" + prefs)
    else:
        assert not (lab.paths.config_dir / "preferences.yaml").exists()
    tid = phase1.task(lab, "defaults", role="design", files=["core.py"])
    _script(worker, "defaults", _usage())
    with patch.object(runner, "build_context_pack", wraps=runner.build_context_pack) as build:
        result = runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert build.call_args.kwargs["pack_version"] == ("v5" if v5 else "v4")
    assert build.call_args.kwargs["code_index_enabled"] is v5
    assert bool(_prefix_rows(lab)) is prefix
    assert ROUND_ENV not in transport[0][1].env


@pytest.mark.parametrize("evidence", [False, True])
@pytest.mark.parametrize("fault", ["short", "turn.failed", "drift", "missing", "worker_error"])
def test_prefix_requires_clean_cli_delivery(lab, worker, transport, monkeypatch, evidence, fault):
    _configure(lab, evidence=evidence, prefix=True)
    tid = phase1.task(lab, "fault", access="write", write_scope=["core.py"])
    events = [_usage()]
    if fault == "turn.failed":
        events.append({"type": "turn.failed", "error": "worker failed"})
    _script(worker, "fault", *events)
    collect = ManagedProcess.collect_stdin_receipt
    receipts = []

    def faulty_receipt(process):
        receipt = collect(process)
        receipts.append(receipt)
        if fault == "short":
            return replace(receipt, written_bytes=3)
        if fault == "missing":
            return None
        if fault == "drift":
            return replace(receipt, payload_sha256="0" * 64)
        if fault == "worker_error":
            raise OSError("fixture worker failure")
        return receipt

    monkeypatch.setattr(ManagedProcess, "collect_stdin_receipt", faulty_receipt)
    if fault == "worker_error":
        with pytest.raises(OSError, match="fixture worker failure"):
            runner.execute_task(tid, paths=lab.paths)
    else:
        runner.execute_task(tid, paths=lab.paths)
    assert len(receipts) == 1 and receipts[0].completed
    row, = lab.db.list_usage_events("phase1")
    assert row["cached_input_tokens"] == 20 and row["isolation_reason"] is None
    assert not _prefix_rows(lab)
    if evidence:
        summary = phase1.read_json(worker.turns[0][2] / "context_summary.json")
        assert summary["confirmed_manifest"][0]["usage_event_id"] == row["id"]


@pytest.mark.parametrize("terminal", ["turn.completed", "result", "turn_end"])
@pytest.mark.parametrize("last", [None, {"input_tokens": 150}, {"output_tokens": 12}, {"cached_input_tokens": 40}])
def test_latest_codex_terminal_cannot_reuse_old_totals(terminal, last):
    events = [NormalizedEvent(kind="final", raw=_usage()),
              NormalizedEvent(kind="final", raw={"type": terminal, "usage": last})]
    counters, scope, completeness, _ = runner._extract_v2_snapshot(
        events, adapter_kind="codex", semantics=CodexAdapter.usage_semantics,
        is_resume=False, has_cum_wm=False, has_step_wm=False,
    )
    assert scope == "session_cumulative" and completeness == "partial"
    assert counters.get("cached_input_tokens") == (last or {}).get("cached_input_tokens")


def _codex_snapshot(*events):
    return runner._extract_v2_snapshot(
        events, adapter_kind="codex", semantics=CodexAdapter.usage_semantics,
        is_resume=False, has_cum_wm=False, has_step_wm=False,
    )


@pytest.mark.parametrize("values", [
    {"input_tokens": 15, "output_tokens": 4}, {"input_tokens": 15},
    {"cost_usd": 0.5}, {"input_tokens": 0, "output_tokens": 0},
])
def test_codex_nonterminal_usage_is_inconclusive(lab, values):
    event = NormalizedEvent(kind="other", **values)
    counters, scope, completeness, stream = _codex_snapshot(event)
    assert (scope, completeness, stream) == ("session_cumulative", "partial", "usage")
    assert {k: v for k, v in counters.items() if v is not None} == values
    usage, = runner.record_round_usage_v2(lab.db, [event], adapter_kind="codex", run_id="phase1")
    assert usage.completeness == completeness
    arm = dict(total_tokens=100, net_tokens=80, wall_s=5, passed=True, usage_complete=True, dispatch_reconciled=True)
    pair = dict(pair_id="failed", baseline=arm, candidate=dict(arm, usage_complete=usage.completeness == "complete"))
    result = bench.evaluate_code_indexing_paired_experiment([pair], bootstrap_samples=10)
    assert result["verdict"] == "inconclusive"
    assert "failed:candidate:incomplete_or_partial_usage" in result["inconclusive_reasons"]


def test_codex_failed_raw_usage_and_nonterminal_precedence():
    usage = dict(input_tokens=10, output_tokens=4, cached_input_tokens=2, reasoning_output_tokens=1, cost_usd=0.2)
    failed = NormalizedEvent(kind="error", raw={"type": "turn.failed", "usage": usage})
    trailing = NormalizedEvent(kind="other", cached_input_tokens=9)
    earlier = NormalizedEvent(kind="other", input_tokens=1, output_tokens=1)
    for events in ([failed], [earlier, failed, trailing]):
        counters, scope, completeness, stream = _codex_snapshot(*events)
        assert (scope, completeness, stream) == ("session_cumulative", "partial", "usage")
        assert counters == dict(usage, cache_write_tokens=None)
    terminal = NormalizedEvent(kind="final", raw=_usage(), input_tokens=0)
    counters, _, completeness, _ = _codex_snapshot(terminal, failed, trailing)
    assert completeness == "complete" and counters["input_tokens"] == 0 and counters["output_tokens"] == 10
    assert _codex_snapshot(NormalizedEvent(kind="other", raw={"total_cost_usd": 0.4}))[0]["cost_usd"] == 0.4
    assert _codex_snapshot() is None and _codex_snapshot(NormalizedEvent(kind="other")) is None


@pytest.mark.parametrize("with_evidence", [False, True])
@pytest.mark.parametrize("case", ["short", "error", "compact", "session", "epoch", "incomplete", "isolated",
                                  "missing_cached", "missing_usage", "wrong_session", "wrong_epoch", "ok"])
def test_round_requires_one_matching_persisted_delta(lab, with_evidence, case):
    args = (lab.db, "phase1", "edit", 1, 0, TaskBrief(goal="edit"))
    kwargs = dict(prefix_cache_enabled=True, prefix_sha256="a" * 64, prefix_bytes=8)
    scope = (runner._EvidenceRound(*args, [], "tree", 0, [], **kwargs) if with_evidence
             else runner._PrefixCacheRound(*args, **kwargs))
    scope.observe(NormalizedEvent(kind="session_started", session_id=SESSION))
    if case == "epoch":
        scope.epoch += 1
    scope.observe(NormalizedEvent(
        kind="error" if case == "error" else "other", raw={"type": "context_compacted"} if case == "compact" else {},
        session_id="other" if case == "session" else SESSION,
    ))
    if case in {"compact", "error", "session", "epoch"}:
        assert not scope.prefix_cache_enabled
    usage = runner.record_round_usage_v2(
        lab.db, [NormalizedEvent(kind="final", raw=_usage())], adapter_kind="codex", run_id="phase1",
        task_id="edit", attempt=1, session_id="wrong" if case == "wrong_session" else SESSION,
        counter_epoch=int(case == "wrong_epoch"),
    )
    if case == "missing_usage":
        usage.append(usage[0].model_copy(update={"event_id": "never stored"}))
    if case in {"incomplete", "isolated", "missing_cached"}:
        with lab.db._tx(immediate=True) as conn:
            conn.execute("UPDATE usage_events SET completeness=?, isolation_reason=?, cached_input_tokens=?",
                         ("partial" if case == "incomplete" else "complete",
                          "out_of_order" if case == "isolated" else None, None if case == "missing_cached" else 0))
    payload = b"12345678"
    receipt = StdinWriteReceipt(8, 3 if case == "short" else 8, hashlib.sha256(payload).hexdigest(), True, True, True)
    ok = runner._arena_cli_transport_ok("codex", payload.decode(), SimpleNamespace(stdin_bytes=payload), lab.repo, receipt, [])
    assert ok is (case != "short")
    scope.close(usage, transport_ok=ok)
    scope.close(usage, transport_ok=True)
    assert len(_prefix_rows(lab)) == int(case == "ok")


def test_all_turn_watermarks_delta_wrapup_and_fallback(lab, worker, transport, monkeypatch):
    _configure(lab, prefix=True)
    first = phase1.task(lab, "full", role="explore", files=["core.py"])
    _script(worker, "full", _usage(100, 0, 10))
    initial = runner.execute_task(first, paths=lab.paths)
    assert initial.state.value == "succeeded", initial.observed.failure_detail

    def resume(name, size, **options):
        tid = phase1.task(lab, name, role="explore", files=["core.py"], session_mode="resume",
                          resume_session_id=SESSION, **options)
        brief = TaskBrief.model_validate_json(lab.db.get_task(tid)["brief_json"])
        feedback = delta._sized_feedback(brief, tid, size)
        return runner.execute_task(tid, paths=lab.paths, feedback=feedback)

    # Trigger a real wrap-up after the delta emits cumulative usage and hits its strict tool limit.
    invoke = CodexAdapter.build_invocation

    def build(self, **kw):
        if kw["brief"].goal == "delta":
            if "TOOL BUDGET EXHAUSTED" in kw["prompt_text"]:
                _script(worker, "delta", _usage(300, 55, 30))
            else:
                _script(worker, "delta", _usage(200, 40, 20))
                worker.scripts["delta"] += recovery._emit_shell_starts(1)
        return invoke(self, **kw)

    monkeypatch.setattr(CodexAdapter, "build_invocation", build)
    mid = resume("delta", 4096, tool_budget_mode="strict", max_tool_calls=1)
    assert mid.observed.tool_budget.wrapup_completed, mid.observed.failure_detail
    assert len(worker.turns[1][1].encode()) == 4096 and worker.turns[1][1].startswith("## Resume Delta")
    assert "TOOL BUDGET EXHAUSTED" in worker.turns[2][1]
    _script(worker, "fallback", _usage(400, 55, 40))
    final = resume("fallback", 4097, max_tool_calls=25)
    assert final.state.value == "succeeded", final.observed.failure_detail
    assert len(worker.turns) == 4 and "Pre-Hydrated Workspace Context" in worker.turns[3][1]
    rows = lab.db.list_usage_events("phase1")
    assert [r["sequence"] for r in rows] == [1, 2, 3, 4]
    assert [r["cached_input_tokens"] for r in rows] == [0, 40, 15, 0]
    assert "wrapup:1" in rows[2]["event_id"]
    assert lab.db.get_usage_watermark("worker", "codex", SESSION)["sequence"] == 4
    assert [(r["usage_event_id"], r["delivered_mode"]) for r in _prefix_rows(lab)] == [
        (rows[0]["id"], "miss"), (rows[3]["id"], "miss"),
    ]
    for _, _, directory in worker.turns:
        summary = directory / "context_summary.json"
        if summary.exists():
            assert "confirmed_manifest" not in phase1.read_json(summary)


@pytest.mark.parametrize("surface", ["kimi-acp", "kimi-cli", "omp"])
def test_shell_capability_is_checked_before_render(lab, worker, transport, monkeypatch, surface):
    _configure(lab, evidence=True, prefix=True)
    agent = "omp" if surface == "omp" else "kimi-code"
    bench._seed_agent(lab.db, agent)
    adapter = type(runner.get_adapter(agent, paths=lab.paths))
    monkeypatch.setattr(runner, "resolve_sandbox_mode", lambda **kw: (runner.SANDBOX_NATIVE, "fixture"))
    monkeypatch.setattr(adapter, "build_invocation", CodexAdapter.build_invocation)
    base_env = {"PATH": "fixture"}
    monkeypatch.setattr(adapter, "build_env", lambda *a, **kw: dict(base_env))
    acp = recovery._install_fake_acp(monkeypatch, [
        ACPTurnResult(fallback_to_cli=surface == "kimi-cli", exit_code=0, session_id="kimi-session",
                      final_text=recovery._report(), input_tokens=100, cached_input_tokens=20, output_tokens=10),
    ])
    tid = phase1.task(lab, "inspect", agent=agent, access="write", write_scope=["core.py"])
    _script(worker, "inspect", _usage())
    with (
        patch.object(runner, "create_isolated_evidence_root", side_effect=AssertionError("S8-A state created")),
        patch.object(runner, "s8_a_capability_status", wraps=runner.s8_a_capability_status) as check,
    ):
        result = runner.execute_task(tid, paths=lab.paths)
    assert len(acp) == int(agent == "kimi-code"), result.observed.failure_detail
    assert len(transport) == int(surface != "kimi-acp"), result.observed.failure_detail
    assert check.call_args_list[0].kwargs["is_acp"] is (agent == "kimi-code")
    if surface == "kimi-cli":
        assert check.call_count == 2 and not check.call_args.kwargs["is_acp"]
    if surface == "omp":
        assert check.call_args.kwargs["shell_disabled"]
    for call in acp:
        assert "oh-bros evidence" not in call["prompt_text"]
        key = ACPTransportKey(call["binary"], str(call["work_dir"]), _env_digest(call["env"]), "write", "native", False)
        assert key.env_digest == _env_digest(base_env)
    for _, spec, before in transport:
        assert "oh-bros evidence" not in spec.stdin_bytes.decode()
        assert before.env_digest == _env_digest(spec.env)
        assert EVIDENCE_STATE_ENV not in spec.env and ROUND_ENV not in spec.env
    assert lab.db.list_evidence_deliveries("phase1") == []
    if surface == "kimi-acp":
        row, = lab.db.list_usage_events("phase1")
        assert row["counter_stream"] == "acp_usage"


@pytest.mark.parametrize("token", [None, "   "])
def test_cli_requires_round_before_ledger(monkeypatch, capsys, token):
    monkeypatch.delenv(EVIDENCE_STATE_ENV, raising=False)
    monkeypatch.delenv(ROUND_ENV, raising=False)
    if token:
        monkeypatch.setenv(ROUND_ENV, token)
    args = ["evidence", "phase1", "--task", "task", "--path", "core.py"]
    with patch("oh_bros.storage.sqlite_ledger.Ledger", side_effect=AssertionError("unexpected ledger")):
        assert cli.main(args) != 0
        assert "evidence_round_token_required" in capsys.readouterr().err
        monkeypatch.setenv(EVIDENCE_STATE_ENV, "state.json")
        with patch.object(cli, "_evidence_command_isolated", return_value=0) as isolated_cmd:
            assert cli.main(args) == 0
            assert isolated_cmd.call_args.args[1] == "state.json"


@pytest.mark.parametrize("side", ["baseline", "candidate"])
@pytest.mark.parametrize("field,reason", [("usage_complete", "incomplete_or_partial_usage"),
                                           ("dispatch_reconciled", "dispatch_not_reconciled")])
@pytest.mark.parametrize("value", ["missing", None, 1, "true", False])
def test_benchmark_requires_explicit_boolean_proofs(side, field, reason, value):
    arm = dict(total_tokens=100, net_tokens=80, wall_s=5, passed=True, usage_complete=True, dispatch_reconciled=True)
    pair = {"pair_id": "unit", "baseline": arm.copy(), "candidate": arm.copy()}
    if value == "missing":
        del pair[side][field]
    else:
        pair[side][field] = value
    result = bench.evaluate_code_indexing_paired_experiment([pair], bootstrap_samples=10)
    assert result["verdict"] == "inconclusive"
    assert f"unit:{side}:{reason}" in result["inconclusive_reasons"]
    if field == "dispatch_reconciled":
        relaxed = bench.evaluate_code_indexing_paired_experiment(
            [pair], bootstrap_samples=10, require_dispatch_reconciled=False,
        )
        assert not relaxed["inconclusive_reasons"]


def _policy(network="auto"):
    return hashlib.sha256(f'{{"code_index":true,"network_policy":"{network}"}}'.encode()).hexdigest()[:32]


@pytest.fixture
def indexed(lab, monkeypatch):
    _configure(lab, index=True)
    monkeypatch.setattr(index_source.perforce, "detect_p4_workspace", lambda root: None)
    return lab.paths.runs_dir / "phase1"


def test_host_pack_publishes_on_sync_and_cache_hit(lab, worker, indexed):
    brief = TaskBrief(role="explore", files=["core.py"], goal="inspect core", network_policy="scoped")
    for hit in (False, True):
        row, _ = lab.db.prepare_task(
            run_id="phase1", request_id=f"inspect-{hit}", project_root=str(lab.repo), brief=brief,
            agent_id="codex", family="codex", model="flagship-model", effort="high", provider_channel="codex:default",
        )
        with patch.object(runner, "build_context_pack", wraps=runner.build_context_pack) as build:
            result = runner.execute_task(row["task_id"], paths=lab.paths)
        assert result.state.value == "succeeded", result.observed.failure_detail
        assert result.observed.context_pack_cache_hit is hit
        assert build.call_args.kwargs["max_utf8_bytes"] == 32768
        assert build.call_args.kwargs["pack_version"] == "v5"
        with code_index.open_pinned_sealed_snapshot(lab.paths, lab.repo) as pinned:
            assert pinned and pinned[1].coverage == "complete"
            auth = code_index.verify_query_auth(
                lab.paths, indexed, run_id="phase1", expected_root=lab.repo, expected_tree_key=pinned[1].tree_key,
                expected_policy_digest=_policy("scoped"),
            )
        assert auth["tree_key"]
        if not hit:
            code_index.publish_query_auth(lab.paths, indexed, run_id="phase1", project_root=lab.repo, tree_key="stale")


def test_cache_write_failure_delivers_without_artifact_ref(lab, worker, indexed):
    tid = phase1.task(lab, "no-disk", role="explore", files=["core.py"])
    with patch("oh_bros.workspace.context_pack.write_text_atomic", side_effect=OSError("full")) as write:
        result = runner.execute_task(tid, paths=lab.paths)
    assert write.called and result.state.value == "succeeded", result.observed.failure_detail
    assert "def core" in worker.turns[0][1]
    assert not result.observed.context_pack_cache_hit and result.observed.context_pack_ref is None


@pytest.mark.parametrize("grant", ["absent", "short", "wrong_policy", "corrupt", "fresh", "partial_snapshot", "partial_refs"])
def test_delta_renews_only_from_complete_host_snapshot(lab, worker, indexed, grant):
    if grant == "partial_refs":
        phase1.put(lab.repo, "broken.py", "def missing(\n")
    sync = index_source.sync_code_index(
        lab.repo, paths=lab.paths, network_policy="offline" if grant == "partial_snapshot" else "auto",
    )
    assert sync.committed and (sync.source_coverage == "partial") is (grant == "partial_snapshot")
    assert (sync.coverage == "partial") is (grant in {"partial_snapshot", "partial_refs"})
    if grant in {"short", "wrong_policy", "fresh"}:
        code_index.publish_query_auth(
            lab.paths, indexed, run_id="phase1", project_root=lab.repo, tree_key=sync.tree_key,
            policy_digest="other" if grant == "wrong_policy" else _policy(), ttl_s=120 if grant == "short" else 3600,
        )
    elif grant == "corrupt":
        phase1.put(indexed, "query_auth.json", "{")
    tid = phase1.task(lab, "renew", role="explore", session_mode="resume", resume_session_id=SESSION, files=["core.py"])
    with (
        patch.object(runner, "build_context_pack", side_effect=AssertionError("unexpected full pack")),
        patch.object(runner, "open_pinned_sealed_snapshot", wraps=code_index.open_pinned_sealed_snapshot) as opened,
        patch.object(runner, "publish_query_auth", wraps=code_index.publish_query_auth) as publish,
    ):
        result = runner.execute_task(tid, paths=lab.paths, feedback="continue")
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert worker.turns[0][1].startswith("## Resume Delta")
    assert opened.call_count == int(grant != "fresh")
    assert publish.call_count == int(grant not in {"fresh", "partial_snapshot"})
    if grant == "partial_snapshot":
        assert not code_index.query_auth_path(indexed).exists()
    else:
        code_index.verify_query_auth(
            lab.paths, indexed, run_id="phase1", expected_root=lab.repo, expected_tree_key=sync.tree_key,
            expected_policy_digest=_policy(),
        )


def test_isolated_write_copy_never_publishes_host_grant(lab, worker, indexed):
    tid = phase1.task(lab, "isolated", access="write", write_scope=["core.py"])
    result = runner.execute_task(tid, paths=lab.paths)
    assert worker.turns, result.observed.failure_detail
    pack = phase1.read_json(Path(result.observed.context_pack_ref))
    assert pack["code_index_tree_key"] and pack["code_index_root"] != str(lab.repo.resolve())
    assert not code_index.query_auth_path(indexed).exists()


def test_grant_write_failure_does_not_block_execution(lab, worker, indexed):
    tid = phase1.task(lab, "query", role="explore", files=["core.py"])
    with patch.object(runner, "publish_query_auth", side_effect=PermissionError("read-only")) as publish:
        result = runner.execute_task(tid, paths=lab.paths)
    publish.assert_called_once()
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert not code_index.query_auth_path(indexed).exists()


@pytest.mark.parametrize("scenario", ["empty", "mismatch", "rotated", "valid"])
def test_code_query_checks_tree_and_rechecks_grant_without_ledger(lab, indexed, monkeypatch, capsys, scenario):
    sync = index_source.sync_code_index(lab.repo, paths=lab.paths)
    assert sync.committed
    grant = code_index.publish_query_auth(
        lab.paths, indexed, run_id="phase1", project_root=lab.repo,
        tree_key="wrong" if scenario == "mismatch" else sync.tree_key, policy_digest=_policy(),
    )
    if scenario == "empty":
        monkeypatch.setattr(code_index, "verify_query_auth", lambda *a, **kw: {**grant, "tree_key": "   "})
    real_query = code_index.query_sealed_snapshot

    def query(*args, **kwargs):
        result = real_query(*args, **kwargs)
        if scenario == "rotated":
            code_index.publish_query_auth(
                lab.paths, indexed, run_id="phase1", project_root=lab.repo, tree_key=sync.tree_key, policy_digest="changed",
            )
        return result

    token = code_index.encode_code_query_token({"op": "index_stats"})
    with (
        patch("oh_bros.storage.sqlite_ledger.Ledger", side_effect=AssertionError("query opened ledger")),
        patch.object(code_index, "query_sealed_snapshot", side_effect=query) as called,
    ):
        rc = cli.main(["status", "--run-id", "phase1", "--code-query", token, "--json"])
    result = json.loads(capsys.readouterr().out)
    if scenario != "empty":
        assert called.call_args.kwargs["expected_tree_key"] == grant["tree_key"]
        assert called.call_args.kwargs["policy_digest"] == _policy()
    else:
        called.assert_not_called()
    if scenario == "valid":
        assert rc == 0 and result["ok"]
    else:
        assert rc != 0 and not result["ok"]
        assert result["error"] == {
            "empty": "code_query_auth_tree_key_missing", "mismatch": "code_index_tree_mismatch",
            "rotated": "query_auth_policy_mismatch",
        }[scenario]


@pytest.mark.parametrize("v5,section,dropped,expected_gap", [
    (True, "Indexed 1-Hop References", "reverse_callers", 0),
    (True, "Baseline", "baseline", 0),
    (True, "Targeted Code Excerpts", "file_bodies", 1),
    (False, "1-Hop Reverse Callers", "reverse_callers", 1),
])
def test_composer_coverage_gap_tracks_required_bodies(lab, worker, monkeypatch, v5, section, dropped, expected_gap):
    _configure(lab, index=v5)
    monkeypatch.setattr(index_source.perforce, "detect_p4_workspace", lambda root: None)
    tid = phase1.task(lab, "inspect", role="explore", files=["core.py"])
    build = runner.build_context_pack

    def oversized_section(**kwargs):
        pack = build(**kwargs)
        assert not pack.truncated and kwargs["max_utf8_bytes"] == 32768
        assert pack.pack_version == ("v5" if v5 else "v4")
        text = pack.rendered_markdown + f"\n### {section}\n" + "x" * kwargs["max_utf8_bytes"]
        return pack.model_copy(update={"rendered_markdown": text, "char_count": len(text)})

    monkeypatch.setattr(runner, "build_context_pack", oversized_section)
    with patch.object(runner, "compute_context_gap", wraps=runner.compute_context_gap) as gap:
        result = runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    summary = phase1.read_json(worker.turns[0][2] / "context_summary.json")
    assert summary["trimmed_sections"] == [dropped]
    assert summary["context_gap"] == expected_gap
    assert gap.call_args.kwargs["context_pack_truncated"] is bool(expected_gap)
    assert gap.call_args.kwargs["context_pack_included_count"] == int(dropped != "file_bodies")


def test_blind_pack_preserves_file_identity_only(lab, worker, transport, indexed):
    rel = "src/oh_bros/adapters/codex.py"
    phase1.put(lab.repo, rel, '#### `token = "supersecret"`\ndef example():\n    # codex\n    return "codex"\n')
    _configure(lab, index=True, prefix=True, evidence=True)
    tid = phase1.task(lab, "review", role="verify_review", files=[rel], review_paths=[rel],
                      extra_instructions="# Blind Review Pack\nReview the supplied code.")
    _script(worker, "review", _usage())
    with patch.object(runner, "publish_query_auth", side_effect=AssertionError("blind grant")):
        result = runner.execute_task(tid, paths=lab.paths)
    assert transport, result.observed.failure_detail
    (brief, _, _), = transport
    (_, prompt, directory), = worker.turns
    assert brief.files == [rel]
    assert f"#### `{rel}`" in prompt
    assert '#### `token = "[REDACTED_SECRET]"`' in prompt and "supersecret" not in prompt
    assert '# [REDACTED_AUTHOR]' in prompt and 'return "[REDACTED_AUTHOR]"' in prompt
    assert not code_index.query_auth_path(indexed).exists()
    assert not lab.db.list_evidence_deliveries("phase1")
    summary = phase1.read_json(directory / "context_summary.json")
    assert [item["path"] for item in summary["context_pack_deliveries"]] == [rel]


def test_disabled_arm_cannot_enable_prefix_or_host_index(lab, worker, transport, monkeypatch):
    monkeypatch.setenv("OH_BROS_CTX_ARM_DISABLE_COMPOSER", "1")
    _configure(lab, index=True, prefix=True)
    tid = phase1.task(lab, "disabled", role="explore", files=["core.py"])
    _script(worker, "disabled", _usage())
    with patch.object(runner, "build_context_pack", wraps=runner.build_context_pack) as build:
        result = runner.execute_task(tid, paths=lab.paths)
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert build.call_args.kwargs["max_utf8_bytes"] is None
    assert build.call_args.kwargs["pack_version"] == "v4" and not build.call_args.kwargs["code_index_enabled"]
    assert not lab.db.list_evidence_deliveries("phase1")
    assert lab.db.get_usage_watermark("worker", "codex", SESSION)["sequence"] == 1
    assert not runner._static_prompt_prefix(worker.turns[0][1])[0]
