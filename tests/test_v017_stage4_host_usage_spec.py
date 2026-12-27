import json
from hashlib import sha256
from types import SimpleNamespace

import pytest

from oh_bros import audit, cli, hooks_cmd
from oh_bros.adapters.antigravity import AntigravityAdapter
from oh_bros.contracts import UsageEvent
from oh_bros.host_usage import (
    build_antigravity_host_usage_event,
    resolve_antigravity_transcript_path,
    sync_antigravity_transcript_usage,
)
from oh_bros.paths import resolve_paths
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace import isolation


@pytest.fixture
def ledger(tmp_path):
    db = Ledger(resolve_paths().db_path)
    for run_id in ("first", "second"):
        db.ensure_run(run_id, str(tmp_path))
    return db


def _row(step, **values):
    return {
        "type": "PLANNER_RESPONSE", "step_index": step, "created_at": f"2026-01-01T00:00:0{step}Z",
        "input_tokens": 20, "cache_read_tokens": 80, "output_tokens": 10, "thinking_tokens": 4, **values,
    }


def _write(tmp_path, *events):
    path = resolve_antigravity_transcript_path("conv", app_data_dir=tmp_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(row) + "\n" for row in events), encoding="utf-8")
    return path


def _sync(ledger, path, run_id="first", **kwargs):
    return sync_antigravity_transcript_usage(
        ledger, run_id=run_id, conversation_id="conv", transcript_path=path, **kwargs,
    )


def _rollout(enabled):
    config = resolve_paths().config_dir
    config.mkdir(parents=True, exist_ok=True)
    (config / "preferences.yaml").write_text(f"perf_rollout:\n  usage_v2: {enabled}\n", encoding="utf-8")


def test_sync_normalization_replay_and_audit(ledger, tmp_path):
    path = _write(tmp_path, _row(3), _row(1, type="CHECKPOINT", thinking_tokens=11))
    assert path == tmp_path / "brain/conv/.system_generated/logs/transcript.jsonl"
    result = _sync(ledger, None, app_data_dir=tmp_path, lifecycle_id="life", phase_id="plan")
    assert result["matched"] == result["recorded_host_usage"] == result["recorded_usage_events"] == 2
    assert result["totals"] == dict(input_tokens=200, cached_input_tokens=160, output_tokens=20,
                                    total_tokens=220, net_tokens=60)
    assert ledger.get_run("first")["lifecycle_id"] == "life"
    rows = ledger.list_host_usage("first")
    assert [r["source"] for r in rows] == ["antigravity_transcript", "antigravity_checkpoint"]
    assert [r["reasoning_output_tokens"] for r in rows] == [4, None]
    call = sha256(b"conv:3:2026-01-01T00:00:03Z:PLANNER_RESPONSE").hexdigest()[:32]
    assert rows[0]["host_call_id"] == call and rows[0]["input_tokens"] == 20
    replay = _sync(ledger, path)
    assert replay["recorded_usage_events"] == 0 and replay["skipped_duplicates"] == 2
    assert replay["totals"] == result["totals"] and len(ledger.list_host_usage("first")) == 2
    events = ledger.list_usage_events("first")
    assert len(events) == 2 and events[0]["event_id"] == f"conv:3:{call}"
    for row in events:
        assert row["sequence"] is None and row["isolation_reason"] is None
        assert (row["source"], row["phase_id"], row["counter_stream"]) == ("host", "plan", "transcript")
        assert (row["input_tokens"], row["total_tokens"], row["net_tokens"]) == (100, 110, 30)

    legacy = audit.compute_run_token_kpis(ledger, "first")
    assert legacy["host_usage_status"] == "available" and legacy["host_attribution_complete"] is True
    ledger.record_usage_event_with_watermark(UsageEvent(
        lifecycle_id="life", phase_id="execute", run_id="first", source="worker", adapter="antigravity",
        session_key="worker", event_id="work", counter_scope="turn_delta", semantics=AntigravityAdapter.usage_semantics,
        input_tokens=5, cached_input_tokens=10, output_tokens=2,
    ))
    report = audit.compute_audit_report(ledger.db_path, run_id="first")
    assert report["ok"] and "lifecycle_token_kpis" not in audit.compute_audit_report(ledger.db_path)
    for kpis in (audit.compute_lifecycle_token_kpis(ledger, "life"), report["lifecycle_token_kpis"]):
        assert kpis["certifiable"] is True and kpis["complete"] is True
        assert (kpis["host_total_tokens"], kpis["worker_total_tokens"]) == (220, 17)
        assert (kpis["total_tokens"], kpis["net_tokens"]) == (237, 67)


def test_inclusive_filters_and_ownership(ledger, tmp_path):
    path = _write(tmp_path, *map(_row, range(6)), _row(3, created_at="bad"), _row(2, created_at=None))
    bounds = dict(after="2026-01-01T08:00:02+08:00", before="2026-01-01T00:00:03Z")
    assert _sync(ledger, path, **bounds, lifecycle_id="L")["matched"] == 2
    with pytest.raises(ConflictError):
        _sync(ledger, path, lifecycle_id="other")
    second = _sync(ledger, path, "second", min_step=1, max_step=3, **bounds)
    assert second["skipped_conflicts"] == 2 and second["totals"]["total_tokens"] == 0
    assert not ledger.list_host_usage("second") and not ledger.list_usage_events("second")
    assert _sync(ledger, path, min_step=0, max_step=1)["recorded_usage_events"] == 2
    assert audit.compute_lifecycle_token_kpis(ledger, "L")["accounted_event_count"] == 4
    for window in (dict(after="bad"), dict(before=""), dict(after=bounds["before"], before=bounds["after"])):
        with pytest.raises(ValueError):
            _sync(ledger, path, **window)


@pytest.mark.parametrize("record_v2", [True, False])
def test_late_lifecycle_binding_rejected_before_mutation(ledger, tmp_path, record_v2):
    path = _write(tmp_path, _row(1), _row(2))
    _sync(ledger, path, max_step=1)
    before = ledger.get_run("first")["lifecycle_id"]
    assert not before
    with pytest.raises(ConflictError, match="^lifecycle_id_usage_split$"):
        _sync(ledger, path, lifecycle_id="late", record_v2=record_v2)
    assert ledger.get_run("first")["lifecycle_id"] == before
    assert len(ledger.list_host_usage("first")) == 1
    assert [row["lifecycle_id"] for row in ledger.list_usage_events("first")] == ["first"]


def test_existing_binding_inconsistent_with_events_blocks_sync_and_poll(ledger, tmp_path):
    _rollout(True)
    path = _write(tmp_path, _row(1), _row(2))
    _sync(ledger, path, max_step=1)
    ledger.set_run_lifecycle_id("first", "different")
    with pytest.raises(ConflictError, match="^lifecycle_id_usage_split$"):
        _sync(ledger, path)
    hooks_cmd._poll_host_transcript(resolve_paths(), conversation_id="conv", transcript_path=path,
                                    bound_run_ids=["first"])
    assert [row["lifecycle_id"] for row in ledger.list_usage_events("first")] == ["first"]


def test_sync_excludes_frozen_unattributed_call(ledger, tmp_path):
    path = _write(tmp_path, _row(1))
    hooks_cmd._poll_host_transcript(resolve_paths(), conversation_id="conv", transcript_path=path,
                                    bound_run_ids=["first", "second"])
    assert ledger.list_host_usage("first")[0]["attribution"] == "unattributed"
    result = _sync(ledger, path, attribution="manual")
    assert result["matched"] == result["skipped_conflicts"] == 1
    assert result["recorded_host_usage"] == result["recorded_usage_events"] == 0
    assert not any(result["totals"].values())
    assert ledger.list_host_usage("first")[0]["attribution"] == "unattributed"
    assert not ledger.list_usage_events()


def test_jsonl_incomplete_invalid_and_trailing_lines(ledger, tmp_path):
    missing = _row(1)
    del missing["cache_read_tokens"]
    path = _write(tmp_path, missing, _row(2, input_tokens=True), _row(3, output_tokens=-1), _row(8, created_at="\ud800"),
                  _row(4, cache_read_tokens="12"), _row(False), _row(-1), _row(5, type="USER"), [])
    with path.open("ab") as stream:
        stream.write(b"{bad}\n" + json.dumps(_row(6, cache_read_tokens=0)).encode() + b"\n" + json.dumps(_row(7)).encode())
    result = _sync(ledger, path)
    assert result["matched"] == 6 and result["skipped_incomplete"] == 5
    assert len(ledger.list_host_usage("first")) == len(ledger.list_usage_events()) == 1
    assert result["totals"]["total_tokens"] == 30


@pytest.mark.parametrize("field,value", [
    ("input_tokens", True), ("cached_input_tokens", None), ("output_tokens", 1.0),
    ("reasoning_output_tokens", -1), ("reasoning_output_tokens", 11),
])
def test_builder_marks_invalid_counters_partial(field, value):
    counts = dict(input_tokens=0, cached_input_tokens=2, output_tokens=10)
    counts[field] = value
    event = build_antigravity_host_usage_event(
        run_id="first", lifecycle_id="L", conversation_id="conv", step_index=0, host_call_id="h", **counts,
    )
    assert event.completeness == "partial"


def test_invalid_sync_arguments(ledger, tmp_path):
    path = _write(tmp_path, _row(1))
    for invalid in ("", " ", ".", "..", "a..b", "c:x", "a/b", "a\\b"):
        with pytest.raises(ValueError):
            resolve_antigravity_transcript_path(invalid, app_data_dir=tmp_path)
    with pytest.raises(ValueError, match="unknown_run"):
        _sync(ledger, path, "missing")
    for args in ({"phase_id": " "}, {"attribution": ""}):
        with pytest.raises(ValueError):
            _sync(ledger, path, **args)
    with pytest.raises(ValueError):
        sync_antigravity_transcript_usage(ledger, run_id="first", conversation_id="..", transcript_path=path)
    with pytest.raises(ValueError):
        _sync(ledger, path.parent)


@pytest.mark.parametrize("field,value", [
    ("lifecycle_id", "bad life"), ("lifecycle_id", "  "), ("lifecycle_id", ""),
    ("conversation_id", "bad conv"), ("phase_id", "bad\tphase"),
])
def test_legacy_sync_rejects_invalid_identifiers_before_binding(ledger, tmp_path, field, value):
    args = dict(conversation_id="conv", phase_id="plan", lifecycle_id="life")
    args[field] = value
    with pytest.raises(ValueError):
        sync_antigravity_transcript_usage(
            ledger, run_id="first", transcript_path=_write(tmp_path, _row(1)), record_v2=False, **args,
        )
    assert not ledger.get_run("first")["lifecycle_id"]
    assert not ledger.list_host_usage("first")


@pytest.mark.parametrize("parent", [True, False])
def test_unsafe_paths(ledger, tmp_path, monkeypatch, parent):
    path = _write(tmp_path, _row(1))
    link = tmp_path / "link"
    try:
        link.symlink_to(path.parent if parent else path, target_is_directory=parent)
    except OSError:  # Windows may restrict symlink creation.
        link = path.parent if parent else path
        monkeypatch.setattr(isolation, "is_reparse_or_symlink", lambda p: p == link)
    with pytest.raises(ValueError):
        _sync(ledger, link / path.name if parent else link, lifecycle_id="L")
    assert not ledger.get_run("first")["lifecycle_id"] and not ledger.list_usage_events()


@pytest.mark.parametrize("enabled", [True, False])
def test_hook_rollout_and_sync_identity(ledger, tmp_path, enabled):
    _rollout(enabled)
    ledger.set_run_lifecycle_id("first", "L")
    path = _write(tmp_path, _row(1), _row(2, cache_read_tokens=None))
    hooks_cmd._poll_host_transcript(resolve_paths(), conversation_id="conv", transcript_path=path, bound_run_ids=["first"])
    assert len(ledger.list_host_usage("first")) == 2
    assert len(ledger.list_usage_events("first", lifecycle_id="L")) == int(enabled)
    assert _sync(ledger, path)["skipped_duplicates"] == int(enabled)
    event, = ledger.list_usage_events()
    assert event["source"] == "host" and event["reasoning_output_tokens"] == 4


def test_hook_explicit_ledger_blocks_legacy_cross_run_conflict(ledger, tmp_path):
    _rollout(True)
    path = _write(tmp_path, _row(1), _row(2))
    _sync(ledger, path, max_step=1, record_v2=False)
    with ledger._tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO host_usage(run_id,host_call_id,created_at) "
            "SELECT 'second',host_call_id,created_at FROM host_usage WHERE run_id='first'"
        )
    hooks_cmd._poll_host_transcript(resolve_paths(), conversation_id="conv", transcript_path=path,
                                    bound_run_ids=["first"], ledger=ledger)
    event, = ledger.list_usage_events()
    assert event["run_id"] == "first" and event["event_id"].startswith("conv:2:")


@pytest.mark.parametrize("checked", [True, False])
@pytest.mark.parametrize("runs,status", [
    (["first", "second"], None), (["first"], {"recorded": False}),
    (["first"], {"recorded": True, "conflict": True}), (["first"], None),
])
def test_hook_injected_writer_attribution_and_conflicts(ledger, tmp_path, runs, status, checked):
    writes, events = [], []

    def write(*args, **kwargs):
        writes.append(kwargs)
        return status

    writer = SimpleNamespace(record_host_usage=write, record_usage_event_with_watermark=events.append)
    if checked:
        writer.record_host_usage_checked = write
        writer.record_host_usage = lambda *args, **kwargs: pytest.fail("bypassed checked writer")
    hooks_cmd._poll_host_transcript(resolve_paths(), conversation_id="conv", transcript_path=_write(tmp_path, _row(0)),
                                    bound_run_ids=runs, ledger=writer)
    assert len(writes) == 1
    assert (writes[0]["attribution"] == "unattributed") == (len(runs) > 1)
    if len(runs) == 1 and status is None:
        assert len(events) == 1 and events[0].lifecycle_id == "first"
    else:
        assert not events


@pytest.mark.parametrize("enabled", [True, False])
def test_cli_sync_and_worker_guard(ledger, tmp_path, capsys, monkeypatch, enabled):
    _rollout(enabled)
    path = _write(tmp_path, _row(1), _row(2))
    args = ["host-usage", "sync", "--run-id", "first", "--conversation", "conv", "--transcript", str(path),
            "--lifecycle-id", "life", "--phase-id", "plan", "--max-step", "1", "--attribution", "manual", "--json"]
    monkeypatch.setenv("OH_BROS_DEPTH", "1")
    assert cli.main(args) == 3 and json.loads(capsys.readouterr().err)["error"] == "recursion_blocked"
    assert not ledger.list_host_usage("first") and not ledger.list_usage_events()
    monkeypatch.delenv("OH_BROS_DEPTH")
    assert cli.main(args) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["ok"] and result["lifecycle_id"] == "life" and result["matched"] == 1
    assert result["recorded_usage_events"] == len(ledger.list_usage_events()) == int(enabled)
    assert ledger.list_host_usage("first")[0]["attribution"] == "manual"
