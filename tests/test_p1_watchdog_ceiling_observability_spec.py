"""Frozen Track 2 (P1) contracts: monotonic watchdog ceilings, completeness gating,
append-only bounded liveness samples, and MCP timeout validation.

New production symbols are resolved at test time so this module still collects cleanly on
baseline `70818f8` and fails RED there for the intended contract reasons.
"""

from __future__ import annotations

import json
import time
from dataclasses import fields as dataclass_fields
from types import SimpleNamespace

import pytest

from oh_bros import mcp_server, ui
from oh_bros.contracts import TaskBrief
from oh_bros.discovery import engine as discovery
from oh_bros.execution import liveness, watchdog
from oh_bros.ui import live_state as live
from test_tier_routing_and_concurrency import _tri_agent

ADDITIVE_DIAGNOSTIC_KEYS = {
    "other_io_delta_bytes",
    "escaped_processes",
    "counters_complete",
    "pids_complete",
    "root_stats_ok",
    "effective_ceiling_s",
}
EXISTING_DIAGNOSTIC_KEYS = {
    "verdict",
    "attribution",
    "phase",
    "state",
    "silent_s",
    "tcp_established",
    "cpu_delta_s",
    "io_delta_bytes",
    "cpu_active",
}
COMPLETENESS_FIELDS = {
    "pids_complete",
    "counters_complete",
    "root_stats_ok",
    "tree_other_io_bytes",
    "escaped_processes",
}


@pytest.fixture
def clock(monkeypatch):
    origin = time.monotonic() + 1
    state = SimpleNamespace(seconds=0.0)
    monkeypatch.setattr(watchdog, "time", SimpleNamespace(monotonic=lambda: origin + state.seconds))
    return state


def _sample(*, reliable=True, tcp=None, io=0, other_io=0, root=0.0, child=0.0,
            counters=True, pids=True, root_ok=True, escaped=0, source="spec"):
    """Build a sample, adding Track 1/2 fields only when the baseline dataclass supports them."""
    cls = liveness.ProcessLivenessSample
    supported = {item.name for item in dataclass_fields(cls)}
    values = {
        "source": source,
        "reliable": reliable,
        "tree_cpu_s": root + child,
        "root_cpu_s": root,
        "tree_io_bytes": io,
        "root_io_bytes": 0,
        "total_processes": 2,
        "active_processes": 2,
        "tcp_established": tcp,
        "worktree_sig": (1, 100, 0),
    }
    optional = {
        "counters_complete": counters,
        "pids_complete": pids,
        "root_stats_ok": root_ok,
        "tree_other_io_bytes": other_io,
        "escaped_processes": escaped,
    }
    values.update({key: value for key, value in optional.items() if key in supported})
    return cls(**values)


def _watch(*, effort="high", reasoning=420, total=2000, **kwargs):
    return watchdog.ActivityWatchdog(total, 300, reasoning, effort=effort, **kwargs)


def _start(wd, clock, seconds=0.0, *, tool=False):
    clock.seconds = seconds
    wd.mark_event(event_type="tool_start" if tool else "other")


# ── Sample completeness defaults ────────────────────────────────────────────


def test_process_liveness_sample_completeness_defaults():
    cls = liveness.ProcessLivenessSample
    names = {item.name for item in dataclass_fields(cls)}
    missing = COMPLETENESS_FIELDS - names
    assert not missing, f"ProcessLivenessSample missing additive fields: {sorted(missing)}"
    sample = cls(source="spec", reliable=True)
    assert sample.pids_complete is True
    assert sample.counters_complete is True
    assert sample.root_stats_ok is True
    assert sample.tree_other_io_bytes == 0
    assert sample.escaped_processes == 0


# ── Effort-scaled buffered active ceiling ───────────────────────────────────


def test_xhigh_buffered_ceiling_scales_to_effective_remote_ceiling(clock):
    wd = _watch(effort="xhigh", dead_reasoning_idle_s=600)
    _start(wd, clock, 10)
    wd.record_sample(_sample(tcp=True))
    clock.seconds = 540
    wd.record_sample(_sample(tcp=True, io=604514))
    clock.seconds = 540.06
    assert wd.check() == (False, ""), "xhigh T2-active wait must not die at 540s"
    clock.seconds = 660
    assert wd.check() == (False, "")
    clock.seconds = 669.5
    assert wd.check() == (False, "")
    clock.seconds = 670.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


def test_max_effort_t2_activity_survives_past_540_until_660(clock):
    wd = _watch(effort="max", dead_reasoning_idle_s=600)
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=True))
    clock.seconds = 540
    wd.mark_stderr("still compiling the module")
    assert wd.check() == (False, ""), "max effort T2 activity must not die at 540s"
    clock.seconds = 659.5
    assert wd.check() == (False, "")
    clock.seconds = 660.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


def test_high_effort_preserves_phase1_540_ceiling(clock):
    wd = _watch(effort="high")
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=True))
    clock.seconds = 539.5
    wd.mark_stderr("progress")
    assert wd.check() == (False, "")
    clock.seconds = 540.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


def test_caller_reasoning_timeout_lifts_buffered_ceiling(clock):
    wd = _watch(effort="high", reasoning=720, dead_reasoning_idle_s=900)
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=True))
    clock.seconds = 540
    wd.mark_stderr("deep reasoning with local work")
    assert wd.check() == (False, ""), "reasoning_timeout_s=720 must lift the buffered ceiling"
    clock.seconds = 719.5
    assert wd.check() == (False, "")
    clock.seconds = 720.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


def test_explicit_buffered_active_ceiling_override_is_respected(clock):
    wd = _watch(effort="xhigh", buffered_active_ceiling_s=200.0, dead_reasoning_idle_s=600)
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=True))
    clock.seconds = 199.5
    wd.mark_stderr("progress")
    assert wd.check() == (False, "")
    clock.seconds = 200.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "active_work_ceiling"


# ── Completeness / spin / dead-reasoning gating ─────────────────────────────


@pytest.mark.parametrize(
    "incomplete",
    [
        pytest.param({"reliable": False}, id="unreliable"),
        pytest.param({"counters": False}, id="counters-incomplete"),
        pytest.param({"pids": False}, id="pids-incomplete"),
    ],
)
def test_incomplete_tcp_probe_falls_back_to_remote_ceiling(clock, incomplete):
    wd = _watch(effort="high")
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=False, **incomplete))
    clock.seconds = 130
    assert wd.check() == (False, ""), "incomplete tcp=False must not trigger dead_reasoning_hang"
    assert wd.state != "suspect"
    assert wd.sampling_cadence_s() == 10.0, "cadence must not tighten on unproven dead reasoning"
    clock.seconds = 140
    assert wd.check() == (False, "")
    clock.seconds = 540
    assert wd.check() == (False, "")
    assert wd.state == "suspect"
    clock.seconds = 550.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "model_wait_no_progress"


@pytest.mark.parametrize(
    "incomplete",
    [
        pytest.param({"root_ok": False}, id="root-stats-missing"),
        pytest.param({"counters": False}, id="counters-incomplete"),
        pytest.param({"pids": False}, id="pids-incomplete"),
    ],
)
def test_incomplete_sample_never_classified_as_tool_spin(clock, incomplete):
    clock.seconds = -1
    wd = _watch(effort="high")
    wd.record_sample(_sample())
    _start(wd, clock, 0, tool=True)
    for tick in range(90):
        clock.seconds = tick
        wd.record_sample(_sample(root=0.25 * (tick + 1), **incomplete))
        assert wd.check() == (False, "")
    clock.seconds = 90
    wd.record_sample(_sample(root=22.75, **incomplete))
    assert wd.verdict is None
    assert wd.check() == (False, ""), "incomplete accounting must never become tool_spin"
    assert wd.verdict != "tool_spin"


def test_other_io_is_diagnostic_only_and_does_not_rearm_t2(clock):
    wd = _watch(effort="high")
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=False, other_io=0))
    for tick in range(10, 121, 10):
        clock.seconds = tick
        wd.record_sample(_sample(tcp=False, other_io=(tick // 10) * 65536))
        if tick < 120:
            assert wd.check() == (False, "")
    clock.seconds = 120
    assert wd.check() == (False, "")
    assert wd.state == "suspect"
    clock.seconds = 129.5
    assert wd.check() == (False, "")
    clock.seconds = 130.5
    assert wd.check() == (True, "idle_timeout")
    assert wd.verdict == "dead_reasoning_hang"
    diag = wd.diagnostics()
    missing = ADDITIVE_DIAGNOSTIC_KEYS - diag.keys()
    assert not missing, f"diagnostics() missing additive keys: {sorted(missing)}"
    assert diag["other_io_delta_bytes"] >= 65536
    assert diag["io_delta_bytes"] == 0


def test_diagnostics_retains_existing_keys_and_exposes_completeness(clock):
    wd = _watch(effort="xhigh")
    _start(wd, clock, 0)
    wd.record_sample(_sample(tcp=True, other_io=0, escaped=0))
    clock.seconds = 10
    wd.record_sample(_sample(tcp=True, other_io=131072, escaped=3))
    diag = wd.diagnostics()
    assert EXISTING_DIAGNOSTIC_KEYS <= diag.keys()
    missing = ADDITIVE_DIAGNOSTIC_KEYS - diag.keys()
    assert not missing, f"diagnostics() missing additive keys: {sorted(missing)}"
    assert diag["other_io_delta_bytes"] == 131072
    assert diag["escaped_processes"] == 3
    assert diag["counters_complete"] is True
    assert diag["pids_complete"] is True
    assert diag["root_stats_ok"] is True
    assert diag["effective_ceiling_s"] > 0


# ── MCP prepare timeout validation (TaskBrief stays legacy-tolerant) ────────


def _prepare(monkeypatch, tmp_path, request_id, **kwargs):
    monkeypatch.setattr(discovery.DiscoveryEngine, "discover", lambda *a, **kw: [_tri_agent()])
    project_root = tmp_path / "project"
    (project_root / "src").mkdir(parents=True)
    (project_root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (project_root / ".oh-bros.yaml").write_text("version: 1\nhydration:\n  mode: none\n", encoding="utf-8")
    return json.loads(mcp_server.oh_bros_prepare(
        run_id="r-p1-timeouts",
        request_id=request_id,
        project_root=str(project_root),
        goal="Validate timeout bounds",
        tier="fast",
        **kwargs,
    ))


@pytest.mark.parametrize(
    ("param", "value"),
    [
        ("timeout_s", 0),
        ("timeout_s", -1),
        ("tool_idle_timeout_s", 0),
        ("tool_idle_timeout_s", -5),
        ("reasoning_timeout_s", 0),
        ("reasoning_timeout_s", -1),
    ],
)
def test_prepare_rejects_non_positive_timeouts(tmp_path, monkeypatch, param, value):
    result = _prepare(monkeypatch, tmp_path, f"bad-{param}-{value}", **{param: value})
    assert result.get("ok") is False, result
    assert str(result.get("error", "")).strip()


def test_prepare_accepts_positive_timeouts(tmp_path, monkeypatch):
    result = _prepare(monkeypatch, tmp_path, "good-timeouts")
    assert result.get("ok") is True, result


def test_legacy_taskbrief_json_with_zero_reasoning_timeout_still_parses():
    payload = json.dumps({
        "goal": "legacy persisted task",
        "reasoning_timeout_s": 0,
    })
    brief = TaskBrief.model_validate_json(payload)
    assert isinstance(brief.reasoning_timeout_s, int)
    assert brief.reasoning_timeout_s >= 0


# ── Bounded append-only liveness samples ────────────────────────────────────


def _tracker(directory):
    return live.LiveActivityTracker(
        directory,
        run_id="run",
        task_id="task",
        attempt=1,
        agent_id="codex",
        family="openai",
        throttle_s=600,
    )


def test_liveness_samples_symbols_are_exported():
    assert getattr(live, "LIVENESS_SAMPLES_FILENAME", None) == "liveness_samples.jsonl"
    assert getattr(ui, "LIVENESS_SAMPLES_FILENAME", None) == "liveness_samples.jsonl"
    assert callable(getattr(live, "read_liveness_samples", None))
    assert callable(getattr(ui, "read_liveness_samples", None))
    assert callable(getattr(live.LiveActivityTracker, "record_liveness_sample", None))


def test_liveness_samples_sliding_window_keeps_latest_and_redacts(tmp_path):
    tracker = _tracker(tmp_path)
    record = getattr(tracker, "record_liveness_sample", None)
    assert callable(record), "LiveActivityTracker.record_liveness_sample is missing"
    for number in range(1, 601):
        record({"n": number, "token": f"sk-live-{number}"})

    path = tmp_path / live.LIVENESS_SAMPLES_FILENAME
    assert path.is_file()
    text = path.read_text(encoding="utf-8")
    lines = [line for line in text.splitlines() if line.strip()]
    assert 0 < len(lines) <= 512, f"liveness sample file is not bounded: {len(lines)} lines"
    rows = [json.loads(line) for line in lines]
    assert rows[-1]["n"] == 600, "sliding window must retain the latest sample"
    assert "sk-live-" not in text, "liveness samples must redact secrets"

    reader = getattr(live, "read_liveness_samples", None)
    assert callable(reader)
    recent = list(reader(tmp_path, limit=10))
    assert len(recent) <= 10
    assert 600 in [row.get("n") for row in recent]

    state = live.read_live_state(tmp_path)
    assert isinstance(state, dict)
    for key, value in state.items():
        if any(token in key.casefold() for token in ("liveness", "history", "sample")):
            assert not isinstance(value, list), f"live_state.json must not accumulate '{key}' history"
    if isinstance(state.get("liveness"), dict):
        assert not any(isinstance(value, list) for value in state["liveness"].values())
    assert (tmp_path / live.LIVE_STATE_FILENAME).stat().st_size < 10_000


def test_liveness_samples_byte_bound_trims_oldest_and_keeps_latest(tmp_path):
    tracker = _tracker(tmp_path)
    for number in range(1, 201):
        tracker.record_liveness_sample({"n": number, "pad": "x" * 2048})

    path = tmp_path / live.LIVENESS_SAMPLES_FILENAME
    raw = path.read_bytes()
    assert len(raw) <= live._LIVENESS_SAMPLES_MAX_BYTES, f"byte budget exceeded: {len(raw)} bytes"
    lines = [line for line in raw.decode("utf-8").splitlines() if line.strip()]
    assert 0 < len(lines) <= live._LIVENESS_SAMPLES_KEEP_LINES
    assert json.loads(lines[-1])["n"] == 200, "byte-bounded trim must retain the latest sample"


class _LeakyValue:
    def __str__(self) -> str:
        return "Authorization: Bearer sk-leak-test"


def test_liveness_samples_redact_custom_objects_and_secret_keys(tmp_path):
    tracker = _tracker(tmp_path)
    tracker.record_liveness_sample({
        "custom": _LeakyValue(),
        "Authorization: Bearer sk-key-leak": "value",
        "nested": {_LeakyValue(): _LeakyValue()},
    })

    text = (tmp_path / live.LIVENESS_SAMPLES_FILENAME).read_text(encoding="utf-8")
    assert "sk-leak-test" not in text, "custom __str__ output must be redacted before serialization"
    assert "sk-key-leak" not in text, "secret-looking dictionary keys must be redacted"
    rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    assert rows
    row = rows[-1]
    assert isinstance(row["custom"], str)
    assert "[REDACTED]" in row["custom"]
    assert "[REDACTED]" in row["nested"], "nested dictionary keys must be redacted"


def test_transient_root_stats_failure_does_not_fabricate_spin(clock):
    clock.seconds = -1
    wd = _watch(effort="high")
    _start(wd, clock, 0, tool=True)
    # `win32_job` keeps tree CPU accurate while root stats are transiently unavailable.
    wd.record_sample(_sample(source="win32_job", root=10.0, child=0.0))
    clock.seconds = 90
    assert wd.check() == (False, "")
    assert wd.suspect_since is not None

    clock.seconds = 95
    wd.record_sample(_sample(source="win32_job", root=0.0, child=10.0, root_ok=False))
    clock.seconds = 99
    wd.record_sample(_sample(source="win32_job", root=10.0, child=0.0, root_ok=True))

    diag = wd.diagnostics()
    assert diag["root_stats_ok"] is True
    assert diag["cpu_delta_s"] == 0.0, "recovery must not fabricate a phantom root-CPU delta"
    assert wd.spin_started_at is None
    assert wd.suspect_since is not None, "recovered root stats must not clear the suspect window"
    assert wd.check() == (False, "")
    assert wd.verdict != "tool_spin"


def test_source_switch_is_a_fresh_baseline_without_phantom_t2_spikes(clock):
    clock.seconds = 0
    wd = _watch(effort="high")
    _start(wd, clock, 0, tool=True)
    wd.record_sample(_sample(source="win32_job", root=100.0, io=1_000_000, other_io=1_000))
    baseline_t2 = wd.last_t2_at

    clock.seconds = 10
    wd.record_sample(_sample(source="win32_snapshot", root=200.0, io=2_000_000, other_io=2_000))
    diag = wd.diagnostics()
    assert diag["cpu_delta_s"] == 0.0
    assert diag["io_delta_bytes"] == 0
    assert diag["other_io_delta_bytes"] == 0
    assert wd.last_t2_at == baseline_t2, "source switch must not count as T2 progress"

    clock.seconds = 20
    wd.record_sample(_sample(source="win32_job", root=300.0, io=3_000_000, other_io=3_000))
    diag = wd.diagnostics()
    assert diag["cpu_delta_s"] == 0.0
    assert diag["io_delta_bytes"] == 0
    assert diag["other_io_delta_bytes"] == 0
    assert wd.last_t2_at == baseline_t2
    assert wd.spin_started_at is None
    assert wd.verdict != "tool_spin"


# ── Round-2 regression: prev_desc baseline after transient root-stats failure ─


def test_transient_root_stats_failure_keeps_descendant_delta_against_valid_baseline(clock):
    """S2 `root_stats_ok=False` must not become a 0.0 root baseline for S3's `prev_desc`."""
    clock.seconds = -1
    wd = _watch(effort="high")
    _start(wd, clock, 0, tool=True)
    # S1: trustworthy baseline root=10.0, tree=10.0.
    wd.record_sample(_sample(source="win32_job", root=10.0, child=0.0))
    # S2: transient root-stats failure reports root=0.0 while tree=10.5 stays accurate.
    clock.seconds = 10
    wd.record_sample(_sample(source="win32_job", root=0.0, child=10.5, root_ok=False))
    clock.seconds = 20
    baseline_t2 = wd.last_t2_at
    # S3: recovery. prev_desc must use S1's valid root (10.5 - 10.0 = 0.5), so descendant
    # progress is (15.8 - 10.3) - 0.5 = 5.0 rather than being masked as a root-only spin.
    wd.record_sample(_sample(source="win32_job", root=10.3, child=5.5, root_ok=True))

    diag = wd.diagnostics()
    assert diag["root_stats_ok"] is True
    # `cpu_delta_s` is the tree-CPU delta: 15.8 - 10.5 = 5.3 (not the 0.3 root-only delta).
    assert diag["cpu_delta_s"] == pytest.approx(5.3)
    assert wd.spin_started_at is None, "descendant CPU progress (5.0s) must not be misread as root spin"
    assert wd.last_t2_at > baseline_t2, "real descendant CPU progress must re-arm T2"
    assert wd.verdict != "tool_spin"


# ── Round-2 regression: sensitive-key and nested redaction ──────────────────


def test_liveness_samples_redact_sensitive_keys_and_nested_update_liveness(tmp_path):
    tracker = _tracker(tmp_path)
    tracker.record_liveness_sample({
        "api_key": "raw-secret-999",
        "authorization": "Basic dXNlcjpwYXNz",
        "password": "hunter2",
        "note": "kept",
    })

    text = (tmp_path / live.LIVENESS_SAMPLES_FILENAME).read_text(encoding="utf-8")
    for leaked in ("raw-secret-999", "dXNlcjpwYXNz", "hunter2"):
        assert leaked not in text, f"sensitive-key value leaked: {leaked}"
    row = json.loads(text.splitlines()[-1])
    assert row["api_key"] == row["authorization"] == row["password"] == "[REDACTED]"
    assert row["note"] == "kept"

    tracker.update_liveness({
        "telemetry": {"api_key": "nested-secret-42", "status": "ok"},
        "history": [{"password": "nested-hunter2", "n": 1}],
    }, force_flush=True)
    state = live.read_live_state(tmp_path)
    assert state is not None
    assert state["liveness"]["telemetry"]["api_key"] == "[REDACTED]"
    assert state["liveness"]["telemetry"]["status"] == "ok"
    assert state["liveness"]["history"][0]["password"] == "[REDACTED]"
    persisted = (tmp_path / live.LIVE_STATE_FILENAME).read_text(encoding="utf-8")
    assert "nested-secret-42" not in persisted and "nested-hunter2" not in persisted


# ── Round-2 regression: 512-line trim hysteresis ────────────────────────────


def test_liveness_samples_trim_hysteresis_keeps_301_small_rows_and_trims_oversized_window(tmp_path):
    tracker = _tracker(tmp_path)
    path = tmp_path / live.LIVENESS_SAMPLES_FILENAME
    for number in range(1, 302):
        tracker.record_liveness_sample({"n": number})

    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(lines) == 301, "301 small rows must not be prematurely trimmed to the 256-line floor"
    assert json.loads(lines[-1])["n"] == 301

    # Simulate a window that grew past the 512-line ceiling before the next append observes it.
    with path.open("a", encoding="utf-8") as stream:
        for number in range(302, 600):
            stream.write(json.dumps({"n": number}) + "\n")
    assert len(path.read_text(encoding="utf-8").splitlines()) == 599

    tracker.record_liveness_sample({"n": 600})
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert 0 < len(lines) <= live._LIVENESS_SAMPLES_KEEP_LINES
    assert len(lines) == live._LIVENESS_SAMPLES_KEEP_LINES
    assert json.loads(lines[-1])["n"] == 600


# ── Round-3 regression: root and descendant deltas share one timestamp window ─


def test_recovery_root_and_descendant_deltas_share_last_valid_interval(clock):
    """S1(10/10) -> S2(15/0, root_ok=False) -> S3(19/15, root_ok=True) must not fabricate spin."""
    clock.seconds = -1
    wd = _watch(effort="high")
    _start(wd, clock, 0, tool=True)
    # S1: trustworthy baseline, tree=10.0 root=10.0 descendant=0.0.
    wd.record_sample(_sample(source="win32_job", root=10.0, child=0.0))
    # S2: transient root-stats miss reports root=0.0 while tree=15.0 stays accurate.
    clock.seconds = 10
    wd.record_sample(_sample(source="win32_job", root=0.0, child=15.0, root_ok=False))
    clock.seconds = 20
    baseline_t2 = wd.last_t2_at
    # S3: recovery, tree=19.0 root=15.0. Over the shared [S1, S3] window
    # delta_root=5.0 and delta_descendant=4.0, so this is NOT root-only spin.
    wd.record_sample(_sample(source="win32_job", root=15.0, child=4.0, root_ok=True))

    diag = wd.diagnostics()
    assert diag["root_stats_ok"] is True
    assert diag["cpu_delta_s"] == pytest.approx(4.0), "tree delta stays prev->cur (19.0 - 15.0)"
    assert wd.spin_started_at is None, "descendant CPU progress must not be misread as root spin"
    assert wd.last_t2_at > baseline_t2, "real descendant CPU progress must re-arm T2"
    assert wd.verdict != "tool_spin"
    assert wd._last_valid_root_baseline == ("win32_job", 15.0, 4.0)

    # A source switch changes the accounting domain: the shared baseline must reset.
    clock.seconds = 30
    wd.record_sample(_sample(source="win32_snapshot", root=2.0, child=0.0))
    assert wd._last_valid_root_baseline == ("win32_snapshot", 2.0, 0.0)
    assert wd.spin_started_at is None
