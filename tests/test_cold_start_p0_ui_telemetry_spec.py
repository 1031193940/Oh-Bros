"""P0-6 UI telemetry honesty: backend phase-timing projection and string clamping."""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from oh_bros.ui import service

ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_HTML = ROOT / "src" / "oh_bros" / "assets" / "ui" / "dashboard.html"
MONITOR_TSX = ROOT / "frontend" / "src" / "Monitor.tsx"


class _LedgerStub:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.calls: list[str] = []

    def get_attempt_phases(self, task_id: str) -> list[dict[str, Any]]:
        self.calls.append(task_id)
        return self.rows


def _view(rows: list[dict[str, Any]]) -> SimpleNamespace:
    return SimpleNamespace(ledger=_LedgerStub(rows))


def test_normalize_phase_timings_projects_p0_6_fields() -> None:
    normalized = service._normalize_phase_timings(
        {
            "baseline_s": "1.25",
            "spawn_s": 2,
            "output_buffered": "true",
            "agent_transport": "  acp  ",
            "pool_miss_reason": "  pool_empty  ",
        }
    )
    assert normalized == {
        "baseline_s": 1.25,
        "spawn_s": 2.0,
        "output_buffered": True,
        "agent_transport": "acp",
        "pool_miss_reason": "pool_empty",
    }


def test_normalize_phase_strings_reject_empty_non_strings_and_clamp_to_64() -> None:
    long_transport = "  " + ("t" * 100) + "  "
    long_reason = "r" * 80
    normalized = service._normalize_phase_timings(
        {"agent_transport": long_transport, "pool_miss_reason": long_reason}
    )
    assert normalized["agent_transport"] == "t" * 64
    assert normalized["pool_miss_reason"] == "r" * 64
    assert service._normalize_phase_timings(
        {
            "agent_transport": "   ",
            "pool_miss_reason": "\n\t",
        }
    ) == {}
    assert service._normalize_phase_timings(
        {
            "agent_transport": 42,
            "pool_miss_reason": ["not", "a", "string"],
        }
    ) == {}
    assert service._normalize_phase_timings({"agent_transport": None, "pool_miss_reason": None}) == {}


def test_normalize_phase_timings_keeps_numeric_and_bool_guards() -> None:
    normalized = service._normalize_phase_timings(
        {
            "baseline_s": True,
            "spawn_s": float("inf"),
            "output_buffered": "maybe",
        }
    )
    assert normalized == {}
    assert service._normalize_phase_timings({"output_buffered": "false"}) == {"output_buffered": False}
    assert service._normalize_phase_timings({"output_buffered": 1}) == {"output_buffered": True}


def test_task_phase_timings_projects_new_fields_from_ledger() -> None:
    view = _view(
        [
            {
                "attempt": "1",
                "baseline_s": "0.4",
                "spawn_s": "1.5",
                "output_buffered": 1,
                "agent_transport": " acp ",
                "pool_miss_reason": " cold_start ",
            }
        ]
    )
    row = {"task_id": "t-p06", "attempt": 1, "result_json": None}
    assert service._task_phase_timings(view, row, {}) == {
        "baseline_s": 0.4,
        "spawn_s": 1.5,
        "output_buffered": True,
        "agent_transport": "acp",
        "pool_miss_reason": "cold_start",
    }


def test_task_phase_timings_merges_observation_over_ledger() -> None:
    view = _view(
        [
            {
                "attempt": 1,
                "baseline_s": 0.4,
                "spawn_s": 1.5,
                "output_buffered": False,
                "agent_transport": "acp",
                "pool_miss_reason": "cold_start",
            }
        ]
    )
    row = {"task_id": "t-p06", "attempt": 1}
    merged = service._task_phase_timings(
        view,
        row,
        {
            "phase_timings": {
                "baseline_s": 0.0,
                "spawn_s": 2.75,
                "output_buffered": True,
                "agent_transport": " cli ",
                "pool_miss_reason": "   ",
            }
        },
    )
    # A zero observation must not erase a real ledger measurement; strings fall back when blank.
    assert merged == {
        "baseline_s": 0.4,
        "spawn_s": 2.75,
        "output_buffered": True,
        "agent_transport": "cli",
        "pool_miss_reason": "cold_start",
    }


def test_task_phase_timings_clamps_ledger_strings() -> None:
    view = _view(
        [
            {
                "attempt": 1,
                "agent_transport": "  " + ("a" * 90) + "  ",
                "pool_miss_reason": "b" * 90,
            }
        ]
    )
    projected = service._task_phase_timings(view, {"task_id": "t-p06", "attempt": 1}, {})
    assert projected == {
        "agent_transport": "a" * 64,
        "pool_miss_reason": "b" * 64,
    }


def test_task_phase_timings_clamps_observation_strings_and_isolates_stale_attempts() -> None:
    view = _view([{"attempt": 1, "agent_transport": "acp", "baseline_s": 0.5}])
    row = {"task_id": "t-p06", "attempt": 2, "result_json": None}
    projected = service._task_phase_timings(
        view,
        row,
        {
            "phase_timings": {
                "spawn_s": 3.0,
                "output_buffered": "yes",
                "agent_transport": "  " + ("x" * 90) + "  ",
                "pool_miss_reason": "y" * 90,
            }
        },
    )
    # Attempt 2 has no ledger row, so attempt 1 timings must not leak into the projection.
    assert projected == {
        "spawn_s": 3.0,
        "output_buffered": True,
        "agent_transport": "x" * 64,
        "pool_miss_reason": "y" * 64,
    }
    assert view.ledger.calls == ["t-p06"]


def test_shipped_dashboard_is_strict_csp_small_and_spawn_aware() -> None:
    html = DASHBOARD_HTML.read_text("utf-8")
    assert len(html.encode("utf-8")) < 2**20
    assert "default-src 'none'" in html
    assert "script-src 'sha256-" in html
    assert "'unsafe-eval'" not in html
    assert "'unsafe-inline'" not in html
    assert re.search(r"\sstyle=", html) is None

    # A warm pool hit is a connected transport, not a miss whose reason happens to be warm_hit.
    assert "连接池已命中" in html
    assert "连接池未命中: " in html
    # Spawn-aware segments/tooltips shipped in the bundle.
    assert "首字等待（启动后）" in html
    assert "首字总计" in html
    assert "模型执行（非流式输出缓冲，不含启动）" in html

    # The build must partition ttft/exec around spawn rather than adding spawn on top of both.
    source = " ".join(MONITOR_TSX.read_text("utf-8").split())
    assert 'timings.pool_miss_reason === "warm_hit"' in source
    assert "const spawnSeg = rawExec > 0 ? Math.min(rawSpawn, rawExec) : rawSpawn;" in source
    assert "const ttftSeg = isBuffered ? 0 : Math.max(0, ttftTotal - spawnSeg);" in source
    assert (
        "const execSeg = isBuffered ? Math.max(0, rawExec - spawnSeg) "
        ": Math.max(0, rawExec - Math.max(ttftTotal, spawnSeg));"
    ) in source
