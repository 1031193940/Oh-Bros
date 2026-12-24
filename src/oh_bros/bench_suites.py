"""Zero-dependency leaf module for the benchmark suite names.

Deliberately imports nothing from `oh_bros`: latency-sensitive callers (such as the
`oh-bros hook` path that builds the CLI parser) must be able to resolve `--suite`
choices without pulling in `oh_bros.bench` or `oh_bros.mcp_server`.
"""

from __future__ import annotations

VALID_SUITES: tuple[str, ...] = (
    "speed", "telemetry", "quality", "meta", "benchmark1", "phase3", "paired", "benchmark_lifecycle",
)
