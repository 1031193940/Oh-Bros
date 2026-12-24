"""Standalone pytest observer, copied into the check's temporary directory."""

import json
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

_cases: list[tuple[str, str]] = []
_phases: dict[str, dict[str, str]] = {}
_collected: list[str] | None = None
_dependent: list[str] = []
_enriched = os.environ.get("OH_BROS_PYTEST_SESSION") == "1"


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_collection_modifyitems(items: list[Any]) -> Iterator[None]:
    global _collected
    yield
    if not _enriched:
        return
    # Observe deselection and reordering by the other collection hooks.
    _collected = [item.nodeid for item in items]
    for item in items:
        if getattr(item, "fixturenames", None) != [] or any(mark.name != "parametrize" for mark in item.iter_markers()):
            _dependent.append(item.nodeid)


def pytest_runtest_logreport(report: Any) -> None:
    if report.failed and report.when != "call":
        status = "error"
    elif hasattr(report, "wasxfail"):
        status = "xfail"
    else:
        status = report.outcome
    if _enriched:
        phases = _phases.setdefault(report.nodeid, {})
        phases[report.when] = "duplicate" if report.when in phases else status
    if report.when == "call" or not report.passed:
        _cases.append((report.nodeid, status))


def pytest_collectreport(report: Any) -> None:
    if report.failed:
        _cases.append((report.nodeid, "error"))


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_sessionfinish(session: Any, exitstatus: int) -> Iterator[None]:
    yield
    # With xdist the controller receives every worker's reports.
    if not hasattr(session.config, "workerinput"):
        record: Any = _cases
        if _enriched:
            options = session.config.option
            final = [item.nodeid for item in session.items]
            record = dict(cases=_cases, collected=_collected, phase_outcomes=_phases, dependent=_dependent,
                          filtered=bool(options.keyword or options.markexpr),
                          session_complete=exitstatus in (0, 1, 5) and _collected == final)
        with Path(__file__).with_suffix(".jsonl").open("a", encoding="utf-8") as stream:
            print(json.dumps(record), file=stream)
