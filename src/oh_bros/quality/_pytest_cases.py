"""Standalone pytest observer, copied into the check's temporary directory."""

import json
from pathlib import Path
from typing import Any

_cases: list[tuple[str, str]] = []


def pytest_runtest_logreport(report: Any) -> None:
    if report.when != "call" and report.passed:
        return
    if report.failed and report.when != "call":
        status = "error"
    elif hasattr(report, "wasxfail"):
        status = "xfail"
    else:
        status = report.outcome
    _cases.append((report.nodeid, status))


def pytest_collectreport(report: Any) -> None:
    if report.failed:
        _cases.append((report.nodeid, "error"))


def pytest_sessionfinish(session: Any) -> None:
    # With xdist the controller receives every worker's reports.
    if not hasattr(session.config, "workerinput"):
        with Path(__file__).with_suffix(".jsonl").open("a", encoding="utf-8") as stream:
            print(json.dumps(_cases), file=stream)
