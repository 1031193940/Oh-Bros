"""Host-side `SelfCheckPortal` handshake for zero-MCP-recursion worker self-checks.

A worker writes a `SELFCHECK_REQUEST` marker inside its attempt directory to ask the host to run the REAL
`verify_with_frozen_overlay` against the candidate tree (never bypassing anti-test-tampering or the differential
baseline). The host polls the marker, atomically consumes it, runs the checks, and publishes
`selfcheck_result.json` (temp file + `os.replace`). Concurrent pollers execute the check exactly once: the loser
of the atomic consume returns `None`.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any

from oh_bros.contracts import AcceptanceCriterion
from oh_bros.quality.verifier import verify_with_frozen_overlay
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.workspace.project_contract import ProjectContract

SELFCHECK_REQUEST_NAME = "SELFCHECK_REQUEST"
SELFCHECK_RESULT_NAME = "selfcheck_result.json"


class SelfCheckPortal:
    """Bounded host-side self-check executor keyed to one attempt directory."""

    def __init__(self, attempt_dir: Path, max_requests: int = 4) -> None:
        self.attempt_dir = attempt_dir
        self.max_requests = max(1, int(max_requests))
        self._lock = threading.Lock()
        self._seq = 0

    def poll_and_run(
        self,
        *,
        work_dir: Path,
        project_root: Path,
        checks: list[AcceptanceCriterion],
        contract: ProjectContract,
        freeze_dir: Path | None,
        baseline_map: dict[str, dict[str, Any]],
        extra_env: dict[str, str],
    ) -> dict[str, Any] | None:
        request = self.attempt_dir / SELFCHECK_REQUEST_NAME
        output = self.attempt_dir / SELFCHECK_RESULT_NAME
        if not request.exists():
            return None

        with self._lock:
            if not request.exists():
                return None
            try:
                request.unlink()
            except FileNotFoundError:
                return None
            self._seq += 1
            seq = self._seq
            capped = seq > self.max_requests

        if capped:
            result: dict[str, Any] = {
                "seq": seq,
                "capped": True,
                "all_passed": False,
                "test_tampering_detected": False,
                "newly_failed_cases": [],
                "checks": [],
                "error": "selfcheck_request_limit_exceeded",
            }
            self._publish(output, result)
            return result

        summary = verify_with_frozen_overlay(
            work_dir=work_dir,
            project_root=project_root,
            checks=checks,
            contract=contract,
            freeze_dir=freeze_dir,
            baseline_map=baseline_map,
            extra_env=extra_env,
        )
        result = {
            "seq": seq,
            "all_passed": summary.all_passed,
            "test_tampering_detected": summary.test_tampering_detected,
            "newly_failed_cases": summary.newly_failed_cases,
            "checks": [
                {
                    "id": c.id,
                    "passed": c.passed,
                    "exit_code": c.exit_code,
                    "duration_s": c.duration_s,
                    "excerpt": c.excerpt,
                }
                for c in summary.checks
            ],
        }
        self._publish(output, result)
        return result

    @staticmethod
    def _publish(output: Path, result: dict[str, Any]) -> None:
        write_text_atomic(output, json.dumps(result, indent=2, ensure_ascii=False))
