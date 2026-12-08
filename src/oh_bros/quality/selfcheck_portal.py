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
SELFCHECK_STATE_NAME = ".selfcheck_state.json"


class SelfCheckPortal:
    """Bounded host-side self-check executor keyed to one attempt directory."""

    def __init__(self, attempt_dir: Path, max_requests: int = 4) -> None:
        self.attempt_dir = attempt_dir
        self.max_requests = max(1, int(max_requests))
        self._consume_lock = threading.Lock()
        self._exec_lock = threading.Lock()
        state_seq = self._read_seq(self.attempt_dir / SELFCHECK_STATE_NAME)
        result_seq = self._read_seq(self.attempt_dir / SELFCHECK_RESULT_NAME)
        self._seq = max(state_seq or 0, result_seq or 0)
        self._last_published_seq = result_seq or 0

    @staticmethod
    def _read_seq(path: Path) -> int | None:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if isinstance(data, dict):
            raw_seq = data.get("seq")
            if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) and raw_seq >= 0:
                return raw_seq
        return None

    def _persist_seq(self, seq: int) -> None:
        state_path = self.attempt_dir / SELFCHECK_STATE_NAME
        write_text_atomic(state_path, json.dumps({"seq": seq}, indent=2, ensure_ascii=False))

    def _publish_monotonic(self, output: Path, result: dict[str, Any]) -> None:
        seq = int(result["seq"])
        disk_seq = self._read_seq(output) or 0
        if seq <= max(self._last_published_seq, disk_seq):
            return
        self._publish(output, result)
        self._last_published_seq = seq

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

        with self._consume_lock:
            if not request.exists():
                return None
            try:
                request.unlink()
            except FileNotFoundError:
                return None
            self._seq += 1
            seq = self._seq
            self._persist_seq(seq)
            capped = seq > self.max_requests

        with self._exec_lock:
            if capped:
                result: dict[str, Any] = {
                    "seq": seq,
                    "capped": True,
                    "all_passed": False,
                    "test_tampering_detected": False,
                    "tampered_files": [],
                    "newly_failed_cases": [],
                    "checks": [],
                    "error": "selfcheck_request_limit_exceeded",
                }
                self._publish_monotonic(output, result)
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
                "tampered_files": list(summary.tampered_files),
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
            self._publish_monotonic(output, result)
            return result

    @staticmethod
    def _publish(output: Path, result: dict[str, Any]) -> None:
        write_text_atomic(output, json.dumps(result, indent=2, ensure_ascii=False))
