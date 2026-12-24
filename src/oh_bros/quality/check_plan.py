"""Plan one overlay at a time. Only the trusted caller can attest execution inputs."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from collections import Counter
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from oh_bros.check_rules import classify_check_kind, resolve_check_mode
from oh_bros.contracts import AcceptanceCriterion, LogicalCheck, PhysicalExecution, VerificationCheckResult
from oh_bros.quality.baseline import TIMEOUT_CASE, TIMEOUT_EXIT_CODE, _baseline_lock, is_launch_failure, is_pytest_command


def _digest(*parts: object) -> str:
    return hashlib.sha256(json.dumps(parts, separators=(",", ":")).encode()).hexdigest()


def _case_ids(value: object) -> set[str]:
    if isinstance(value, (list, tuple, set, frozenset)) and all(isinstance(v, str) and v.strip() for v in value):
        return set(value)
    return set()


def build_logical_checks(
    checks: Sequence[tuple[str, AcceptanceCriterion]], *,
    required_case_ids: Mapping[tuple[str, int], Collection[str]] | None = None,
    baseline_refs: Mapping[tuple[str, int], str] | None = None,
    promote_red: bool = True,
) -> list[LogicalCheck]:
    """Use each author's zero-based source ordinal, including skipped declarations."""
    result = []
    ordinals: Counter[str] = Counter()
    for author, ac in checks:
        ordinal = ordinals[author]
        ordinals[author] += 1
        mode = resolve_check_mode(ac.id, ac.mode)
        if not ac.check or not ac.check.strip() or mode == "expect_red":
            continue
        source = (author, ordinal)
        cases = (required_case_ids or {}).get(source, ())
        result.append(LogicalCheck(
            task_id=author, original_id=ac.id, ordinal=ordinal, cmd=ac.check, original_mode=mode,
            resolved_mode="must_pass" if promote_red and mode == "red_to_green" else mode,
            kind=classify_check_kind(ac.check, explicit_kind=ac.kind),
            baseline_ref=(baseline_refs or {}).get(source), required_case_ids=tuple(sorted(_case_ids(cases))),
            logical_id=_digest(author, ac.id, ordinal, ac.check, mode),
        ))
    return result


@dataclass(frozen=True)
class ExecutionInputs:
    argv: tuple[str, ...]
    executable: str
    shell: str
    deterministic: bool
    shareable: bool
    side_effects: bool
    independent: bool = False
    require_cases: bool = False
    pytest_differential: bool = False


def plan_physical_executions(
    logical_checks: Sequence[LogicalCheck], *, binding_sha256: str, cwd: Path | str,
    env_digest: str, overlay_phase: str, sharing_enabled: bool,
    inputs: Mapping[str, ExecutionInputs] | None = None,
) -> list[PhysicalExecution]:
    """Group by semantic requirements first, then include the union of extra read-only probes."""
    groups: dict[str, list[LogicalCheck]] = {}
    observers: dict[str, tuple[bool, bool]] = {}
    complete = all(re.fullmatch("[0-9a-f]{64}", digest or "") for digest in (binding_sha256, env_digest))
    if len({c.logical_id for c in logical_checks}) != len(logical_checks):
        raise ValueError("Duplicate logical check identity")
    for check in logical_checks:
        launch = (inputs or {}).get(check.logical_id)
        pytest = is_pytest_command(check.cmd)
        red = check.original_mode == "red_to_green" and pytest
        cases = red or bool(check.required_case_ids)
        differential = check.resolved_mode == "no_regression" and pytest
        known = (complete and cwd and overlay_phase and check.cmd.strip() and check.kind in ("behavioral", "static")
                 and (check.original_mode == "must_pass" or check.baseline_ref) and (not red or check.required_case_ids))
        share = (sharing_enabled is True and known and launch and launch.argv and launch.argv[0] and launch.executable and launch.shell
                 and launch.deterministic is True and launch.shareable is True
                 and launch.side_effects is False and launch.independent is False)
        key = _digest(binding_sha256, str(cwd), env_digest, overlay_phase, check.cmd,
                      (launch.argv, launch.executable, launch.shell) if launch else None,
                      check.original_mode, check.resolved_mode, check.kind, check.baseline_ref,
                      sorted(set(check.required_case_ids)), cases, differential, None if share else check.logical_id)
        groups.setdefault(key, []).append(check)
        prev_cases, prev_diff = observers.get(key, (cases, differential))
        observers[key] = (prev_cases or bool(launch and launch.require_cases),
                          prev_diff or bool(launch and launch.pytest_differential))
    return [
        PhysicalExecution(execution_id=uuid4().hex, key_digest=_digest(key, *observers[key]),
                          representative=group[0], aliases=tuple(group),
                          require_cases=observers[key][0], pytest_differential=observers[key][1])
        for key, group in groups.items()
    ]


def fan_out_physical_result(
    physical: PhysicalExecution, raw_result: Mapping[str, Any], *,
    required_passed_cases: Mapping[str, Collection[str]] | None = None,
    baseline: Mapping[str, Mapping[str, Any]] | None = None, restore_ok: bool,
    check_required_cases: bool = True,
) -> list[VerificationCheckResult]:
    """Judge read-only observations by logical ID. Never inherit a representative's verdict."""
    from oh_bros.quality.verifier import is_clean_red_exit

    results = []
    rc = raw_result.get("exit_code")
    rc = rc if type(rc) is int else -1
    output = str(raw_result.get("output", raw_result.get("excerpt", "")))
    failed = _case_ids(raw_result.get("failed_cases"))
    witnessed = _case_ids(raw_result.get("passed_cases")) - failed
    for check in physical.aliases:
        key = check.logical_id
        info = (baseline or {}).get(key, {})
        base_rc = info.get("exit_code")
        base_rc = base_rc if type(base_rc) is int else None
        prior = _case_ids(info.get("failed_cases"))
        mode = check.resolved_mode
        passed = rc == 0 and not failed
        if mode == "no_regression" and rc != 0:
            passed = (0 < rc == base_rc and rc != TIMEOUT_EXIT_CODE and not is_launch_failure(rc, output)
                      and TIMEOUT_CASE not in prior and bool(failed) and failed <= prior)
        elif mode == "red_to_green":
            passed = passed and base_rc is not None and base_rc > 0 and is_clean_red_exit(base_rc, str(info.get("excerpt", "")))
        elif mode == "expect_red":
            passed = rc > 0 and is_clean_red_exit(rc, output)
        targets: set[str] = set()
        if check_required_cases:
            extra = _case_ids((required_passed_cases or {}).get(key))
            targets.update(check.required_case_ids, extra)
            if mode == "red_to_green" and is_pytest_command(check.cmd):
                targets.update(prior)
            red = check.original_mode == "red_to_green" and is_pytest_command(check.cmd)
            if (red and not targets) or (key in (required_passed_cases or {}) and not extra) or not targets <= witnessed:
                passed = False
        kind = classify_check_kind(check.cmd, explicit_kind=check.kind if check.kind in ("behavioral", "static") else None,
                                   excerpt=output)
        results.append(VerificationCheckResult(
            id=key, cmd=check.cmd, mode=check.original_mode, kind=kind, execution_id=physical.execution_id,
            exit_code=rc, baseline_exit_code=base_rc, excerpt=output[-300:], duration_s=raw_result.get("duration_s", 0),
            passed=passed and restore_ok is True and kind != "vacuous", red_case_ids=sorted(targets & witnessed),
        ))
    return results


class ResourceScheduler:
    """Use a shared lock directory across worker processes. Process death releases SQLite locks."""
    limits = {"fixed_port": 1, "exclusive_db": 1, "heavy_pytest": 2, "static": 4}

    def __init__(self, lock_dir: Path, *, max_parallel: int, resource_scheduler: bool = False):
        if max_parallel < 1:
            raise ValueError("max_parallel must be positive")
        self.lock_dir, self.max_parallel, self.enabled = lock_dir, max_parallel, resource_scheduler

    def limit(self, bucket: str) -> int:
        return min(self.max_parallel, self.limits.get(bucket, 1)) if self.enabled else self.max_parallel

    @contextmanager
    def acquire(self, bucket: str, *, timeout_s: float = 600) -> Iterator[None]:
        if not self.enabled:
            yield
            return
        deadline = time.monotonic() + timeout_s
        with ExitStack() as locks:
            while True:
                for index in range(self.limit(bucket)):
                    path = self.lock_dir / f"{_digest(bucket)}-{index}.sqlite"
                    try:
                        locks.enter_context(_baseline_lock(path, timeout_s=0))
                    except sqlite3.OperationalError as exc:
                        if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                            raise
                        continue
                    yield
                    return
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Waiting for {bucket}")
                time.sleep(0.02)
