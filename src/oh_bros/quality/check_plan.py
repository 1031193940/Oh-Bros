"""Plan one overlay at a time. Only the trusted caller can attest execution inputs."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import threading
import time
from collections import Counter, deque
from collections.abc import Collection, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from oh_bros.check_rules import _strip_ansi, classify_check_kind, resolve_check_mode
from oh_bros.contracts import AcceptanceCriterion, LogicalCheck, PhysicalExecution, VerificationCheckResult
from oh_bros.quality.baseline import TIMEOUT_CASE, TIMEOUT_EXIT_CODE, _DIRECT_PYTEST, _baseline_lock, is_launch_failure, is_pytest_command


_NON_RED_EXIT_CODES = frozenset({0, 2, 3, 4, 5, TIMEOUT_EXIT_CODE})
# A crashed setup/collection/import is never a clean red: it proves nothing about the candidate.
_CRASH_MARKERS = (
    "syntaxerror",
    "indentationerror",
    "taberror",
    "modulenotfounderror",
    "importerror",
    "filenotfounderror",
    "no module named",
    "cannot find module",
    "command not found",
    "error: could not compile",
    "error collecting",
    "usage: pytest",
    "unrecognized arguments:",
)
# `ERROR <nodeid>` is a fixture/setup/collection crash, never an individual assertion failure.
# Only an explicit `FAILED <nodeid>` line may waive crash/launch diagnostics.
_FAILED_NODEID_RE = re.compile(r"^\s*FAILED\s+\S+::\S+", re.MULTILINE)
_ERROR_LINE_RE = re.compile(r"^\s*ERROR\s+", re.MULTILINE)


def _has_individual_test_failure(out: str) -> bool:
    """True only for an explicit `FAILED <nodeid>` line from a test runner.

    `ERROR <nodeid>` is a fixture/setup/collection crash: a node id alone never makes it an
    individual assertion failure, so it must not waive crash diagnostics.
    """
    return _FAILED_NODEID_RE.search(out) is not None


def is_clean_red_exit(rc: int, out: str, *, cmd: str = "") -> bool:
    """Return True iff `rc`/`out` represents a genuine test/assertion failure (never pass/infra/launch).

    Syntax/import/collection/missing-tool crashes are rejected UNLESS at least one individual test case
    failed (`FAILED <nodeid>`). `ERROR <nodeid>` is a fixture/setup error, so an output with an ERROR
    line and no FAILED nodeid is never a clean red. `cmd` is optional and keyword-only so existing
    two-argument callers keep working.
    """
    _ = cmd  # accepted for command-aware diagnostics; classification stays rc/output driven
    if rc in _NON_RED_EXIT_CODES or is_launch_failure(rc, out):
        return False
    text = _strip_ansi(out)
    lowered = text.casefold()
    has_failed_case = _has_individual_test_failure(text)
    if _ERROR_LINE_RE.search(text) is not None and not has_failed_case:
        return False
    if any(marker in lowered for marker in _CRASH_MARKERS) and not has_failed_case:
        return False
    return True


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


_NODE = re.compile(r"(?:\w[\w-]*/)*\w[\w-]*\.py::(?:[A-Za-z_]\w*::)?test\w*(?:\[[\w.-]+\])?")
_PASSED = dict.fromkeys(("setup", "call", "teardown"), "passed")


def parse_exact_pytest_nodeids(cmd: str) -> tuple[str, ...] | None:
    """Allow only literal same-file selectors following a direct, matching launcher."""
    match = _DIRECT_PYTEST.match(cmd)
    if not match or re.search(r"[^\S ]", cmd):
        return None
    args = cmd[match.end():].split()
    while args and args[0] in ("-q", "-qq", "-v", "-vv", "--disable-warnings"):
        args.pop(0)
    nodes: list[str] = []
    for arg in args:
        # Unquoted brackets can be expanded as a shell glob.
        if arg.startswith('"') and arg.endswith('"'):
            arg = arg[1:-1]
        elif "[" in arg:
            return None
        if not _NODE.fullmatch(arg) or arg in nodes:
            return None
        nodes.append(arg)
    return tuple(nodes) if len({n.partition("::")[0] for n in nodes}) == 1 else None


def plan_exact_pytest_subsets(
    checks: Sequence[LogicalCheck], *, shareable_pytest_subsets: bool = False, release_full: bool = False,
    excluded: Collection[str] = (),
) -> dict[str, tuple[str, tuple[str, ...]]]:
    """Map each shadow child to its unique whole-file parent and ordered targets."""
    if shareable_pytest_subsets is not True or release_full:
        return {}
    eligible = [c for c in checks if c.original_mode == c.resolved_mode == "must_pass"
                and c.kind == "behavioral" and not c.required_case_ids and c.logical_id not in excluded]
    commands: dict[str, list[str]] = {}
    for check in eligible:
        commands.setdefault(check.cmd, []).append(check.logical_id)
    pairs = {}
    for check in eligible:
        if not (nodes := parse_exact_pytest_nodeids(check.cmd)):
            continue
        prefix = check.cmd.rsplit(None, len(nodes))[0]
        parents = commands.get(prefix + " " + nodes[0].partition("::")[0], [])
        if len(parents) == 1:
            pairs[check.logical_id] = parents[0], nodes
    return pairs


def evaluate_subset_from_parent(
    targets: Sequence[str], session: Mapping[str, Any], *, parent_rc: int,
) -> bool:
    """Require positive evidence for each phase. Missing, duplicated or partial evidence fails closed."""
    collected, phases = session.get("collected"), session.get("phase_outcomes")
    dependent = session.get("dependent", [])
    if (type(parent_rc) is not int or parent_rc != 0 or session.get("session_complete") is not True
            or session.get("filtered", False) is not False
            or not targets or not all(isinstance(n, str) and _NODE.fullmatch(n) for n in targets)
            or not isinstance(collected, list) or not all(isinstance(n, str) for n in collected)
            or not isinstance(phases, dict) or not isinstance(dependent, list)
            or len(set(targets)) != len(targets) or len(set(collected)) != len(collected)
            or set(phases) != set(collected) or any(p != _PASSED for p in phases.values())):
        return False
    file = targets[0].partition("::")[0]
    if "cases" in session and session["cases"] != [[n, "passed"] for n in collected]:
        return False
    return (all(n.startswith(file + "::") for n in collected)
            and [n for n in collected if n in targets] == list(targets)
            and all(n not in dependent and not any(c.startswith((n + "[", n + "::")) for c in collected)
                    for n in targets))


def compare_subset_shadow(
    targets: Sequence[str], parent: Mapping[str, Any], child: Mapping[str, Any], *,
    parent_rc: int, child_rc: int, binding_sha256: str, selector: str,
    shadow: dict[tuple[str, str], bool],
) -> bool:
    """Track eligibility only. An independent verdict remains authoritative during shadow rollout."""
    key = binding_sha256, selector
    matched = (re.fullmatch("[0-9a-f]{64}", binding_sha256) is not None
               and parse_exact_pytest_nodeids(selector) == tuple(targets)
               and child.get("collected") == list(targets) and parent_rc == child_rc
               and evaluate_subset_from_parent(targets, parent, parent_rc=parent_rc)
               and evaluate_subset_from_parent(targets, child, parent_rc=child_rc)
               and all(parent["phase_outcomes"][n] == child["phase_outcomes"][n] for n in targets))
    shadow[key] = shadow.get(key, True) and matched
    return shadow[key]


@dataclass
class _BucketQueue:
    cond: threading.Condition = field(default_factory=threading.Condition)
    waiters: deque[object] = field(default_factory=deque)
    generation: int = 0


class ResourceScheduler:
    """Use a shared lock directory across worker processes. Process death releases SQLite locks."""
    limits = {"fixed_port": 1, "exclusive_db": 1, "heavy_pytest": 2, "static": 4}

    def __init__(self, lock_dir: Path, *, max_parallel: int, resource_scheduler: bool = False):
        if max_parallel < 1:
            raise ValueError("max_parallel must be positive")
        self.lock_dir, self.max_parallel, self.enabled = lock_dir, max_parallel, resource_scheduler
        self._guard = threading.Lock()
        self._queues: dict[str, _BucketQueue] = {}

    def _bucket_queue(self, bucket: str) -> _BucketQueue:
        with self._guard:
            queue = self._queues.get(bucket)
            if queue is None:
                queue = self._queues[bucket] = _BucketQueue()
            return queue

    def limit(self, bucket: str) -> int:
        return min(self.max_parallel, self.limits.get(bucket, 1)) if self.enabled else self.max_parallel

    @contextmanager
    def acquire(self, bucket: str, *, timeout_s: float = 600, cancel: threading.Event | None = None) -> Iterator[None]:
        if not self.enabled:
            yield
            return
        if cancel is not None and cancel.is_set():
            raise TimeoutError(f"Cancelled while waiting for {bucket}")
        queue, token, deadline = self._bucket_queue(bucket), object(), time.monotonic() + timeout_s
        queued = acquired = False
        try:
            with ExitStack() as locks:
                with queue.cond:
                    queue.waiters.append(token)
                    queued = True
                while True:
                    with queue.cond:
                        while True:
                            if cancel is not None and cancel.is_set():
                                raise TimeoutError(f"Cancelled while waiting for {bucket}")
                            if queue.waiters[0] is token:
                                gen = queue.generation
                                break
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise TimeoutError(f"Waiting for {bucket}")
                            queue.cond.wait(timeout=min(remaining, 0.02) if cancel is not None else remaining)
                    if cancel is not None and cancel.is_set():
                        raise TimeoutError(f"Cancelled while waiting for {bucket}")
                    for index in range(self.limit(bucket)):
                        path = self.lock_dir / f"{_digest(bucket)}-{index}.sqlite"
                        try:
                            locks.enter_context(_baseline_lock(path, timeout_s=0))
                        except sqlite3.OperationalError as exc:
                            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                                raise
                            continue
                        acquired = True
                        break
                    if acquired:
                        with queue.cond:
                            queue.waiters.remove(token)
                            queued = False
                            queue.cond.notify_all()
                        break
                    with queue.cond:
                        if cancel is not None and cancel.is_set():
                            raise TimeoutError(f"Cancelled while waiting for {bucket}")
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError(f"Waiting for {bucket}")
                        if queue.generation != gen:
                            continue
                        queue.cond.wait(timeout=min(remaining, 0.02))
                yield
        finally:
            if queued or acquired:
                with queue.cond:
                    if queued and token in queue.waiters:
                        queue.waiters.remove(token)
                    if acquired:
                        queue.generation += 1
                    queue.cond.notify_all()
