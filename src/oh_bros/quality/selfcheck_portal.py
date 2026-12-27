"""Host-side `SelfCheckPortal` handshake for zero-MCP-recursion worker self-checks.

A worker writes a `SELFCHECK_REQUEST` marker inside its workspace portal (or legacy attempt directory) to run
`verify_with_frozen_overlay` against the candidate tree (never bypassing anti-test-tampering or the differential
baseline). The host polls the marker, atomically consumes it, runs the checks, and publishes
`selfcheck_result.json` (temp file + `os.replace`). Concurrent pollers execute the check exactly once: the loser
of the atomic consume returns `None`.
"""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import secrets
import stat
import sys
import tempfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any

from pydantic import BaseModel, TypeAdapter

from oh_bros.contracts import VERIFICATION_VERSION, AcceptanceCriterion, SelfCheckReceipt, VerificationBinding, normalize_task_profile
from oh_bros.quality.baseline import _env_get, _set_env_ci, effective_allowlist_env
from oh_bros.quality.blind_review import compute_contract_sha256
from oh_bros.quality.check_plan import build_logical_checks
from oh_bros.quality.verifier import VerificationSummary, _execution_plan, _resource_bucket, verify_with_frozen_overlay
from oh_bros.storage.artifacts import write_text_atomic
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.hydrate import _create_readonly_link, _is_reparse_stat, build_isolated_env
from oh_bros.workspace.isolation import (
    SELFCHECK_PORTAL_DIRNAME as SELFCHECK_PORTAL_DIRNAME,
    _link_identity_matches, _portal_dir_fd, compute_workspace_diff_sha256,
    is_portal_path, is_reparse_or_symlink, portal_violations,
)
from oh_bros.workspace.project_contract import ProjectContract
from oh_bros.workspace.snapshot_evidence import _read_regular_file_bytes_bounded

SELFCHECK_REQUEST_NAME = "SELFCHECK_REQUEST"
SELFCHECK_RESULT_NAME = "selfcheck_result.json"
SELFCHECK_STATE_NAME = ".selfcheck_state.json"
_SUMMARY = TypeAdapter(VerificationSummary)


def _digest(*values: object) -> str:
    return hashlib.sha256(json.dumps(values, sort_keys=True, allow_nan=False).encode()).hexdigest()


@contextmanager
def _watch_source(root: Path) -> Iterator[None]:
    # NTFS st_ctime is creation time. Restoring mtime must not hide an intervening write.
    if sys.platform != "win32":
        before = root.lstat()
        yield
        if root.lstat().st_ctime_ns != before.st_ctime_ns:
            raise ValueError("Concurrent workspace mutation")
        return
    import ctypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    start = kernel.FindFirstChangeNotificationW
    start.restype = ctypes.c_void_p
    handle = ctypes.c_void_p(start(str(root), True, 0x11F))  # names, attributes, size, writes, security
    if handle.value in (None, ctypes.c_void_p(-1).value):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        yield
        if kernel.WaitForSingleObject(handle, 0) != 258:  # WAIT_TIMEOUT alone proves no notification
            raise ValueError("Concurrent workspace mutation")
    finally:
        kernel.FindCloseChangeNotification(handle)


def _runtime_witness(work_dir: Path, path: Path, links: dict[str, dict[str, Any]]) -> str:
    linked = is_reparse_or_symlink(path)
    if linked and not _link_identity_matches(path, links.get(path.name, {})):
        raise ValueError("Unapproved hydration link")
    runtime = path.resolve(strict=True)
    st = runtime.lstat()
    if not stat.S_ISDIR(st.st_mode) or _is_reparse_stat(st):
        raise ValueError("Invalid hydration directory")
    # Real directories remain part of the worktree. Inspect metadata without copying dependencies.
    pending = [] if linked else [path]
    witness = hashlib.sha256()
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in sorted(entries, key=lambda e: e.name):
                info = entry.stat(follow_symlinks=False)
                if entry.name.casefold() == ".git":
                    raise ValueError("Cannot isolate redirected paths")
                if _is_reparse_stat(info):
                    inner = Path(entry.path)
                    rel = inner.relative_to(work_dir).as_posix()
                    if rel not in links or not _link_identity_matches(inner, links[rel]):
                        raise ValueError("Cannot isolate redirected paths")
                    witness.update(_digest(rel, os.readlink(entry.path), info.st_ino, info.st_mtime_ns).encode())
                    continue
                if stat.S_ISDIR(info.st_mode):
                    pending.append(Path(entry.path))
                witness.update(_digest(entry.path, info.st_ino, info.st_mode, info.st_size,
                                       info.st_mtime_ns, info.st_ctime_ns).encode())
    name = "pyvenv.cfg" if path.name == ".venv" else ".package-lock.json"
    metadata = ""
    if os.path.lexists(runtime / name):
        data, _ = _read_regular_file_bytes_bounded(runtime, name, max_remaining_bytes=64 << 20, eff_max_bytes=64 << 20)
        if data is None:
            raise ValueError("Unreadable hydration metadata")
        metadata = hashlib.sha256(data).hexdigest()
    return _digest(str(runtime), st.st_dev, st.st_ino, st.st_mtime_ns, witness.hexdigest(), metadata)


class _UnsafePortal(ValueError):
    pass


def _manifest(
    root: Path, destination: Path | None = None, *, worktree: bool = True,
    hydration_links: dict[str, dict[str, Any]] | None = None,
) -> tuple[str, str]:
    """Content/mode digest plus source change witnesses, including directory churn and untracked files."""
    entries: list[tuple[str, int, str]] = []
    stamps = []
    pending = [root]
    while pending:
        path = pending.pop()
        rel = path.relative_to(root).as_posix()
        st = path.lstat()
        if worktree and is_portal_path(rel):
            if unsafe := portal_violations(root):
                raise _UnsafePortal(*unsafe)
            continue
        if worktree and rel in (".venv", "node_modules"):
            # Bind the runtime to the source receipt without copying dependencies.
            digest = _runtime_witness(root, path, hydration_links or {})
            stamps.append((rel, st.st_dev, st.st_ino, st.st_ctime_ns, st.st_mtime_ns, st.st_mode, digest))
            continue
        if is_reparse_or_symlink(path) or (path.name.casefold() == ".git" and (rel != ".git" or stat.S_ISDIR(st.st_mode))):
            raise ValueError("Cannot isolate redirected paths")
        target = destination / rel if destination else None
        digest = ""
        if stat.S_ISDIR(st.st_mode):
            if target and path != root:
                target.mkdir()
                target.chmod(stat.S_IMODE(st.st_mode))
            pending.extend(sorted(path.iterdir()))
        elif stat.S_ISREG(st.st_mode):
            data, _ = _read_regular_file_bytes_bounded(root, rel, max_remaining_bytes=64 << 20, eff_max_bytes=64 << 20)
            if data is None or len(data) != st.st_size:
                raise ValueError("Incomplete snapshot")
            if rel == ".git" and not data.startswith(b"gitdir: "):
                raise ValueError("Invalid worktree control file")
            digest = hashlib.sha256(data).hexdigest()
            # A linked worktree's control file points back to the live index. Bind it only on the source.
            if target and rel != ".git":
                target.write_bytes(data)
                target.chmod(stat.S_IMODE(st.st_mode))
        else:
            raise ValueError("Unsupported snapshot entry")
        # Creating/scrubbing the portal changes only the root timestamps. Keep root identity
        # and mode, and watch root churn separately during verification.
        times = () if worktree and path == root else (st.st_ctime_ns, st.st_mtime_ns)
        stamps.append((rel, st.st_dev, st.st_ino, *times, st.st_mode, digest))
        if rel not in (".", ".git"):
            entries.append((rel, st.st_mode, digest))
    return _digest(entries), _digest(stamps)


@contextmanager
def _mounted_node_modules(work_dir: Path, copy: Path) -> Iterator[None]:
    source, mount = work_dir / "node_modules", copy / "node_modules"
    if not source.is_dir():
        yield
        return
    target = source.resolve(strict=True)
    if os.path.lexists(mount):
        raise ValueError("Unexpected node_modules in copy")
    if not _create_readonly_link(mount, target):
        yield  # NODE_PATH and PATH remain available when link creation is denied.
        return
    try:
        original = mount.lstat()
        if not _is_reparse_stat(original) or mount.resolve(strict=True) != target:
            raise ValueError("Invalid node_modules mount")
        yield
        if not os.path.samestat(original, mount.lstat()) or mount.resolve(strict=True) != target:
            raise ValueError("Changed node_modules mount")
    finally:
        # Detach only the host link before the full replica manifest and temporary directory cleanup.
        if mount.is_symlink():
            mount.unlink()
        elif is_reparse_or_symlink(mount):
            mount.rmdir()


class Step9Inputs(BaseModel):
    work_dir: Path
    project_root: Path
    checks: list[AcceptanceCriterion]
    contract: ProjectContract
    freeze_dir: Path | None
    baseline_map: dict[str, dict[str, Any]]
    extra_env: dict[str, str]
    direct_workspace: bool = False
    allow_frozen_path_updates: list[str] = []
    base_commit: str | None = None
    task_profile: str | None = None
    changed_files: list[str] = []

    def environment(self) -> dict[str, str]:
        env = build_isolated_env(work_dir=self.work_dir, project_root=self.project_root)
        _set_env_ci(env, effective_allowlist_env(self.project_root, self.contract.verification.env_allowlist, self.extra_env))
        _set_env_ci(env, self.extra_env)
        if env.get("VIRTUAL_ENV"):
            env.update(UV_NO_SYNC="1", UV_PROJECT_ENVIRONMENT=env["VIRTUAL_ENV"])
        modules = self.work_dir / "node_modules"
        if modules.is_dir():
            modules = modules.resolve()
            for key, path in (("NODE_PATH", modules), ("PATH", modules / ".bin")):
                if path.is_dir():
                    previous = _env_get(env, key)
                    _set_env_ci(env, {key: str(path) + (os.pathsep + previous if previous else "")})
        return env


@dataclass
class ReceiptSession:
    ledger: Ledger
    run_id: str
    task_id: str
    attempt: int
    fence: str
    spec: str
    issued: SelfCheckReceipt | None = None
    hydration_links: dict[str, dict[str, Any]] = field(default_factory=dict)

    def identity(self, inputs: Step9Inputs, tree: str) -> dict[str, str]:
        run = self.ledger.get_run(self.run_id) or {}
        contract = compute_contract_sha256(inputs.project_root)
        if contract == "unreadable":
            raise ValueError("Incomplete contract")
        plugins = sorted((p.name, p.value, p.dist.version if p.dist else "")
                         for p in importlib.metadata.entry_points(group="pytest11"))
        diff = compute_workspace_diff_sha256(inputs.work_dir, inputs.changed_files)
        frozen = _manifest(inputs.freeze_dir, worktree=False)[1] if inputs.freeze_dir else _digest(None)
        env = _digest(inputs.environment(), sys.executable, sys.version, sys.platform, plugins)
        digest = _digest(inputs.model_dump(mode="json"), env, frozen)
        binding = VerificationBinding(
            run_id=self.run_id, state_id=f"git:{inputs.base_commit}" if inputs.base_commit else
            f"manifest-sha256:{diff}:tree-sha256:{tree}", intent_revision=run["intent_revision"],
            spec_digest=_digest(self.spec), effective_spec_digest=digest, contract_sha256=contract or _digest(None),
            diff_sha256=diff, tree_fingerprint=tree, frozen_dir_digest=frozen, environment_digest=env,
            review_policy_digest=_digest(inputs.contract.review.model_dump(mode="json"), self.ledger.list_finding_adjudications(self.run_id)),
            verification_version=VERIFICATION_VERSION, verify_gen=run["integration_verify_gen"],
        )
        return dict(input_digest=digest, binding_sha256=binding.binding_sha256, candidate_fingerprint=tree)

    def record(self, seq: int, identity: dict[str, Any], summary: VerificationSummary, log: Path) -> None:
        checks = summary.checks
        receipt = SelfCheckReceipt(
            task_id=self.task_id, attempt=self.attempt, fence=self.fence, seq=seq, **identity,
            summary_json=_SUMMARY.dump_json(summary).decode(), checks_json=json.dumps([c.model_dump() for c in checks]),
            preexisting_failures=summary.preexisting_failures, newly_failed_cases=summary.newly_failed_cases,
            overlay_errors=summary.overlay_errors, hidden_added_files=summary.hidden_added_files,
            unrestored_artifacts=summary.unrestored_artifacts, tamper=summary.test_tampering_detected,
            red_case_ids=sorted({case for c in checks for case in c.red_case_ids}),
            base_patch_replayed=any(c.base_patch_replayed for c in checks),
            kind=",".join(dict.fromkeys(c.kind for c in checks)), log_ref=str(log),
        )
        self.ledger.record_selfcheck_receipt(receipt)
        self.issued = receipt

    def reusable(self, inputs: Step9Inputs) -> VerificationSummary | None:
        """Only the latest execution witnessed by this host under this fence can be reused."""
        from oh_bros.quality.review_replay import _INDEPENDENT

        r = self.issued
        if (not r or r.tamper or r.overlay_errors or r.unrestored_artifacts or r.hidden_added_files
                or r.base_patch_replayed or r.red_case_ids or r.newly_failed_cases or r.preexisting_failures
                or inputs.direct_workspace or inputs.allow_frozen_path_updates or normalize_task_profile(inputs.task_profile) == "bugfix"):
            return None
        try:
            stored = self.ledger.get_latest_selfcheck_receipt(self.task_id, self.attempt)
            if not stored or r.fence != self.fence or stored != r:
                return None
            summary = _SUMMARY.validate_json(stored.summary_json)
            logical = build_logical_checks([(self.task_id, c) for c in inputs.checks], promote_red=False)
            if (not summary.all_passed or summary.tampered_files or not logical
                    or len(logical) != len(inputs.checks) or len(summary.checks) != len(logical)):
                return None
            _, safe = _execution_plan(logical, inputs.work_dir, inputs.environment(), r.binding_sha256, False, {}, inputs.work_dir)
            for c, result in zip(logical, summary.checks, strict=True):
                if (c.original_mode != "must_pass" or c.logical_id not in safe or _resource_bucket(c.cmd) not in {"heavy_pytest", "static"}
                        or _INDEPENDENT.search(f"{c.cmd} {c.original_id} {inputs.checks[c.ordinal].text}")
                        or not result.passed or result.exit_code != 0 or result.mode != "must_pass"
                        or (result.id, result.cmd, result.kind) != (c.original_id, c.cmd, c.kind)
                        or result.kind not in {"behavioral", "static"}):
                    return None
            identity = self.identity(inputs, _manifest(inputs.work_dir, hydration_links=self.hydration_links)[1])
            if all(getattr(r, k) == v for k, v in identity.items()):
                return summary
        except _UnsafePortal:
            self.issued = None
        except Exception:
            return None
        return None


def _project(work_dir: Path, result: dict[str, Any], commands: set[str]) -> None:
    portal = work_dir / SELFCHECK_PORTAL_DIRNAME
    with suppress(FileExistsError):
        portal.mkdir()

    # Check output and case names can echo commands, including those of other checks.
    def clean(text: str) -> str:
        for command in commands:
            if command:
                text = text.replace(command, "[command]")
        return text

    data: dict[str, Any] = {k: result[k] for k in ("seq", "all_passed", "error", "capped", "test_tampering_detected") if k in result}
    for key in ("newly_failed_cases", "preexisting_failures", "tampered_files"):
        data[key] = [clean(item) for item in result[key]]
    data["checks"] = [
        dict(id=clean(c["id"]), mode=c["mode"], kind=c["kind"], passed=c["passed"],
             exit_code=c["exit_code"], duration_s=c["duration_s"], excerpt=clean(c["excerpt"]))
        for c in result["checks"]
    ]
    seq = result["seq"]
    filename = f"selfcheck-{seq}.result.json"
    pointer = {"seq": seq, "all_passed": result["all_passed"], "result_file": filename}
    with _portal_dir_fd(portal) as fd:
        base = portal if fd is None else Path()
        for name, payload in ((filename, data), ("selfcheck_latest.json", pointer)):
            tmp = base / secrets.token_hex(16)
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
            with os.fdopen(os.open(tmp, flags, 0o600, dir_fd=fd), "wb") as stream:
                stream.write(json.dumps(payload).encode())
                if name == filename:
                    with suppress(OSError, NotImplementedError):
                        if sys.platform == "win32":
                            os.chmod(tmp, 0o444)
                        else:
                            os.fchmod(stream.fileno(), 0o444)
            os.replace(tmp, base / name, src_dir_fd=fd, dst_dir_fd=fd)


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
        self.session: ReceiptSession | None = None
        self.hydration_links: dict[str, dict[str, Any]] = {}
        self.isolated = True
        self.integrity_errors: list[str] = []
        self.tampered = False
        self.reparse_violations: set[str] = set()

    def _reject(self, paths: list[str]) -> None:
        self.tampered = True
        self.reparse_violations.update(paths)
        if self.session:
            self.session.issued = None

    def request_pending(self, work_dir: Path, *, consume: bool = False) -> bool:
        if self.reparse_violations:
            return False
        if unsafe := portal_violations(work_dir):
            self._reject(unsafe)
            return False
        portal = work_dir / SELFCHECK_PORTAL_DIRNAME
        try:
            try:
                with _portal_dir_fd(portal) as fd:
                    marker = portal / SELFCHECK_REQUEST_NAME if fd is None else Path(SELFCHECK_REQUEST_NAME)
                    if not stat.S_ISREG(os.lstat(marker, dir_fd=fd).st_mode):
                        raise OSError("Invalid portal marker")
                    if consume:
                        os.unlink(marker, dir_fd=fd)
                    return True
            except FileNotFoundError:
                request = self.attempt_dir / SELFCHECK_REQUEST_NAME
                if not stat.S_ISREG(request.lstat().st_mode):
                    raise OSError("Invalid legacy marker")
                if consume:
                    request.unlink()
                return True
        except FileNotFoundError:
            return False
        except OSError:
            self._reject([SELFCHECK_PORTAL_DIRNAME])
            return False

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

    def _publish_monotonic(self, output: Path, result: dict[str, Any], work_dir: Path | None = None,
                           summary: VerificationSummary | None = None) -> None:
        seq = int(result["seq"])
        disk_seq = self._read_seq(output) or 0
        if seq <= max(self._last_published_seq, disk_seq):
            return
        self._publish(output, result)
        self._last_published_seq = seq
        if work_dir is not None:
            if unsafe := portal_violations(work_dir):
                self._reject(unsafe)
                return
            try:
                _project(work_dir, result, {c.cmd for c in summary.checks} if summary else set())
            except OSError:
                self._reject([SELFCHECK_PORTAL_DIRNAME])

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
        **options: Any,
    ) -> dict[str, Any] | None:
        output = self.attempt_dir / SELFCHECK_RESULT_NAME
        projection = None if options.get("direct_workspace") else work_dir

        with self._consume_lock:
            if not self.request_pending(work_dir, consume=True):
                return None
            self._seq += 1
            seq = self._seq
            self._persist_seq(seq)
            capped = seq > self.max_requests

        with self._exec_lock:
            session = self.session
            if session:
                session.issued = None
            if capped:
                result: dict[str, Any] = {
                    "seq": seq,
                    "capped": True,
                    "all_passed": False,
                    "test_tampering_detected": False,
                    "tampered_files": [],
                    "newly_failed_cases": [],
                    "preexisting_failures": [],
                    "checks": [],
                    "error": "selfcheck_request_limit_exceeded",
                }
                self._publish_monotonic(output, result, projection)
                return result

            inputs = Step9Inputs(
                work_dir=work_dir,
                project_root=project_root,
                checks=checks,
                contract=contract,
                freeze_dir=freeze_dir,
                baseline_map=baseline_map,
                extra_env=extra_env,
                **options,
            )
            log = self.attempt_dir / f"selfcheck-{seq}.json"
            summary = VerificationSummary(all_passed=False)
            diagnostic = ""
            try:
                parent = self.attempt_dir.parent.resolve()
                if not self.isolated or parent.is_relative_to(work_dir.resolve()) or inputs.direct_workspace:
                    raise ValueError("No private copy location")
                with _watch_source(work_dir), tempfile.TemporaryDirectory(dir=parent, prefix=".selfcheck-") as tmp:
                    copy = Path(tmp)
                    source_manifest = partial(_manifest, work_dir, hydration_links=self.hydration_links)
                    before = source_manifest()
                    identity = session.identity(inputs, before[1]) if session else {}
                    runtime = {k: v for k, v in inputs.environment().items()
                               if k.upper() in {"VIRTUAL_ENV", "UV_NO_SYNC", "UV_PROJECT_ENVIRONMENT", "PATH", "NODE_PATH"}}
                    replica = inputs.model_copy(update={"work_dir": copy, "extra_env": inputs.extra_env | runtime})
                    if (source_manifest(copy) != before or _manifest(copy, worktree=False)[0] != before[0]
                            or source_manifest() != before or replica.environment() != inputs.environment()):
                        raise ValueError("Copy mismatch")
                    with _mounted_node_modules(work_dir, copy):
                        summary = verify_with_frozen_overlay(**vars(replica))
                    self.tampered |= summary.test_tampering_detected
                    self.integrity_errors.extend(summary.overlay_errors + summary.unrestored_artifacts)
                    write_text_atomic(log, _SUMMARY.dump_json(summary).decode())
                    if (_manifest(copy, worktree=False)[0] != before[0] or (copy / ".git").exists() or source_manifest() != before
                            or (session and identity != session.identity(inputs, before[1]))):
                        raise ValueError("Candidate changed")
                if session and seq == self._seq and not self.reparse_violations:
                    if not session.ledger.refresh_lease(session.fence):
                        raise ValueError("Lost verification fence")
                    session.record(seq, identity, summary, log)
            except Exception as exc:
                if isinstance(exc, _UnsafePortal):
                    self._reject(list(exc.args))
                diagnostic = f"selfcheck_unavailable:{type(exc).__name__}"
            result = {
                "seq": seq,
                "all_passed": summary.all_passed and not diagnostic,
                "error": diagnostic,
                "log_ref": log.name if log.is_file() else "",
                "test_tampering_detected": summary.test_tampering_detected,
                "tampered_files": [p[:240] for p in summary.tampered_files[:8]],
                "newly_failed_cases": [p[:240] for p in summary.newly_failed_cases[:8]],
                "preexisting_failures": [p[:240] for p in summary.preexisting_failures[:8]],
                "checks": [
                    {
                        "id": c.id[:120],
                        "mode": c.mode,
                        "kind": c.kind,
                        "passed": c.passed,
                        "exit_code": c.exit_code,
                        "duration_s": c.duration_s,
                        "excerpt": c.excerpt[-500:],
                    }
                    for c in summary.checks
                ][:8],
            }
            self._publish_monotonic(output, result, projection, summary)
            return result

    @staticmethod
    def _publish(output: Path, result: dict[str, Any]) -> None:
        write_text_atomic(output, json.dumps(result, indent=2, ensure_ascii=False))
