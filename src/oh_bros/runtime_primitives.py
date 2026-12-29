"""Shared runtime primitives for process execution, liveness, launchers and failure policy.

Windows: Creates a nested Win32 Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`,
spawns the target process with `CREATE_NO_WINDOW`, assigns it to the Job Object, and
terminates the entire descendant process tree deterministically on cancel/timeout/close.

POSIX (macOS/Linux): Starts child in its own session (`start_new_session=True`) and
signals the entire process group via `os.killpg(SIGTERM -> SIGKILL)`.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import time as watchdog_time
from collections import deque
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager, suppress
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, BinaryIO, Literal, Protocol

from oh_bros.contracts import (
    AgentRecord, BreakerState, CircuitBreakerRecord, CredentialFingerprint, FailureKind, ModelOption, TaskBrief, utc_now_iso,
)
from oh_bros.sandbox_rules import SANDBOX_NATIVE, detect_sandbox_error_signature

IS_WINDOWS = sys.platform == "win32"

_WIN32_BENIGN_HELPER_EXES = frozenset({"conhost.exe", "openconsole.exe"})
_WIN32_ESCAPED_ACCOUNTING_CAP = 2048


@dataclass
class Win32PidStats:
    status: Literal["ok", "gone", "denied", "error"]
    ctime: tuple[int, int] | None = None
    cpu_s: float = 0.0
    io_bytes: int = 0
    other_io_bytes: int = 0


class Win32EscapedAccounting:
    """Thread-safe high-water-mark accounting for escaped Win32 descendants."""

    def __init__(self, cap: int = _WIN32_ESCAPED_ACCOUNTING_CAP) -> None:
        self._cap = cap
        self._lock = threading.Lock()
        self._peaks: dict[tuple[int, int, int], tuple[float, int, int]] = {}
        self._active_keys: set[tuple[int, int, int]] = set()
        self._overflow_cpu_s = 0.0
        self._overflow_io_bytes = self._overflow_other_io_bytes = self._overflow_count = 0

    def record(self, pid: int, ctime: tuple[int, int], cpu_s: float, io_bytes: int, other_io_bytes: int = 0) -> None:
        with self._lock:
            self._record_locked((pid, ctime[0], ctime[1]), cpu_s, io_bytes, other_io_bytes)

    def update_live(self, active: dict[tuple[int, int, int], tuple[float, int, int]]) -> None:
        with self._lock:
            self._active_keys = set(active)
            for key, (cpu_s, io_bytes, other_io_bytes) in active.items():
                self._record_locked(key, cpu_s, io_bytes, other_io_bytes)
            self._evict_inactive_locked()

    def _record_locked(self, key: tuple[int, int, int], cpu_s: float, io_bytes: int, other_io_bytes: int) -> None:
        incoming = (max(0.0, cpu_s), max(0, io_bytes), max(0, other_io_bytes))
        current = self._peaks.get(key)
        if current is not None:
            self._peaks[key] = (max(current[0], incoming[0]), max(current[1], incoming[1]), max(current[2], incoming[2]))
            return
        if self._cap > 0 and len(self._peaks) >= self._cap:
            # Never evict a currently-active key: its live counters would be counted twice
            # (once in _overflow_* and again when the same key is recorded next sample).
            self._evict_one_inactive_locked()
        self._peaks[key] = incoming
        self._evict_inactive_locked()

    def _evict_one_inactive_locked(self) -> bool:
        for evicted_key, evicted in self._peaks.items():
            if evicted_key in self._active_keys:
                continue
            del self._peaks[evicted_key]
            self._overflow_cpu_s += evicted[0]
            self._overflow_io_bytes += evicted[1]
            self._overflow_other_io_bytes += evicted[2]
            self._overflow_count += 1
            return True
        return False

    def _evict_inactive_locked(self) -> None:
        if self._cap <= 0:
            return
        while len(self._peaks) > self._cap and self._evict_one_inactive_locked():
            pass

    @property
    def tree_cpu_s(self) -> float:
        with self._lock:
            return self._overflow_cpu_s + sum(peak[0] for peak in self._peaks.values())

    @property
    def tree_io_bytes(self) -> int:
        with self._lock:
            return self._overflow_io_bytes + sum(peak[1] for peak in self._peaks.values())

    @property
    def tree_other_io_bytes(self) -> int:
        with self._lock:
            return self._overflow_other_io_bytes + sum(peak[2] for peak in self._peaks.values())

    @property
    def total_seen_count(self) -> int:
        with self._lock:
            return self._overflow_count + len(self._peaks)

    @property
    def active_count(self) -> int:
        with self._lock:
            return len(self._active_keys)

    def known_escaped_pids(self) -> list[tuple[int, tuple[int, int]]]:
        """Return only currently-active escaped identities, never dead tombstones.

        Tombstones in `_peaks` still contribute to cumulative counters, but seeding a
        snapshot/termination from a dead PID allows a recycled PID to be misidentified.
        """
        with self._lock:
            return [(pid, (high, low)) for pid, high, low in sorted(self._active_keys)]


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    ntdll = ctypes.WinDLL("ntdll")

    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS = 9
    JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS = 3
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
    ERROR_MORE_DATA = 234
    PROCESS_ALL_ACCESS = 0x1F0FFF
    PROCESS_TERMINATE = 0x0001
    PROCESS_SET_QUOTA = 0x0100
    PROCESS_SUSPEND_RESUME = 0x0800
    PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    TH32CS_SNAPPROCESS = 0x00000002
    CREATE_NO_WINDOW = 0x08000000
    CREATE_NEW_PROCESS_GROUP = 0x00000200
    CREATE_SUSPENDED = 0x00000004
    MAX_PATH = 260

    class PROCESSENTRY32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", ctypes.c_long),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * MAX_PATH),
        ]

    class FILETIME(ctypes.Structure):
        _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

    class IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_int64),
            ("PerJobUserTimeLimit", ctypes.c_int64),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
            ("IoInfo", IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
    kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    kernel32.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
    ]
    kernel32.SetInformationJobObject.restype = wintypes.BOOL
    kernel32.QueryInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    kernel32.QueryInformationJobObject.restype = wintypes.BOOL
    kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel32.TerminateJobObject.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel32.TerminateProcess.restype = wintypes.BOOL
    kernel32.GetProcessTimes.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
        ctypes.POINTER(FILETIME),
    ]
    kernel32.GetProcessTimes.restype = wintypes.BOOL
    kernel32.GetProcessIoCounters.argtypes = [wintypes.HANDLE, ctypes.POINTER(IO_COUNTERS)]
    kernel32.GetProcessIoCounters.restype = wintypes.BOOL
    kernel32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    kernel32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    kernel32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
    kernel32.Process32FirstW.restype = wintypes.BOOL
    kernel32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(PROCESSENTRY32W)]
    kernel32.Process32NextW.restype = wintypes.BOOL
    ntdll.NtResumeProcess.argtypes = [wintypes.HANDLE]
    ntdll.NtResumeProcess.restype = ctypes.c_long

    def _win32_open_for_job(pid: int, access: int) -> int | None:
        handle = kernel32.OpenProcess(access, False, pid)
        if not handle:
            handle = kernel32.OpenProcess(PROCESS_ALL_ACCESS, False, pid)
        return handle

    def _win32_resume_process(pid: int) -> None:
        handle = _win32_open_for_job(pid, PROCESS_SUSPEND_RESUME)
        if not handle:
            raise OSError(ctypes.get_last_error(), "OpenProcess for resume failed")
        try:
            status = ntdll.NtResumeProcess(handle)
            if status != 0:
                raise OSError(f"NtResumeProcess failed with NTSTATUS 0x{status & 0xffffffff:08X}")
        finally:
            kernel32.CloseHandle(handle)

    def _win32_process_create_time(pid: int) -> tuple[int, int] | None:
        h = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not h:
            return None
        try:
            c, e, k, u = FILETIME(), FILETIME(), FILETIME(), FILETIME()
            if kernel32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return (c.dwHighDateTime, c.dwLowDateTime)
            return None
        finally:
            kernel32.CloseHandle(h)

    def _win32_query_pid_details(pid: int) -> Win32PidStats:
        h = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not h:
            err = ctypes.get_last_error()
            if err == 5:  # ERROR_ACCESS_DENIED
                return Win32PidStats(status="denied")
            if err == 87:  # ERROR_INVALID_PARAMETER
                return Win32PidStats(status="gone")
            return Win32PidStats(status="error")
        try:
            c, e, k, u = FILETIME(), FILETIME(), FILETIME(), FILETIME()
            if not kernel32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return Win32PidStats(status="error")
            user_100ns = (int(u.dwHighDateTime) << 32) | int(u.dwLowDateTime)
            kernel_100ns = (int(k.dwHighDateTime) << 32) | int(k.dwLowDateTime)
            cpu_s = (user_100ns + kernel_100ns) * 1e-7
            io_bytes = other_io_bytes = 0
            counters = IO_COUNTERS()
            if kernel32.GetProcessIoCounters(h, ctypes.byref(counters)):
                io_bytes = int(counters.ReadTransferCount + counters.WriteTransferCount)
                other_io_bytes = int(counters.OtherTransferCount)
            return Win32PidStats(status="ok", ctime=(int(c.dwHighDateTime), int(c.dwLowDateTime)), cpu_s=cpu_s, io_bytes=io_bytes, other_io_bytes=other_io_bytes)
        finally:
            kernel32.CloseHandle(h)

    def _win32_job_pids(job_handle: int) -> set[int] | None:
        query = getattr(kernel32, "QueryInformationJobObject", None)
        if not callable(query):
            return None
        cap = 64
        for _ in range(5):
            class _PidList(ctypes.Structure):
                _fields_ = [
                    ("NumberOfAssignedProcesses", wintypes.DWORD),
                    ("NumberOfProcessIdsInList", wintypes.DWORD),
                    ("ProcessIdList", ctypes.c_size_t * cap),
                ]

            buf = _PidList()
            ok = query(
                job_handle,
                JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS,
                ctypes.byref(buf),
                ctypes.sizeof(buf),
                None,
            )
            if ok:
                count = min(int(buf.NumberOfProcessIdsInList), cap)
                return {int(buf.ProcessIdList[i]) for i in range(count) if int(buf.ProcessIdList[i]) > 0}
            err = ctypes.get_last_error()
            if err == ERROR_MORE_DATA:
                cap = min(4096, max(cap * 2, int(buf.NumberOfAssignedProcesses) + 16))
                continue
            return None
        return None

    def _win32_descendant_snapshot(
        seed_pids: int | set[int],
        *,
        root_pid: int | None = None,
        root_ctime: tuple[int, int] | None = None,
        seed_ctimes: dict[int, tuple[int, int]] | None = None,
    ) -> tuple[set[int], dict[int, str], bool]:
        """One-process-table snapshot with root/edge creation-time safety."""
        if isinstance(seed_pids, int):
            seeds = {seed_pids}
            if root_pid is None:
                root_pid = seed_pids
        else:
            seeds = set(seed_pids)
        ctime_cache: dict[int, tuple[int, int] | None] = {}

        def ctime_of(pid: int) -> tuple[int, int] | None:
            if pid not in ctime_cache:
                ctime_cache[pid] = _win32_process_create_time(pid)
            return ctime_cache[pid]

        desc_pids = set(seeds)
        seed_floors: dict[int, tuple[int, int]] = {}
        for pid, expected in (seed_ctimes or {}).items():
            if pid == root_pid or pid not in desc_pids:
                continue
            details = _win32_query_pid_details(pid)
            if details is not None and details.status == "ok" and details.ctime == expected:
                # Live, verified seed: keep it and pin its ctime as the BFS floor.
                ctime_cache[pid] = expected
                seed_floors[pid] = expected
            else:
                # A dead seed may still be the recorded Toolhelp parent of live children
                # (e.g. an escaped launcher stub that exited after spawning a grandchild).
                # Walk those children using the seed ctime as a floor, but never report the
                # dead/recycled/unprovable seed itself.
                desc_pids.discard(pid)
                if details is not None and details.status == "gone":
                    seed_floors[pid] = expected

        root_walkable = False
        root_floor: tuple[int, int] | None = None
        if root_pid is not None and root_ctime is not None:
            root_details = _win32_query_pid_details(root_pid)
            if root_details.status == "ok" and root_details.ctime is not None:
                ctime_cache[root_pid] = root_details.ctime
                if root_details.ctime == root_ctime:
                    root_walkable = root_pid in desc_pids
                    root_floor = root_ctime
                else:
                    desc_pids.discard(root_pid)  # PID reused by an unrelated process.
            elif root_details.status == "gone":
                # The root already exited, but Toolhelp still records its (possibly live)
                # children under the dead PID. Walk them with the root ctime as a floor so
                # an older pre-existing process masquerading as a child cannot pass.
                root_walkable = True
                root_floor = root_ctime
                desc_pids.discard(root_pid)
            else:  # denied/error: cannot prove identity or parentage.
                desc_pids.discard(root_pid)
        elif root_pid is not None:
            root_walkable = root_pid in desc_pids

        snap = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if not snap or snap == wintypes.HANDLE(-1).value:
            return desc_pids, {}, False

        children_map: dict[int, list[int]] = {}
        exe_all: dict[int, str] = {}
        complete = False
        try:
            entry = PROCESSENTRY32W()
            entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            ctypes.set_last_error(0)
            ok = kernel32.Process32FirstW(snap, ctypes.byref(entry))
            while ok:
                pid = int(entry.th32ProcessID)
                children_map.setdefault(int(entry.th32ParentProcessID), []).append(pid)
                exe_all[pid] = str(entry.szExeFile)
                ctypes.set_last_error(0)
                ok = kernel32.Process32NextW(snap, ctypes.byref(entry))
            complete = ctypes.get_last_error() == 18  # ERROR_NO_MORE_FILES
        finally:
            kernel32.CloseHandle(snap)

        stack = list(desc_pids)
        stack.extend(pid for pid in seed_floors if pid not in desc_pids)
        if root_walkable and root_pid is not None and root_pid not in desc_pids:
            stack.append(root_pid)
        while stack:
            parent = stack.pop()
            parent_ctime = ctime_of(parent)
            if parent == root_pid and root_floor is not None:
                parent_ctime = root_floor
            elif parent in seed_floors:
                parent_ctime = seed_floors[parent]
            for child in children_map.get(parent, ()):
                if child in desc_pids:
                    continue
                if child == root_pid and not root_walkable:
                    continue
                child_ctime = ctime_of(child)
                if parent_ctime is not None and child_ctime is not None and child_ctime < parent_ctime:
                    continue
                desc_pids.add(child)
                stack.append(child)
        return desc_pids, {pid: exe for pid, exe in exe_all.items() if pid in desc_pids}, complete

    def _win32_snapshot_descendants(
        root_pid: int,
        *,
        root_ctime: tuple[int, int] | None = None,
        extra_seeds: list[tuple[int, tuple[int, int]]] | None = None,
    ) -> list[tuple[int, tuple[int, int] | None]]:
        seeds = {root_pid}
        seed_ctimes: dict[int, tuple[int, int]] = {}
        if root_ctime is not None:
            seed_ctimes[root_pid] = root_ctime
        for pid, ctime in extra_seeds or ():
            if pid == root_pid:
                continue
            seeds.add(pid)
            seed_ctimes[pid] = ctime
        desc_pids, _exe_by_pid, _complete = _win32_descendant_snapshot(
            seeds, root_pid=root_pid, root_ctime=root_ctime, seed_ctimes=seed_ctimes
        )
        result: list[tuple[int, tuple[int, int] | None]] = []
        for pid in desc_pids:
            if pid == root_pid:
                continue
            # Always query the live creation time: a discovered descendant may have been
            # assigned a PID that a tracked (now exited) seed previously owned, so the
            # stale recorded seed ctime must never be reported as its live identity.
            result.append((pid, _win32_process_create_time(pid)))
        return result

    def _win32_kill_descendants(descendants: list[tuple[int, tuple[int, int] | None]]) -> None:
        for pid, orig_ctime in descendants:
            if orig_ctime is None:
                continue
            h = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_TERMINATE, False, pid)
            if not h:
                continue
            try:
                c, e, k, u = FILETIME(), FILETIME(), FILETIME(), FILETIME()
                if not kernel32.GetProcessTimes(h, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                    continue
                current_ctime = (int(c.dwHighDateTime), int(c.dwLowDateTime))
                if current_ctime != orig_ctime:
                    continue
                kernel32.TerminateProcess(h, 137)
            finally:
                kernel32.CloseHandle(h)


class Win32JobHandle:
    """Thin RAII wrapper around a Win32 Job Object with KILL_ON_JOB_CLOSE."""

    def __init__(self) -> None:
        self.handle: int | None = None
        if sys.platform == "win32":
            h = kernel32.CreateJobObjectW(None, None)
            if not h:
                raise OSError(ctypes.get_last_error(), "CreateJobObjectW failed")
            info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
            info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            ok = kernel32.SetInformationJobObject(
                h,
                JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
                ctypes.byref(info),
                ctypes.sizeof(info),
            )
            if not ok:
                err = ctypes.get_last_error()
                kernel32.CloseHandle(h)
                raise OSError(err, "SetInformationJobObject failed")
            self.handle = int(h)

    def assign_pid(self, pid: int) -> bool:
        if sys.platform == "win32" and self.handle:
            proc_handle = _win32_open_for_job(pid, PROCESS_SET_QUOTA | PROCESS_TERMINATE)
            if not proc_handle:
                return False
            try:
                return bool(kernel32.AssignProcessToJobObject(self.handle, proc_handle))
            finally:
                kernel32.CloseHandle(proc_handle)
        return False

    def terminate(self, exit_code: int = 1) -> None:
        if sys.platform == "win32" and self.handle:
            kernel32.TerminateJobObject(self.handle, exit_code)

    def close(self) -> None:
        if sys.platform == "win32" and self.handle:
            kernel32.CloseHandle(self.handle)
            self.handle = None


@dataclass
class StdinWriteReceipt:
    expected_bytes: int
    written_bytes: int
    payload_sha256: str
    completed: bool = False
    flush_ok: bool = False
    close_ok: bool = False
    error_kind: str = ""


@dataclass
class ManagedProcess:
    popen: subprocess.Popen[bytes]
    job: Win32JobHandle | None = None
    assigned_to_job: bool = False
    stdin_thread: threading.Thread | None = None
    root_ctime: tuple[int, int] | None = None
    escaped_accounting: Win32EscapedAccounting = field(default_factory=Win32EscapedAccounting)
    stdin_receipt: StdinWriteReceipt | None = None
    stdin_done: threading.Event = field(default_factory=threading.Event)

    def collect_stdin_receipt(self, timeout_s: float = 0.5) -> StdinWriteReceipt | None:
        """Collect after reaping and draining. A late writer cannot mutate the returned snapshot."""
        if self.stdin_receipt is None:
            return None
        if not self.stdin_done.wait(timeout_s):
            return replace(self.stdin_receipt, completed=False, error_kind="write_unconfirmed")
        return replace(self.stdin_receipt)

    @property
    def pid(self) -> int:
        return self.popen.pid

    @property
    def job_handle(self) -> int | None:
        if self.job is not None and self.assigned_to_job:
            handle = getattr(self.job, "handle", None)
            return int(handle) if handle is not None else None
        return None

    def poll(self) -> int | None:
        return self.popen.poll()

    def terminate_tree(self, grace_s: float = 3.0) -> None:
        """Deterministically kill the child and all descendant processes."""
        if sys.platform == "win32":
            # Snapshot descendants (and currently-live escaped PIDs) BEFORE killing root so
            # MSIX/breakaway children are never orphaned. Creation times prevent PID-reuse
            # kills, and stale escaped tombstones are never used as seeds. Seed live job PIDs
            # too: a child may have escaped the job after the (possibly recycled) root exited.
            live_escaped = self.escaped_accounting.known_escaped_pids()
            seed_ctimes: dict[int, tuple[int, int]] = {pid: ctime for pid, ctime in live_escaped}
            job_handle = self.job_handle
            if job_handle:
                for pid in _win32_job_pids(job_handle) or ():
                    if pid == self.popen.pid or pid in seed_ctimes:
                        continue
                    ctime = _win32_process_create_time(pid)
                    if ctime is not None:
                        seed_ctimes[pid] = ctime
            extra_seeds = list(seed_ctimes.items())
            descendants: dict[int, tuple[int, int] | None] = dict(extra_seeds)
            for pid, ctime in _win32_snapshot_descendants(
                self.popen.pid, root_ctime=self.root_ctime, extra_seeds=extra_seeds
            ):
                if ctime is not None or pid not in descendants:
                    descendants[pid] = ctime
            if self.job and self.assigned_to_job:
                self.job.terminate(exit_code=137)
            elif self.popen.poll() is None:
                with suppress(OSError):
                    self.popen.kill()
            _win32_kill_descendants(list(descendants.items()))
            try:
                self.popen.wait(timeout=grace_s)
            except subprocess.TimeoutExpired:
                pass
            # Second sweep in case a child spawned mid-teardown. Refresh escaped seeds while
            # retaining the pre-kill job seeds, which may still parent late escapees.
            second_seed_ctimes = {pid: ctime for pid, ctime in self.escaped_accounting.known_escaped_pids()}
            for pid, ctime in seed_ctimes.items():
                second_seed_ctimes.setdefault(pid, ctime)
            _win32_kill_descendants(
                _win32_snapshot_descendants(
                    self.popen.pid,
                    root_ctime=self.root_ctime,
                    extra_seeds=list(second_seed_ctimes.items()),
                )
            )
            self.close()
            return

        # start_new_session makes the root PID the group ID even after the root exits.
        pgid = self.popen.pid
        deadline = time.monotonic() + max(0.0, grace_s)
        group_alive = True
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            group_alive = False
        except OSError:
            if self.popen.poll() is None:
                with suppress(OSError):
                    self.popen.terminate()

        if self.popen.poll() is None:
            remaining = max(0.0, deadline - time.monotonic())
            with suppress(subprocess.TimeoutExpired):
                self.popen.wait(timeout=remaining)

        while group_alive:
            try:
                os.killpg(pgid, 0)
            except (ProcessLookupError, PermissionError, OSError):
                group_alive = False
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.05, remaining))

        if group_alive:
            with suppress(ProcessLookupError, OSError):
                os.killpg(pgid, signal.SIGKILL)
        if self.popen.poll() is None:
            with suppress(OSError):
                self.popen.kill()
            with suppress(subprocess.TimeoutExpired):
                self.popen.wait(timeout=2.0)
        self.close()

    def close(self) -> None:
        if self.job is not None:
            self.job.close()
            self.job = None
        if self.stdin_thread is not None and self.stdin_thread.is_alive():
            self.stdin_thread.join(timeout=0.5)
        if self.popen.stdin is not None:
            with suppress(OSError, ValueError):
                self.popen.stdin.close()
            self.popen.stdin = None


def _write_stdin(
    stdin_pipe: BinaryIO, payload: bytes, receipt: StdinWriteReceipt | None = None,
    done: threading.Event | None = None,
) -> StdinWriteReceipt:
    receipt = receipt or StdinWriteReceipt(len(payload), 0, hashlib.sha256(payload).hexdigest())
    try:
        remaining = memoryview(payload)
        while remaining:
            n = stdin_pipe.write(remaining)
            if not n or not 0 < n <= len(remaining):
                raise OSError("invalid stdin write count")
            receipt.written_bytes += n
            remaining = remaining[n:]
        stdin_pipe.flush()
        receipt.flush_ok = True
    except Exception as exc:
        receipt.error_kind = type(exc).__name__
    finally:
        try:
            stdin_pipe.close()
            receipt.close_ok = True
        except Exception as exc:
            receipt.error_kind = receipt.error_kind or type(exc).__name__
        finally:
            receipt.completed = True
            if done is not None:
                done.set()
    return receipt


def spawn_managed_process(
    argv: list[str] | str,
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
    stdin_bytes: bytes | None = None,
    keep_stdin_open: bool = False,
    stdout_target: int | BinaryIO = subprocess.PIPE,
    stderr_target: int | BinaryIO = subprocess.PIPE,
) -> ManagedProcess:
    """Spawn a child process attached to a dedicated OS process-tree guard.

    When `keep_stdin_open=False` (default), a dedicated writer sends any supplied stdin payload
    and closes the pipe at EOF while the caller drains stdout and stderr. When
    `keep_stdin_open=True`, `popen.stdin` is opened as a live `PIPE` and kept open for
    bidirectional protocols (e.g. newline-delimited JSON-RPC over stdio).
    """
    stdin_target = subprocess.PIPE if (stdin_bytes is not None or keep_stdin_open) else subprocess.DEVNULL
    job: Win32JobHandle | None = None
    creationflags = 0
    if sys.platform == "win32":
        # CREATE_SUSPENDED guarantees 0ms race window so launcher stubs (e.g. venvlauncher / cmd)
        # cannot spawn descendants before entering the KILL_ON_JOB_CLOSE Job Object.
        try:
            job = Win32JobHandle()
            creationflags = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED
        except OSError:
            job = None
            creationflags = CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP

    try:
        if sys.platform == "win32":
            proc = subprocess.Popen(
                argv,
                cwd=str(cwd),
                env=env,
                stdin=stdin_target,
                stdout=stdout_target,
                stderr=stderr_target,
                creationflags=creationflags,
            )
        else:
            proc = subprocess.Popen(
                argv,
                cwd=str(cwd),
                env=env,
                stdin=stdin_target,
                stdout=stdout_target,
                stderr=stderr_target,
                start_new_session=True,
            )
    except BaseException:
        if job is not None:
            job.close()
        raise

    managed = ManagedProcess(popen=proc, job=job)
    try:
        if sys.platform == "win32":
            # Capture identity before resuming a suspended child (zero-ms PID-reuse race).
            managed.root_ctime = _win32_process_create_time(proc.pid)
            if job is not None:  # The child was created suspended.
                managed.assigned_to_job = job.assign_pid(proc.pid)
                if not managed.assigned_to_job:
                    job.close()
                    managed.job = None
                _win32_resume_process(proc.pid)

        if stdin_bytes is not None and proc.stdin is not None:
            if keep_stdin_open:
                if stdin_bytes:
                    proc.stdin.write(stdin_bytes)
                    proc.stdin.flush()
            else:
                stdin_pipe = proc.stdin
                managed.stdin_receipt = StdinWriteReceipt(len(stdin_bytes), 0, hashlib.sha256(stdin_bytes).hexdigest())
                managed.stdin_thread = threading.Thread(
                    target=_write_stdin, args=(stdin_pipe, stdin_bytes, managed.stdin_receipt, managed.stdin_done), daemon=True
                )
                proc.stdin = None
                try:
                    managed.stdin_thread.start()
                except RuntimeError:
                    stdin_pipe.close()
                    raise
        return managed
    except BaseException:
        # No caller owns this child yet. Close Popen's pipes and reap it on failure.
        with proc:
            try:
                proc.kill()
            finally:
                if managed.job is not None and managed.assigned_to_job:
                    managed.job.terminate(1)
                managed.close()
        raise


class _LivenessSample(Protocol):
    source: str
    reliable: bool
    tree_cpu_s: float
    root_cpu_s: float
    tree_io_bytes: int
    total_processes: int
    tcp_established: bool | None
    worktree_sig: tuple[int, int, int] | None


_SPINNER_RE = re.compile(r"[\u2800-\u28ff]+")
_STDERR_NORM_RE = re.compile(
    r"\b\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\b"
    r"|\b\d{2}:\d{2}:\d{2}(?:\.\d+)?\b"
    r"|\b0x[0-9a-fA-F]+\b"
    r"|\b\d+(?:\.\d+)?\b"
)


def _now() -> float:
    return watchdog_time.monotonic()


def _normalize_stderr_line(line: str) -> str:
    stripped = _SPINNER_RE.sub("", line)
    return " ".join(_STDERR_NORM_RE.sub("#", stripped).split())


@dataclass
class ActivityWatchdog:
    total_timeout_s: float
    tool_idle_timeout_s: float = 300.0
    reasoning_timeout_s: float = 420.0
    started_at: float = field(default_factory=_now)
    last_event_at: float = field(default_factory=_now)
    last_semantic_at: float = field(default_factory=_now, kw_only=True)
    thinking_started_at: float | None = field(default=None, kw_only=True)
    in_tool_call: bool = False
    tool_started_at: float | None = None
    active_call_ids: set[str] = field(default_factory=set)
    effort: str = field(default="high", kw_only=True)
    dead_tool_idle_s: float = field(default=90.0, kw_only=True)
    dead_reasoning_idle_s: float = field(default=120.0, kw_only=True)
    tool_active_ceiling_s: float = field(default=480.0, kw_only=True)
    buffered_active_ceiling_s: float | None = field(default=None, kw_only=True)
    remote_wait_ceiling_s: float | None = field(default=None, kw_only=True)
    suspect_window_s: float = field(default=10.0, kw_only=True)
    buffers_tool_start: bool = field(default=False, kw_only=True)
    spin_budget_s: float = field(default=90.0, kw_only=True)
    sandbox_hang_s: float = field(default=180.0, kw_only=True)

    def __post_init__(self) -> None:
        self.last_t2_at: float = self.last_event_at
        # Idle time tracks structured progress. Sandbox recovery also accepts CPU/worktree activity.
        self.last_progress_at = self.last_event_at
        self._partial_stdout_at: float | None = None
        self._last_progress_at: float = self.last_event_at
        self.last_semantic_at = self.last_event_at
        self.thinking_started_at = None
        self.verdict: str | None = None
        self.attribution: str | None = None
        self.state: str = "active"
        self.suspect_since: float | None = None
        self.spin_started_at: float | None = None
        self.last_tcp_established: bool | None = None
        self._last_sample: _LivenessSample | None = None
        self._last_valid_root_baseline: tuple[str, float, float] | None = None
        self._last_worktree_sig: tuple[int, int, int] | None = None
        self._last_cpu_delta_s: float = 0.0
        self._last_io_delta_bytes: int = 0
        self._last_counters_complete: bool = True
        self._last_pids_complete: bool = True
        self._last_root_stats_ok: bool = True
        self._last_other_io_delta_bytes: int = 0
        self._last_escaped_processes: int = 0
        self._stderr_seen: deque[str] = deque(maxlen=64)
        self._dup_stderr_bytes: int = 0
        self._t2_active_since_t1: bool = False
        self._sandbox_errors_observed: bool = False
        self._sandbox_error_at: float | None = None
        self._triggered: bool = False
        self._terminal_reason: str = ""
        self._terminal_phase: str | None = None
        self._terminal_diag: dict[str, Any] | None = None

    @property
    def phase(self) -> str:
        if self._terminal_phase is not None:
            return self._terminal_phase
        return "tool_wait" if (self.in_tool_call and not self.buffers_tool_start) else "model_wait"

    def _effective_remote_wait_ceiling(self) -> float:
        if self.remote_wait_ceiling_s is not None:
            return float(self.remote_wait_ceiling_s)
        effort_key = (self.effort or "high").strip().lower()
        if effort_key in ("xhigh", "max"):
            return max(660.0, float(self.reasoning_timeout_s))
        if effort_key == "high":
            return max(540.0, float(self.reasoning_timeout_s))
        return max(360.0, float(self.reasoning_timeout_s))

    def _effective_buffered_active_ceiling(self) -> float:
        if self.buffered_active_ceiling_s is not None:
            return float(self.buffered_active_ceiling_s)
        return max(540.0, self._effective_remote_wait_ceiling())

    def _advance_progress_ts(self, now: float) -> float:
        """Return a timestamp strictly after any observed sandbox-error anchor."""
        if self._sandbox_error_at is not None:
            anchor = max(self.last_event_at, self._last_progress_at, self._sandbox_error_at)
            return now if now > anchor else math.nextafter(anchor, math.inf)
        return now

    def sampling_cadence_s(self) -> float:
        """Return steady 10s sampling cadence, tightening to 5s past 75% warning or during SUSPECT."""
        if self.state == "suspect":
            return 5.0
        now = watchdog_time.monotonic()
        if self.total_timeout_s > 0 and now >= self.started_at + 0.75 * self.total_timeout_s:
            return 5.0
        if self.phase == "tool_wait":
            threshold = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
        else:
            dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
            t2_anchor = max(self.last_progress_at, self.last_t2_at)
            t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s
            if t2_active:
                threshold = self._effective_buffered_active_ceiling()
            elif self.last_tcp_established is False and self._last_counters_complete and self._last_pids_complete:
                threshold = dead_reasoning_s
            else:
                threshold = self._effective_remote_wait_ceiling()
        if threshold > 0 and now >= self.last_progress_at + 0.75 * threshold:
            return 5.0
        return 10.0

    def mark_stdout_activity(self) -> None:
        """Register partial stdout bytes before a full JSONL newline delimiter arrives."""
        if self._triggered:
            return
        now = watchdog_time.monotonic()
        # Windows `watchdog_time.monotonic()` uses GetTickCount64 (~15.6ms resolution); advance by 1 ULP
        # when partial bytes arrive within the same tick so observers see monotonic progress.
        if self._sandbox_error_at is not None:
            self.last_event_at = self._advance_progress_ts(now)
        else:
            self.last_event_at = now if now > self.last_event_at else math.nextafter(self.last_event_at, math.inf)
        self._partial_stdout_at = self.last_event_at
        if self._sandbox_error_at is not None and now <= self.last_progress_at + 2.0:
            self._last_progress_at = self.last_event_at

    def mark_event(self, *, event_type: str = "other", call_id: str | None = None) -> None:
        if self._triggered:
            return
        now = watchdog_time.monotonic()
        # A healthy event arriving within the same ~15.6ms Windows tick as `record_sandbox_error()`
        # must still land strictly after `_sandbox_error_at`, so it reliably disarms the silent cutoff.
        # Without an observed sandbox error, keep the plain event timestamp (no needless ULP drift).
        self.last_event_at = self._advance_progress_ts(now)
        self._partial_stdout_at = None
        if event_type == "thinking_delta":
            if self.thinking_started_at is None:
                self.thinking_started_at = now
        elif event_type in (
            "session_started", "tool_start", "tool_end", "message", "text_delta", "final", "turn_end", "error",
        ):
            self.last_semantic_at = self.last_event_at
            self.thinking_started_at = None
        else:
            if self.thinking_started_at is None:
                self.last_semantic_at = self.last_event_at
            if event_type != "thinking":
                return
        self.last_progress_at = self.last_event_at
        self._last_progress_at = self.last_event_at
        self.last_t2_at = max(self.last_t2_at, self.last_event_at)
        self._t2_active_since_t1 = False
        self.suspect_since = None
        self.spin_started_at = None
        self.state = "active"
        if event_type == "tool_start":
            if call_id:
                self.active_call_ids.add(call_id)
            self.in_tool_call = True
            if self.tool_started_at is None or not self.active_call_ids:
                self.tool_started_at = now
        elif event_type in ("tool_end", "message", "final", "turn_end"):
            if event_type in ("final", "turn_end"):
                self.active_call_ids.clear()
            elif event_type == "tool_end":
                if call_id:
                    self.active_call_ids.discard(call_id)
                else:
                    self.active_call_ids.clear()
            # `message` clears stale anonymous `in_tool_call` (when `active_call_ids` is empty) while
            # preserving tracked concurrent tool calls (contract: `test_wave1b_execution_breaker_spec.py:370`).
            self.in_tool_call = bool(self.active_call_ids)
            if not self.in_tool_call:
                self.tool_started_at = None

    def mark_stderr(self, text: str) -> None:
        """Deduplicated stderr tap: only novel normalized non-empty lines advance T2 local work."""
        if self._triggered or not text:
            return
        now = watchdog_time.monotonic()
        for raw_line in text.splitlines(keepends=True):
            normalized = _normalize_stderr_line(raw_line)
            if not normalized or normalized in self._stderr_seen:
                # Account for suppressed/duplicate stderr bytes so OS `tree_io_bytes` cannot bypass dedup.
                self._dup_stderr_bytes += len(raw_line.encode("utf-8", errors="ignore"))
                continue
            self._stderr_seen.append(normalized)
            self.last_t2_at = now
            self._t2_active_since_t1 = True
            if not self._sandbox_hang_active():
                self.suspect_since = None
                self.spin_started_at = None
                self.state = "active"

    def record_sandbox_error(self, *, suppressed_bytes: int = 0) -> None:
        """Signal an observed Windows sandbox spawn error.

        The error itself must never refresh T2 liveness (callers skip `mark_stderr`); instead it arms a
        shorter `sandbox_hang` cutoff that only fires while counters stay incomplete and the process either
        has no ESTABLISHED remote socket or produced no stdout/event/worktree progress since the error.

        `suppressed_bytes` (optional) accounts for the stderr bytes the caller withheld from `mark_stderr`,
        so their writes can never fabricate T2 local work from OS `tree_io_bytes` churn.
        """
        if self._triggered:
            return
        self._sandbox_errors_observed = True
        self._sandbox_error_at = max(watchdog_time.monotonic(), self.last_event_at, self._last_progress_at)
        if suppressed_bytes > 0:
            self._dup_stderr_bytes += suppressed_bytes

    def record_suppressed_stderr_bytes(self, count: int) -> None:
        """Account for mirrored stderr bytes that never reach `mark_stderr` (e.g. after a good shell)."""
        if count > 0:
            self._dup_stderr_bytes += count

    def _sandbox_hang_active(self) -> bool:
        silent_since_sandbox_error = (
            self._sandbox_errors_observed
            and self._sandbox_error_at is not None
            and self._last_progress_at <= self._sandbox_error_at
        )
        # Never cut healthy TCP-established remote reasoning just because counters are incomplete. A shorter
        # `sandbox_hang` cutoff requires an observed sandbox spawn error AND incomplete counters, and either a
        # dead (non-ESTABLISHED) remote socket or zero subsequent stdout/event/worktree progress.
        return (
            not self._last_counters_complete
            and self._sandbox_errors_observed
            and self._sandbox_error_at is not None
            and (self.last_tcp_established is False or silent_since_sandbox_error)
        )

    def record_sample(self, sample: _LivenessSample) -> None:
        """Ingest an OS process-tree/socket/worktree sample and update T2 + spin trackers."""
        if self._triggered:
            return
        now = watchdog_time.monotonic()
        self.last_tcp_established = sample.tcp_established
        self._last_counters_complete = sample.reliable and bool(getattr(sample, "counters_complete", True))
        self._last_pids_complete = sample.reliable and bool(getattr(sample, "pids_complete", True))
        self._last_root_stats_ok = sample.reliable and bool(getattr(sample, "root_stats_ok", True))
        self._last_escaped_processes = int(getattr(sample, "escaped_processes", 0)) if sample.reliable else 0

        worktree_changed = False
        if sample.worktree_sig is not None:
            if self._last_worktree_sig is not None and sample.worktree_sig != self._last_worktree_sig:
                worktree_changed = True
            self._last_worktree_sig = sample.worktree_sig

        delta_tree_cpu_s = 0.0
        delta_root_cpu_s = 0.0
        delta_descendant_cpu_s = 0.0
        delta_tree_io_bytes = 0
        delta_other_io_bytes = 0
        delta_total_processes = 0

        if sample.reliable:
            dup_bytes = self._dup_stderr_bytes
            self._dup_stderr_bytes = 0
            prev = self._last_sample
            cur_desc = max(0.0, sample.tree_cpu_s - sample.root_cpu_s)
            # A source switch (`win32_job` <-> `win32_snapshot`) changes the accounting domain;
            # treat the transition sample as a fresh baseline instead of a phantom T2 spike.
            if prev is not None and prev.source == sample.source:
                delta_tree_cpu_s = max(0.0, sample.tree_cpu_s - prev.tree_cpu_s)
                base = self._last_valid_root_baseline
                if self._last_root_stats_ok and base is not None and base[0] == sample.source:
                    # Root AND descendant deltas must share the exact `[S_last_valid, S_cur]`
                    # interval: pairing a stale root baseline with `prev_desc` fabricated +5s
                    # root-CPU / 0s descendant spin when stats recovered after a transient miss.
                    delta_root_cpu_s = max(0.0, sample.root_cpu_s - base[1])
                    delta_descendant_cpu_s = max(0.0, cur_desc - base[2])
                raw_io_delta = max(0, sample.tree_io_bytes - prev.tree_io_bytes)
                delta_tree_io_bytes = max(0, raw_io_delta - dup_bytes)
                delta_other_io_bytes = max(
                    0,
                    int(getattr(sample, "tree_other_io_bytes", 0))
                    - int(getattr(prev, "tree_other_io_bytes", 0)),
                )
                delta_total_processes = max(0, sample.total_processes - prev.total_processes)
            elif prev is not None:
                # Source switch: all deltas stay 0 and the baseline moves to the new domain.
                self._last_valid_root_baseline = (
                    (sample.source, sample.root_cpu_s, cur_desc) if self._last_root_stats_ok else None
                )
            self._last_sample = sample
            if self._last_root_stats_ok:
                self._last_valid_root_baseline = (sample.source, sample.root_cpu_s, cur_desc)

        self._last_cpu_delta_s = delta_tree_cpu_s
        self._last_io_delta_bytes = delta_tree_io_bytes
        # `tree_other_io_bytes` is diagnostic-only: it must never re-arm T2 local work.
        self._last_other_io_delta_bytes = delta_other_io_bytes

        is_root_spin = (
            sample.reliable
            and self._last_root_stats_ok
            and self._last_counters_complete
            and self._last_pids_complete
            and self.in_tool_call
            and not self.buffers_tool_start
            and delta_root_cpu_s >= 0.25
            and delta_descendant_cpu_s < 0.05
            and delta_tree_io_bytes < 4096
            and delta_total_processes < 1
            and not worktree_changed
        )
        if is_root_spin:
            if self.spin_started_at is None:
                self.spin_started_at = now
        else:
            # Always drop stale spin evidence: an incomplete sample after a spin sample must never
            # inherit `spin_started_at` and fabricate a `tool_spin` verdict.
            self.spin_started_at = None
            t2_progress = (
                delta_tree_cpu_s >= 0.25
                or delta_tree_io_bytes >= 65536
                or delta_total_processes >= 1
                or worktree_changed
            )
            if t2_progress:
                self.last_t2_at = now
                real_progress = delta_tree_cpu_s >= 0.25 or worktree_changed
                if real_progress:
                    # Only real CPU/worktree work disarms a pending sandbox hang; stderr and ambiguous
                    # IO/process-counter churn still count as T2 but never as sandbox progress.
                    self._last_progress_at = self._advance_progress_ts(now)
                self._t2_active_since_t1 = True
            else:
                real_progress = False
            if real_progress or not self._sandbox_hang_active():
                if t2_progress:
                    self.suspect_since = None
                    self.state = "active"

    def _build_diagnostics(self, now: float) -> dict[str, Any]:
        dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        t2_anchor = max(self.last_progress_at, self.last_t2_at)
        t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s
        if self.phase == "tool_wait":
            effective_ceiling_s = float(self.tool_active_ceiling_s)
        elif t2_active:
            effective_ceiling_s = self._effective_buffered_active_ceiling()
        else:
            effective_ceiling_s = self._effective_remote_wait_ceiling()
        return {
            "verdict": self.verdict,
            "attribution": self.attribution,
            "phase": self.phase,
            "state": self.state,
            "silent_s": round(max(0.0, now - self.last_progress_at), 2),
            "semantic_silent_s": round(max(0.0, now - self.last_semantic_at), 2),
            "thinking_elapsed_s": (
                round(max(0.0, now - self.thinking_started_at), 2) if self.thinking_started_at is not None else 0.0
            ),
            "tcp_established": self.last_tcp_established,
            "cpu_delta_s": round(self._last_cpu_delta_s, 4),
            "io_delta_bytes": int(self._last_io_delta_bytes),
            "cpu_active": self._last_cpu_delta_s >= 0.25,
            "other_io_delta_bytes": int(self._last_other_io_delta_bytes),
            "escaped_processes": int(self._last_escaped_processes),
            "counters_complete": self._last_counters_complete,
            "pids_complete": self._last_pids_complete,
            "root_stats_ok": self._last_root_stats_ok,
            "effective_ceiling_s": effective_ceiling_s,
        }

    def _trigger(self, now: float, verdict: str, attribution: str, reason: str) -> tuple[bool, str]:
        self.verdict = verdict
        self.attribution = attribution
        self.state = "stalled"
        self._terminal_phase = self.phase
        self._terminal_reason = reason
        self._terminal_diag = self._build_diagnostics(now)
        self._triggered = True
        return True, reason

    def _enter_or_fire_suspect(self, now: float, verdict: str, attribution: str) -> tuple[bool, str]:
        if self.suspect_window_s <= 0:
            return self._trigger(now, verdict, attribution, "idle_timeout")
        if self.suspect_since is None:
            self.suspect_since = now
            self.state = "suspect"
            return False, ""
        if now >= self.suspect_since + self.suspect_window_s:
            return self._trigger(now, verdict, attribution, "idle_timeout")
        self.state = "suspect"
        return False, ""

    def check(self) -> tuple[bool, str]:
        """Return `(timed_out, reason_code)` where reason is `timeout` or `idle_timeout`."""
        if self._triggered:
            return True, self._terminal_reason

        now = watchdog_time.monotonic()
        if now >= self.started_at + self.total_timeout_s:
            return self._trigger(now, "total_deadline", "task_budget", "timeout")

        t2_anchor = max(self.last_progress_at, self.last_t2_at)
        is_quiet = now >= t2_anchor + 15.0
        # Give an incomplete JSONL frame at most two seconds to finish across an idle deadline.
        partial = self._partial_stdout_at is not None and now < self._partial_stdout_at + 2.0
        idle_anchor = t2_anchor + (2.0 if partial and self.suspect_since is None else 0.0)

        # Sandbox hang backstop applies in BOTH phases: a sandboxed shell can hang in TOOL_WAIT after a
        # sandbox spawn error, where the normal dead-tool cutoff would otherwise win. It is evaluated before
        # stderr-backed T2 activity so a benign stderr line cannot suppress the sandbox cutoff.
        if self._sandbox_hang_active():
            if now >= self._last_progress_at + self.sandbox_hang_s:
                attr = "agent_tool" if self.phase == "tool_wait" else "agent_environment"
                return self._enter_or_fire_suspect(now, "sandbox_hang", attr)

        if self.phase == "tool_wait":
            # T3 TCP is strictly disabled in TOOL_WAIT.
            if now >= self.last_progress_at + self.tool_active_ceiling_s:
                return self._trigger(now, "active_work_ceiling", "agent_tool", "idle_timeout")
            if self.spin_started_at is not None:
                if now >= self.spin_started_at + self.spin_budget_s:
                    return self._trigger(now, "tool_spin", "agent_behavior", "idle_timeout")
                # Root CPU is actively spinning; do not misclassify as zero-CPU `dead_tool_hang`.
                self.suspect_since = None
                self.state = "quiet" if is_quiet else "active"
                return False, ""
            dead_tool_s = min(self.dead_tool_idle_s, self.tool_idle_timeout_s)
            if now >= idle_anchor + dead_tool_s:
                return self._enter_or_fire_suspect(now, "dead_tool_hang", "agent_tool")
            self.suspect_since = None
            self.state = "quiet" if is_quiet else "active"
            return False, ""

        # MODEL_WAIT (not in_tool_call or buffers_tool_start)
        if (
            self.thinking_started_at is not None
            and self.reasoning_timeout_s > 0
            and now >= self.thinking_started_at + float(self.reasoning_timeout_s)
        ):
            return self._trigger(now, "thinking_timeout", "agent_behavior", "idle_timeout")
        dead_reasoning_s = min(self.dead_reasoning_idle_s, self.reasoning_timeout_s)
        remote_ceiling_s = self._effective_remote_wait_ceiling()
        t2_active = self._t2_active_since_t1 and now < t2_anchor + dead_reasoning_s

        if t2_active:
            # Allow a bounded stream startup delay while local work is independently confirmed.
            buffered_anchor = min(self.last_event_at, self.last_progress_at + 10.0)
            if now >= buffered_anchor + self._effective_buffered_active_ceiling():
                attr = "agent_tool" if self.in_tool_call else "agent_environment"
                return self._trigger(now, "active_work_ceiling", attr, "idle_timeout")
            self.suspect_since = None
            self.state = "active"
            return False, ""

        if self.last_tcp_established is False and self._last_counters_complete and self._last_pids_complete:
            if now >= idle_anchor + dead_reasoning_s:
                return self._enter_or_fire_suspect(now, "dead_reasoning_hang", "agent_environment")
        elif now >= self.last_progress_at + remote_ceiling_s:
            return self._enter_or_fire_suspect(now, "model_wait_no_progress", "environment")

        self.suspect_since = None
        self.state = "quiet" if is_quiet else "active"
        return False, ""

    def diagnostics(self) -> dict[str, Any]:
        if self._terminal_diag is not None:
            return dict(self._terminal_diag)
        return self._build_diagnostics(watchdog_time.monotonic())


def _resolve_comspec() -> str:
    comspec = os.environ.get("ComSpec") or os.environ.get("COMSPEC") or ""
    if comspec and os.path.isabs(comspec) and os.path.isfile(comspec):
        return comspec
    system_root = os.environ.get("SystemRoot") or os.environ.get("SYSTEMROOT") or r"C:\Windows"
    return os.path.join(system_root, "System32", "cmd.exe")


def _windows_join_lines(cmd: str) -> str:
    """cmd.exe silently ignores everything after the first newline: chain lines fail-fast with `&&`."""
    parts: list[str] = []
    pending = ""
    for raw in cmd.splitlines():
        line = raw.strip()
        if line.endswith("^"):  # explicit cmd line continuation
            pending += line[:-1].rstrip() + " "
            continue
        line = (pending + line).strip()
        pending = ""
        low = line.lower()
        if not line or low == "rem" or low.startswith("rem ") or line.startswith("::"):
            continue
        parts.append(line)
    if pending.strip():
        parts.append(pending.strip())
    return " && ".join(parts)


def build_shell_invocation(cmd: str) -> str | list[str]:
    """Popen-ready shell invocation that runs `cmd` verbatim (embedded quotes intact) and fail-fast.

    Windows: returns a *string* command line `"<ComSpec>" /d /s /c "<cmd>"`. With `/s`, cmd.exe strips
    exactly the outer quote pair and executes the rest unchanged; `/d` skips registry AutoRun hooks; the
    fully-qualified ComSpec avoids current-directory executable search hijacking.
    POSIX: `["/bin/sh", "-c", cmd]`, with `set -e` prepended for multi-line scripts.
    """
    if IS_WINDOWS:
        inner = _windows_join_lines(cmd) if ("\n" in cmd or "\r" in cmd) else cmd.strip()
        return f'"{_resolve_comspec()}" /d /s /c "{inner}"'
    script = cmd
    if "\n" in cmd.strip():
        script = "set -e\n" + cmd
    return ["/bin/sh", "-c", script]


def parse_dsh_cmd_direct_launch(dsh_cmd_path: Path) -> tuple[list[str], dict[str, str]] | None:
    """Parse `dsh.cmd` to bypass `cmd.exe` and invoke the underlying Electron/Node binary directly.

    Handles the standard layout:
      set "ELECTRON_RUN_AS_NODE=1"
      "%~dp0..\\..\\..\\..\\DeepSeek Harness.exe" --expose-internals "%~dp0...\\cli.js" %*
    """
    if not dsh_cmd_path.exists() or dsh_cmd_path.suffix.lower() not in (".cmd", ".bat"):
        return None
    try:
        text = dsh_cmd_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None

    env_overrides: dict[str, str] = {}
    for m in re.finditer(r'^\s*set\s+"?([A-Za-z_][A-Za-z0-9_]*)=([^"\r\n]*)"?\s*$', text, re.MULTILINE | re.IGNORECASE):
        env_overrides[m.group(1)] = m.group(2)

    base_dir = str(dsh_cmd_path.parent) + os.sep
    # Look for a line containing %~dp0 and %*
    for line in text.splitlines():
        if "%*" not in line or "%~dp0" not in line:
            continue
        expanded = line.replace("%~dp0", base_dir).replace("%*", "").strip()
        # Tokenize quoted and unquoted segments
        tokens = [
            t[0] or t[1]
            for t in re.findall(r'"([^"]+)"|(\S+)', expanded)
            if (t[0] or t[1])
        ]
        if not tokens:
            continue
        exe_path = Path(tokens[0]).resolve()
        if not exe_path.exists():
            continue
        resolved_argv = [str(exe_path)]
        for tok in tokens[1:]:
            if os.sep in tok or tok.endswith(".js"):
                candidate = Path(tok)
                if candidate.exists() or "app.asar" in tok:
                    resolved_argv.append(str(candidate.resolve()) if candidate.exists() else os.path.normpath(tok))
                else:
                    resolved_argv.append(tok)
            else:
                resolved_argv.append(tok)
        return resolved_argv, env_overrides
    return None


EFFORT_RANK: dict[str, int] = {"none": 0, "minimal": 1, "low": 2, "medium": 3, "high": 4, "xhigh": 5, "max": 6}


class RoutingPolicyError(ValueError):
    """A preferences file cannot be used for routing."""


def resolve_effort_for_option(
    allowed_efforts: list[str], target_effort: str | None, min_effort: str | None, *, native_exempt: bool = False,
) -> tuple[str | None, bool]:
    if min_effort is not None and min_effort not in EFFORT_RANK:
        raise RoutingPolicyError(f"Unknown min_effort '{min_effort}'")
    floor = -1 if native_exempt or min_effort is None else EFFORT_RANK.get(min_effort, -1)
    target = max(EFFORT_RANK.get(target_effort, -1) if target_effort is not None else -1, floor)
    ranked = sorted((effort for effort in allowed_efforts if effort in EFFORT_RANK), key=EFFORT_RANK.__getitem__)
    if ranked and target < 0:
        return ranked[-1], True
    if target < 0 and target_effort in allowed_efforts:
        return target_effort, True
    if ranked:
        picked = next((effort for effort in ranked if EFFORT_RANK[effort] >= target), ranked[-1])
        return picked, EFFORT_RANK[picked] >= floor
    return (allowed_efforts[-1] if allowed_efforts else None), floor < 0



_AUTH_PHRASES = re.compile(
    r"(unauthorized|invalid[_\s-]?api[_\s-]?key|authentication\s+failed|"
    r"not\s+logged\s+in|please\s+run\s+.*login|session\s+expired|token\s+expired|expired\s+token|"
    r"expiredtoken|unrecognizedclientexception|accessdeniedexception|"
    r"missing[_\s-]?credential|missing\s+api\s+key|no\s+api\s+key)",
    re.IGNORECASE,
)

# The leading `\b` keeps `403`/`401` from matching inside request ids such as `req-1403` / `req-1401`.
_AUTH_PATTERNS = re.compile(r"\b(?:401|403)\b|" + _AUTH_PHRASES.pattern, re.IGNORECASE)

_QUOTA_PHRASES = re.compile(
    r"(insufficient[_\s-]?quota|insufficient[_\s-]*balance\b|"
    r"account[_\s-]+balance(?:\s+(?:is|remains?|too|was))?\s*(?:[:=]\s*)?(?:too\s+)?"
    r"\b(?:low|insufficient|zero|exhausted|depleted)\b|"
    r"\b(?:low|insufficient|zero|exhausted|depleted)\s+account[_\s-]+balance\b|"
    r"credit\s+balance\s+is\s+too\s+low|usage\s+limit\s+reached|weekly\s+limit|daily\s+limit|monthly\s+limit|"
    r"billing\s+hard\s+limit|billing[_\s-]*cycle.{0,32}limit|quota[_\s-]+exceeded|out\s+of\s+credits|plan\s+limit|"
    r"resource[_\s-]exhausted.{0,64}\b(?:balance|quota|credit|billing)\b|"
    r"\b(?:balance|quota|credit|billing)\b.{0,64}resource[_\s-]exhausted)",
    re.IGNORECASE,
)

# `\b402\b` must never match a request id such as `req-1402`.
_QUOTA_402_PATTERN = re.compile(r"\b402\b", re.IGNORECASE)

# Kept for external callers; `classify_failure()` uses the split patterns so explicit phrases beat numeric auth codes.
_QUOTA_PATTERNS = re.compile(
    rf"(?:{_QUOTA_PHRASES.pattern})|(?:{_QUOTA_402_PATTERN.pattern})",
    re.IGNORECASE,
)

_RATE_LIMIT_PATTERNS = re.compile(
    r"(\b(?:HTTP)?429\b|rate[_\s-]?limit|too\s+many\s+requests|throttl|overloaded|capacity\s+exceeded|\bresource[_\s-]exhausted\b)",
    re.IGNORECASE,
)

_PERMISSION_PATTERNS = re.compile(
    r"(permission\s+denied|approval\s+required|requires?\s+user\s+approval|sandbox\s+denied)",
    re.IGNORECASE,
)

_TRANSIENT_PATTERNS = re.compile(
    r"(502\b|503\b|504\b|econnreset|econnrefused|etimedout|connection\s+reset|network\s+error|bad\s+gateway)",
    re.IGNORECASE,
)

_MODEL_CATALOG_PATTERNS = re.compile(
    r"\b(?:model|deployment)[_ -](?:not[_ -]found|deprecated|retired)\b|"
    r"\b(?:unknown|unsupported|deprecated|retired)\s+(?:model|deployment)\b|"
    r"\b(?:model|deployment)\b[^\n]{0,100}\b(?:404|not found|does not exist|deprecated|retired)\b|"
    r"\b404\b[^\n]{0,100}\b(?:model|deployment)\b|"
    r"\bmodel\b[^\n]{0,100}\bis not supported\b|\bis not supported when using\b|"
    r"\bnot supported (?:for|with) (?:your|a) (?:chatgpt )?account\b",
    re.IGNORECASE,
)

_RETRY_AFTER_SECS_RE = re.compile(
    r"(?:retry[- ]after|try\s+again\s+in|wait)\s*[:=]?\s*(\d+)"
    r"(?:\s*(ms|msecs?|milliseconds?|s|secs?|seconds?|m|mins?|minutes?|h|hrs?|hours?))?\b",
    re.IGNORECASE,
)

_RESET_ISO_RE = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))")


def parse_cooldown_seconds(text: str, default_s: int) -> tuple[int, str | None]:
    """Attempt to extract explicit `reset_at` ISO timestamp or retry-after seconds from error text."""
    iso_m = _RESET_ISO_RE.search(text)
    if iso_m:
        try:
            dt = datetime.fromisoformat(iso_m.group(1).replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            delta = int((dt - now).total_seconds())
            if 5 <= delta <= 7 * 86400:
                return delta, dt.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass

    m = _RETRY_AFTER_SECS_RE.search(text)
    if m:
        val = int(m.group(1))
        unit = (m.group(2) or "s").lower()
        if unit.startswith(("ms", "millisecond")):
            val = (val + 999) // 1000
        elif unit.startswith("h"):
            val *= 3600
        elif unit.startswith("m"):
            val *= 60
        val = max(10, min(val, 7 * 86400))
        until = (datetime.now(timezone.utc) + timedelta(seconds=val)).isoformat()
        return val, until

    until = (datetime.now(timezone.utc) + timedelta(seconds=default_s)).isoformat()
    return default_s, until


def channel_failure(text: str, stderr: str = "") -> tuple[FailureKind, str] | None:
    for pattern, kind in (
        (_QUOTA_PHRASES, FailureKind.QUOTA_EXHAUSTED),
        (_AUTH_PATTERNS, FailureKind.AUTH_EXPIRED),
        (_QUOTA_402_PATTERN, FailureKind.QUOTA_EXHAUSTED),
        (_RATE_LIMIT_PATTERNS, FailureKind.RATE_LIMITED),
    ):
        if pattern.search(text):
            # A model-specific HTTP 403 does not invalidate the entire account.
            if (kind == FailureKind.AUTH_EXPIRED and is_model_catalog_error(text)
                    and not _AUTH_PHRASES.search(text) and not re.search(r"\b401\b", text)):
                continue
            detail = _excerpt(text)
            if kind != FailureKind.AUTH_EXPIRED:
                # Keep a server retry hint even if it is beyond the excerpt or on stderr.
                hint = (_RETRY_AFTER_SECS_RE.search(text) or _RETRY_AFTER_SECS_RE.search(stderr)
                        or _RESET_ISO_RE.search(text) or _RESET_ISO_RE.search(stderr))
                if hint and hint[0] not in detail:
                    detail = _excerpt(f"{hint[0]} {text}")
            return kind, detail
    return None


def classify_failure(
    *,
    exit_code: int,
    stdout_text: str,
    stderr_text: str,
    timed_out_reason: str = "",
    tool_degraded: bool = False,
    binary_missing: bool = False,
    event_errors: list[str] | None = None,
    tool_outputs: list[str] | None = None,
    transport_error: bool = False,
) -> tuple[FailureKind, str]:
    """Classify a CLI run outcome into one of the canonical failure kinds.

    Windows sandbox failure signatures (see `oh_bros.sandbox_rules`) classify as SANDBOX_BROKEN:
    - from explicit structured channels (`tool_outputs`, `event_errors`) regardless of the exit code;
    - from stderr on process or structured transport failure, and non-JSON stdout only on nonzero exit.
    Callers should pass only FAILED tool outputs (non-zero exit / error status) in `tool_outputs`.
    """
    if binary_missing:
        return FailureKind.UNINSTALLED, "Agent executable not found or inaccessible."
    if tool_degraded:
        return FailureKind.TOOL_DEGRADED, "Model emitted raw tool XML (<invoke>) instead of structured tool calls."
    if timed_out_reason == "idle_timeout":
        return FailureKind.IDLE_TIMEOUT, "Event-stream activity watchdog triggered (likely hung tool/sandbox)."
    if timed_out_reason == "timeout":
        return FailureKind.TIMEOUT, "Total execution timeout exceeded."

    event_text = "\n".join(event_errors or [])
    diagnostics = ""
    session_held = "session held" in event_text.casefold()

    sandbox_sources = [text for text in (tool_outputs or []) if isinstance(text, str)]
    sandbox_sources.append(event_text)
    if exit_code or transport_error:
        raw_stderr = stderr_text[-12000:]
        plain_stdout = _non_json_lines(stdout_text) if exit_code else ""
        session_held = session_held or "session held" in stderr_text.casefold() or "session held" in plain_stdout.casefold()
        raw_stdout = plain_stdout[-12000:]
        sandbox_sources.extend((raw_stderr, raw_stdout))
        diagnostics = f"{raw_stderr}\n{raw_stdout}".strip()
    for source in sandbox_sources:
        tag = detect_sandbox_error_signature(source)
        if tag:
            return FailureKind.SANDBOX_BROKEN, f"windows_sandbox:{tag}: {_excerpt(source)}"[:400]

    # A structured stream failure may wrap a more specific HTTP error.
    messages = (f"{event_text}\n{diagnostics}",) if transport_error else (event_text, diagnostics)
    for message in messages:
        if not message:
            continue
        if failure := channel_failure(message, stderr_text):
            return failure
        if is_model_catalog_error(message) and re.search(r"\b403\b", message):
            return FailureKind.CRASH, _excerpt(message)
        if _PERMISSION_PATTERNS.search(message):
            return FailureKind.PERMISSION_BLOCKED, _excerpt(message)
        if _TRANSIENT_PATTERNS.search(message):
            return FailureKind.TRANSIENT_ERROR, _excerpt(message)

    if exit_code == 0:
        auth_pattern = _AUTH_PATTERNS if event_errors else _AUTH_PHRASES
        if auth_pattern.search(stderr_text):
            return FailureKind.AUTH_EXPIRED, _excerpt(stderr_text)
        if not event_errors:
            return FailureKind.NONE, ""
    if exit_code == 4 or session_held:
        return FailureKind.TRANSIENT_ERROR, "Session held by another process."

    return (FailureKind.TRANSIENT_ERROR if transport_error else FailureKind.CRASH), _excerpt(
        event_text or diagnostics or (f"Exited with code {exit_code}" if exit_code else "Worker emitted an error event.")
    )


def _excerpt(text: str, max_len: int = 240) -> str:
    cleaned = " ".join(text.strip().split())
    return cleaned[:max_len]


def _non_json_lines(text: str) -> str:
    """Raw CLI log lines only: drop JSON event lines, which carry model prose and tool transcripts."""
    kept = []
    for line in (text or "").splitlines():
        if line.lstrip().startswith(("{", "[")):
            try:
                json.loads(line)
                continue
            except (ValueError, RecursionError):
                pass
        kept.append(line)
    return "\n".join(kept)


def is_model_catalog_error(text: str) -> bool:
    return bool(_MODEL_CATALOG_PATTERNS.search(text))


def account_breaker_key(vendor: str, account_fingerprint: str = "default") -> str:
    return f"account:{vendor}:{account_fingerprint}"


def resolve_channel_key(provider: str, account_fp: str = "default", provider_channel: str | None = None) -> str:
    channel = (provider_channel or "").strip()
    if ":" in channel:
        provider, _, channel = channel.partition(":")
    return f"{provider.strip().lower()}:{channel.strip() or (account_fp or '').strip() or 'default'}"


def resolve_model_binding(agent: AgentRecord, option: ModelOption | None = None) -> tuple[str, str, str]:
    """Resolve the same provider, channel and account for routing, probes and recovery."""
    channel = resolve_channel_key(
        agent.vendor, agent.account_fingerprint, agent.provider_channel if agent.provider_channel != "default" else None,
    )
    record_provider = channel.split(":", 1)[0]
    if option is None:
        return record_provider, channel, agent.account_fingerprint
    raw = option.provider_channel if option.provider_channel != "default" else None
    provider = option.provider or (raw.split(":", 1)[0] if raw and ":" in raw else record_provider)
    account = option.account_fingerprint
    if not raw and account == "default":
        account = agent.account_fingerprint
        if provider.lower() == record_provider:
            raw = channel
    return provider, resolve_channel_key(provider, account, raw), account


def single_channel_account(agent: AgentRecord, channel: str) -> bool:
    if not agent.model_options:
        return resolve_model_binding(agent)[1] == channel
    binding = (channel, agent.account_fingerprint)
    return all(resolve_model_binding(agent, option)[1:] == binding for option in agent.model_options)


def matching_account_failure(agent: AgentRecord, channel: str, snapshot: dict[str, str], *, probe: bool = False) -> bool:
    """Only a matching channel can recover an account shared by aliases."""
    channel_json = snapshot.get(channel_breaker_key(channel))
    if not channel_json:
        return False
    account = CircuitBreakerRecord.model_validate_json(snapshot[account_breaker_key(agent.vendor, agent.account_fingerprint)])
    failure = CircuitBreakerRecord.model_validate_json(channel_json)
    return (
        (probe or account.state == failure.state == BreakerState.HALF_OPEN)
        and account.failure_kind == failure.failure_kind
        and account.credential_digest == failure.credential_digest
        and single_channel_account(agent, channel)
    )


def channel_breaker_key(channel_key: str) -> str:
    return f"channel:{channel_key}"


def model_breaker_key(channel_key: str, model: str) -> str:
    return f"model:{channel_key}#{model}"


def liveness_breaker_key(
    agent_id: str,
    version: str | None = None,
    model: str | None = None,
    effort: str | None = None,
) -> str:
    ver = (version or "unknown").strip() or "unknown"
    mdl = (model or "default").strip() or "default"
    eff = (effort or "default").strip() or "default"
    return f"liveness:{agent_id}:{ver}:{mdl}:{eff}"


def mode_breaker_key(agent_id: str, version: str, mode: str, sandbox_mode: str = "native") -> str:
    """Per-(agent, version, mode) breaker key; non-native sandbox modes get their own isolated key.

    Native keys are unchanged (`mode:<agent>:<version>:<mode>`), so an unconfined probe/run can never clear
    or trip the native breaker (Blocker B2).
    """
    base = f"mode:{agent_id}:{version}:{mode}"
    sandbox = (sandbox_mode or "").strip()
    if not sandbox or sandbox == SANDBOX_NATIVE:
        return base
    return f"{base}@{sandbox}"


def _try_half_open_record(
    rec: CircuitBreakerRecord,
    *,
    current_cred_fingerprint: CredentialFingerprint | None = None,
) -> CircuitBreakerRecord | None:
    """Return updated HALF_OPEN record if `rec` is eligible to transition, else None."""
    if rec.state != BreakerState.OPEN:
        return None
    # Trigger 1: Credential metadata fingerprint changed -> user re-authenticated!
    if (
        rec.failure_kind == FailureKind.AUTH_EXPIRED
        and current_cred_fingerprint is not None
        and rec.credential_digest
        and not current_cred_fingerprint.matches(rec.credential_digest)
    ):
        return rec.model_copy(
            update={
                "state": BreakerState.HALF_OPEN,
                "reason": "Credential metadata changed; ready for half-open verification.",
                "credential_digest": current_cred_fingerprint.digest,
            }
        )
    # Trigger 2: Cooldown / reset_at elapsed -> move to HALF_OPEN!
    if rec.cooldown_until:
        try:
            until = datetime.fromisoformat(rec.cooldown_until.replace("Z", "+00:00"))
            if datetime.now(timezone.utc) >= until:
                return rec.model_copy(
                    update={
                        "state": BreakerState.HALF_OPEN,
                        "reason": f"Cooldown expired ({rec.failure_kind.value}); ready for half-open probe.",
                    }
                )
        except ValueError:
            pass
    return None


def _next_liveness_record(
    prev: CircuitBreakerRecord | None,
    *,
    key: str,
    task_id: str,
    failure_kind: FailureKind = FailureKind.IDLE_TIMEOUT,
    reason: str = "",
    cooldown_s: float = 300.0,
) -> tuple[CircuitBreakerRecord, bool]:
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat()
    cur = prev or CircuitBreakerRecord(key=key, state=BreakerState.CLOSED)
    if cur.state == BreakerState.OPEN and cur.cooldown_until:
        try:
            until = datetime.fromisoformat(cur.cooldown_until.replace("Z", "+00:00"))
            if now_dt >= until:
                cur = cur.model_copy(update={"state": BreakerState.HALF_OPEN})
        except ValueError:
            pass
    if cur.state == BreakerState.OPEN:
        return cur, False
    if cur.state == BreakerState.HALF_OPEN:
        return (
            CircuitBreakerRecord(
                key=key,
                state=BreakerState.OPEN,
                failure_kind=failure_kind,
                reason=reason,
                opened_at=now_iso,
                cooldown_until=(now_dt + timedelta(seconds=cooldown_s)).isoformat(),
                retry_count=cur.retry_count + 1,
                distinct_task_ids=[],
            ),
            True,
        )

    distinct = list(dict.fromkeys(t for t in cur.distinct_task_ids if t))
    tid = (task_id or "").strip()
    if tid and tid not in distinct:
        distinct.append(tid)
    if len(distinct) >= 3:
        return (
            CircuitBreakerRecord(
                key=key,
                state=BreakerState.OPEN,
                failure_kind=failure_kind,
                reason=reason,
                opened_at=now_iso,
                cooldown_until=(now_dt + timedelta(seconds=cooldown_s)).isoformat(),
                retry_count=len(distinct),
                distinct_task_ids=[],
            ),
            True,
        )

    return (
        CircuitBreakerRecord(
            key=key,
            state=BreakerState.CLOSED,
            failure_kind=failure_kind,
            reason=reason,
            retry_count=len(distinct),
            distinct_task_ids=distinct,
        ),
        True,
    )


def failure_breaker_record(
    prev: CircuitBreakerRecord | None, *, key: str, failure_kind: FailureKind, reason: str,
    remediation: str, cred_fingerprint: CredentialFingerprint | None,
) -> CircuitBreakerRecord:
    retries = prev.retry_count + 1 if prev and prev.failure_kind == failure_kind else 1
    record = CircuitBreakerRecord(
        key=key, state=BreakerState.OPEN, failure_kind=failure_kind, reason=reason,
        remediation=remediation, retry_count=retries, opened_at=utc_now_iso(),
        credential_digest=cred_fingerprint.digest if cred_fingerprint else "",
    )
    if failure_kind == FailureKind.QUOTA_EXHAUSTED:
        default_s = min(3600 * (2 ** min(retries - 1, 3)), 24 * 3600)
        _, record.cooldown_until = parse_cooldown_seconds(reason, default_s=default_s)
    elif failure_kind == FailureKind.RATE_LIMITED:
        backoff_ladder = (60, 180, 600, 1800)
        _, record.cooldown_until = parse_cooldown_seconds(reason, default_s=backoff_ladder[min(retries - 1, 3)])
    elif failure_kind not in (FailureKind.AUTH_EXPIRED, FailureKind.SANDBOX_BROKEN, FailureKind.TOOL_DEGRADED):
        failed_probe = prev is not None and prev.state == BreakerState.HALF_OPEN
        immediate_model_failure = key.startswith("model:") and failure_kind != FailureKind.IDLE_TIMEOUT
        if retries < 2 and not failed_probe and not immediate_model_failure:
            return record.model_copy(update={"state": BreakerState.CLOSED, "opened_at": None})
        record.cooldown_until = (datetime.now(timezone.utc) + timedelta(seconds=120)).isoformat()
    return record


@contextmanager
def _file_mutex(lock_file: Path) -> Iterator[None]:
    """Cross-process mutex released automatically if the holder dies."""
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(lock_file), timeout=300)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        finally:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass


def _budget_violations(brief: TaskBrief, stats: tuple[int, int, int]) -> list[str]:
    limits = (brief.max_changed_lines, 2 * brief.max_changed_lines, brief.max_changed_files)
    return [f"{name}={actual} exceeds {limit}" for name, actual, limit in
            zip(("non_test_lines", "total_lines", "total_files"), stats, limits) if limit is not None and actual > limit]


class _TaskReader(Protocol):
    def get_task(self, task_id: str) -> dict[str, Any] | None: ...


def _expand_dependency_ancestors(
    ledger: _TaskReader, run_id: str, direct_deps: Sequence[str]
) -> list[str]:
    """Expand `direct_deps` transitively across same-run ancestor tasks (cycle-safe, order-preserving)."""
    ordered: list[str] = []
    visited: set[str] = set()
    queue: list[str] = [str(dep) for dep in direct_deps if isinstance(dep, str) and dep]
    get_task = getattr(ledger, "get_task", None)
    idx = 0
    while idx < len(queue):
        dep_id = queue[idx]
        idx += 1
        if dep_id in visited:
            continue
        visited.add(dep_id)
        ordered.append(dep_id)
        if not callable(get_task):
            continue
        try:
            dep_row = get_task(dep_id)
        except Exception:
            continue
        if not isinstance(dep_row, dict):
            continue
        dep_run_id = dep_row.get("run_id")
        if run_id and dep_run_id is not None and str(dep_run_id) != run_id:
            continue
        parent_deps: Any = None
        raw_deps = dep_row.get("depends_on_json")
        if isinstance(raw_deps, (str, bytes, bytearray)):
            try:
                parent_deps = json.loads(raw_deps)
            except (TypeError, ValueError):
                parent_deps = None
        elif isinstance(raw_deps, list):
            parent_deps = raw_deps
        if not isinstance(parent_deps, list):
            raw_brief = dep_row.get("brief_json")
            if isinstance(raw_brief, (str, bytes, bytearray)):
                try:
                    parsed_brief = json.loads(raw_brief)
                    if isinstance(parsed_brief, dict) and isinstance(parsed_brief.get("depends_on"), list):
                        parent_deps = parsed_brief["depends_on"]
                except (TypeError, ValueError):
                    parent_deps = None
        if isinstance(parent_deps, list):
            for parent_id in parent_deps:
                if isinstance(parent_id, str) and parent_id and parent_id not in visited:
                    queue.append(parent_id)
    return ordered
