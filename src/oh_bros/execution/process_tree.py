"""Cross-platform process-tree execution and cleanup.

Windows: Creates a nested Win32 Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`,
spawns the target process with `CREATE_NO_WINDOW`, assigns it to the Job Object, and
terminates the entire descendant process tree deterministically on cancel/timeout/close.

POSIX (macOS/Linux): Starts child in its own session (`start_new_session=True`) and
signals the entire process group via `os.killpg(SIGTERM -> SIGKILL)`.
"""

from __future__ import annotations

import os
import platform
import signal
import subprocess
import sys
import threading
import time
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO, Literal

IS_WINDOWS = platform.system() == "Windows"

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
class ManagedProcess:
    popen: subprocess.Popen[bytes]
    job: Win32JobHandle | None = None
    assigned_to_job: bool = False
    stdin_thread: threading.Thread | None = None
    root_ctime: tuple[int, int] | None = None
    escaped_accounting: Win32EscapedAccounting = field(default_factory=Win32EscapedAccounting)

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


def _write_stdin(stdin_pipe: BinaryIO, payload: bytes) -> None:
    try:
        stdin_pipe.write(payload)
        stdin_pipe.flush()
    except (BrokenPipeError, OSError, ValueError):
        pass
    finally:
        with suppress(OSError, ValueError):
            stdin_pipe.close()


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
                managed.stdin_thread = threading.Thread(
                    target=_write_stdin, args=(stdin_pipe, stdin_bytes), daemon=True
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
