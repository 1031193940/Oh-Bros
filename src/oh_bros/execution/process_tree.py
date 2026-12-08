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
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

IS_WINDOWS = platform.system() == "Windows"


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    ntdll = ctypes.WinDLL("ntdll")

    JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS = 9
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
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

    def _win32_snapshot_descendants(root_pid: int) -> list[tuple[int, tuple[int, int] | None]]:
        """Return `[(pid, create_time), ...]` for all current descendants of `root_pid` (deepest first)."""
        snap = kernel32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if not snap or snap == wintypes.HANDLE(-1).value:
            return []
        children_map: dict[int, list[int]] = {}
        try:
            entry = PROCESSENTRY32W()
            entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            ok = kernel32.Process32FirstW(snap, ctypes.byref(entry))
            while ok:
                children_map.setdefault(int(entry.th32ParentProcessID), []).append(int(entry.th32ProcessID))
                ok = kernel32.Process32NextW(snap, ctypes.byref(entry))
        finally:
            kernel32.CloseHandle(snap)

        ordered: list[int] = []
        stack = [root_pid]
        visited = {root_pid}
        while stack:
            cur = stack.pop()
            for child in children_map.get(cur, ()):
                if child not in visited:
                    visited.add(child)
                    ordered.append(child)
                    stack.append(child)
        # Deepest descendants first, tagged with creation time to prevent PID-reuse collisions
        return [(pid, _win32_process_create_time(pid)) for pid in reversed(ordered)]

    def _win32_kill_descendants(descendants: list[tuple[int, tuple[int, int] | None]]) -> None:
        for pid, orig_ctime in descendants:
            if orig_ctime is not None:
                cur_ctime = _win32_process_create_time(pid)
                if cur_ctime is None or cur_ctime != orig_ctime:
                    continue
            h = kernel32.OpenProcess(PROCESS_TERMINATE, False, pid)
            if h:
                try:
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

    @property
    def pid(self) -> int:
        return self.popen.pid

    @property
    def job_handle(self) -> int | None:
        if self.job is not None and self.assigned_to_job:
            return self.job.handle
        return None

    def poll(self) -> int | None:
        return self.popen.poll()

    def terminate_tree(self, grace_s: float = 3.0) -> None:
        """Deterministically kill the child and all descendant processes."""
        if sys.platform == "win32":
            # Snapshot descendants BEFORE killing root so MSIX/breakaway children are never orphaned
            descendants = _win32_snapshot_descendants(self.popen.pid)
            if self.job and self.assigned_to_job:
                self.job.terminate(exit_code=137)
            elif self.popen.poll() is None:
                with suppress(OSError):
                    self.popen.kill()
            _win32_kill_descendants(descendants)
            try:
                self.popen.wait(timeout=grace_s)
            except subprocess.TimeoutExpired:
                pass
            # Second sweep in case a child spawned mid-teardown
            _win32_kill_descendants(_win32_snapshot_descendants(self.popen.pid))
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
        if sys.platform == "win32" and job is not None:  # The child was created suspended.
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
