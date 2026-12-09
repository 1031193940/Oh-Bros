"""Cross-platform process-tree, socket, and worktree liveness sampler (stdlib only).

Never raises: degrades cleanly to `reliable=False` / `tcp_established=None` on OS,
permission, or subprocess errors so monitoring never disrupts worker execution.
"""

from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from oh_bros.execution.process_tree import ManagedProcess

_WORKTREE_SKIP_DIRS = frozenset({".git", "node_modules", ".venv", "__pycache__", "target"})
_WORKTREE_ENTRY_CAP = 5_000


def _merge_tcp_states(*states: bool | None) -> bool | None:
    """Strict 3-valued OR: True > None > False (never return False if any probe failed/was partial)."""
    if not states:
        return None
    if any(state is True for state in states):
        return True
    if any(state is None for state in states):
        return None
    return False


@dataclass
class ProcessLivenessSample:
    source: str
    reliable: bool
    tree_cpu_s: float = 0.0
    root_cpu_s: float = 0.0
    tree_io_bytes: int = 0
    root_io_bytes: int = 0
    total_processes: int = 0
    active_processes: int = 0
    tcp_established: bool | None = None
    worktree_sig: tuple[int, int, int] | None = None
    pids_complete: bool = True
    counters_complete: bool = True
    root_stats_ok: bool = True
    tree_other_io_bytes: int = 0
    escaped_processes: int = 0


def _scan_worktree_sig(work_dir: Path | None) -> tuple[int, int, int] | None:
    """Bounded `os.scandir` walk returning `(file_count, max_mtime_ns, total_bytes)`."""
    if work_dir is None:
        return None
    try:
        if not work_dir.is_dir():
            return None
    except OSError:
        return None

    file_count = 0
    max_mtime_ns = 0
    total_bytes = 0
    visited = 0
    stack: list[Path] = [work_dir]

    while stack and visited < _WORKTREE_ENTRY_CAP:
        current = stack.pop()
        try:
            with os.scandir(current) as it:
                for entry in it:
                    visited += 1
                    try:
                        if entry.is_dir(follow_symlinks=False):
                            if entry.name not in _WORKTREE_SKIP_DIRS:
                                stack.append(Path(entry.path))
                        elif entry.is_file(follow_symlinks=False):
                            st = entry.stat(follow_symlinks=False)
                            file_count += 1
                            if st.st_mtime_ns > max_mtime_ns:
                                max_mtime_ns = st.st_mtime_ns
                            total_bytes += st.st_size
                    except OSError:
                        pass
                    if visited >= _WORKTREE_ENTRY_CAP:
                        break
        except OSError:
            if current == work_dir:
                return None
    return (file_count, max_mtime_ns, total_bytes)


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    from oh_bros.execution.process_tree import (
        _WIN32_BENIGN_HELPER_EXES,
        Win32PidStats,
        _win32_descendant_snapshot,
        _win32_job_pids,
        _win32_query_pid_details,
    )

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _iphlpapi = ctypes.WinDLL("iphlpapi", use_last_error=True)

    _JOB_OBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION_CLASS = 8
    _PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    _TH32CS_SNAPPROCESS = 0x00000002
    _AF_INET = 2
    _AF_INET6 = 23
    _TCP_TABLE_OWNER_PID_CONNECTIONS = 4
    _MIB_TCP_STATE_ESTAB = 5
    _ERROR_NO_MORE_FILES = 18
    _ERROR_INSUFFICIENT_BUFFER = 122
    _MAX_PATH = 260

    class _FILETIME(ctypes.Structure):
        _fields_ = [("dwLowDateTime", wintypes.DWORD), ("dwHighDateTime", wintypes.DWORD)]

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class _JOBOBJECT_BASIC_ACCOUNTING_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("TotalUserTime", ctypes.c_int64),
            ("TotalKernelTime", ctypes.c_int64),
            ("ThisPeriodTotalUserTime", ctypes.c_int64),
            ("ThisPeriodTotalKernelTime", ctypes.c_int64),
            ("TotalPageFaultCount", wintypes.DWORD),
            ("TotalProcesses", wintypes.DWORD),
            ("ActiveProcesses", wintypes.DWORD),
            ("TotalTerminatedProcesses", wintypes.DWORD),
        ]

    class _JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("BasicInfo", _JOBOBJECT_BASIC_ACCOUNTING_INFORMATION),
            ("IoInfo", _IO_COUNTERS),
        ]

    class _PROCESSENTRY32W(ctypes.Structure):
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
            ("szExeFile", wintypes.WCHAR * _MAX_PATH),
        ]

    class _MIB_TCPROW_OWNER_PID(ctypes.Structure):
        _fields_ = [
            ("dwState", wintypes.DWORD),
            ("dwLocalAddr", wintypes.DWORD),
            ("dwLocalPort", wintypes.DWORD),
            ("dwRemoteAddr", wintypes.DWORD),
            ("dwRemotePort", wintypes.DWORD),
            ("dwOwningPid", wintypes.DWORD),
        ]

    class _MIB_TCP6ROW_OWNER_PID(ctypes.Structure):
        _fields_ = [
            ("ucLocalAddr", ctypes.c_ubyte * 16),
            ("dwLocalScopeId", wintypes.DWORD),
            ("dwLocalPort", wintypes.DWORD),
            ("ucRemoteAddr", ctypes.c_ubyte * 16),
            ("dwRemoteScopeId", wintypes.DWORD),
            ("dwRemotePort", wintypes.DWORD),
            ("dwState", wintypes.DWORD),
            ("dwOwningPid", wintypes.DWORD),
        ]

    _kernel32.QueryInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        wintypes.LPVOID,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    _kernel32.QueryInformationJobObject.restype = wintypes.BOOL
    _kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.GetProcessTimes.argtypes = [
        wintypes.HANDLE,
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
        ctypes.POINTER(_FILETIME),
    ]
    _kernel32.GetProcessTimes.restype = wintypes.BOOL
    _kernel32.GetProcessIoCounters.argtypes = [wintypes.HANDLE, ctypes.POINTER(_IO_COUNTERS)]
    _kernel32.GetProcessIoCounters.restype = wintypes.BOOL
    _kernel32.IsProcessInJob.argtypes = [wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL)]
    _kernel32.IsProcessInJob.restype = wintypes.BOOL
    _kernel32.CreateToolhelp32Snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    _kernel32.CreateToolhelp32Snapshot.restype = wintypes.HANDLE
    _kernel32.Process32FirstW.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
    _kernel32.Process32FirstW.restype = wintypes.BOOL
    _kernel32.Process32NextW.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PROCESSENTRY32W)]
    _kernel32.Process32NextW.restype = wintypes.BOOL

    _iphlpapi.GetExtendedTcpTable.argtypes = [
        wintypes.LPVOID,
        ctypes.POINTER(wintypes.DWORD),
        wintypes.BOOL,
        wintypes.ULONG,
        ctypes.c_int,
        wintypes.ULONG,
    ]
    _iphlpapi.GetExtendedTcpTable.restype = wintypes.DWORD

    def _win32_query_pid_stats(pid: int) -> tuple[float, int] | None:
        handle = _kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return None
        try:
            c, e, k, u = _FILETIME(), _FILETIME(), _FILETIME(), _FILETIME()
            if not _kernel32.GetProcessTimes(handle, ctypes.byref(c), ctypes.byref(e), ctypes.byref(k), ctypes.byref(u)):
                return None
            u_100ns = (u.dwHighDateTime << 32) | u.dwLowDateTime
            k_100ns = (k.dwHighDateTime << 32) | k.dwLowDateTime
            cpu_s = (u_100ns + k_100ns) * 1e-7
            io_bytes = 0
            io_counters = _IO_COUNTERS()
            if _kernel32.GetProcessIoCounters(handle, ctypes.byref(io_counters)):
                io_bytes = int(io_counters.ReadTransferCount + io_counters.WriteTransferCount)
            return cpu_s, io_bytes
        finally:
            _kernel32.CloseHandle(handle)

    def _win32_is_pid_in_job(pid: int, job_handle: int) -> bool | None:
        """Return whether `pid` is currently in `job_handle`, or None when unprovable."""
        is_process_in_job = getattr(_kernel32, "IsProcessInJob", None)
        open_process = getattr(_kernel32, "OpenProcess", None)
        if not callable(is_process_in_job) or not callable(open_process):
            return None
        handle = open_process(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return None
        try:
            in_job = wintypes.BOOL()
            if not is_process_in_job(handle, job_handle, ctypes.byref(in_job)):
                return None
            return bool(in_job.value)
        finally:
            _kernel32.CloseHandle(handle)

    def _win32_descendant_pids(root_pid: int) -> tuple[set[int], bool]:
        snap = _kernel32.CreateToolhelp32Snapshot(_TH32CS_SNAPPROCESS, 0)
        if not snap or snap == wintypes.HANDLE(-1).value:
            return {root_pid}, False
        children: dict[int, list[int]] = {}
        complete = False
        try:
            entry = _PROCESSENTRY32W()
            entry.dwSize = ctypes.sizeof(_PROCESSENTRY32W)
            ctypes.set_last_error(0)
            ok = _kernel32.Process32FirstW(snap, ctypes.byref(entry))
            if ok:
                while ok:
                    children.setdefault(int(entry.th32ParentProcessID), []).append(int(entry.th32ProcessID))
                    ctypes.set_last_error(0)
                    ok = _kernel32.Process32NextW(snap, ctypes.byref(entry))
                complete = ctypes.get_last_error() == _ERROR_NO_MORE_FILES
        finally:
            _kernel32.CloseHandle(snap)

        tree: set[int] = {root_pid}
        stack = [root_pid]
        while stack:
            cur = stack.pop()
            for child in children.get(cur, ()):
                if child not in tree:
                    tree.add(child)
                    stack.append(child)
        return tree, complete

    def _win32_check_tcp_af(af: int, row_type: type[ctypes.Structure], tree_pids: set[int]) -> bool | None:
        size = wintypes.DWORD(0)
        rc = _iphlpapi.GetExtendedTcpTable(None, ctypes.byref(size), False, af, _TCP_TABLE_OWNER_PID_CONNECTIONS, 0)
        if rc not in (0, _ERROR_INSUFFICIENT_BUFFER) or size.value < ctypes.sizeof(wintypes.DWORD):
            return None
        for _ in range(3):
            buf = (ctypes.c_ubyte * size.value)()
            rc = _iphlpapi.GetExtendedTcpTable(
                ctypes.byref(buf), ctypes.byref(size), False, af, _TCP_TABLE_OWNER_PID_CONNECTIONS, 0
            )
            if rc == _ERROR_INSUFFICIENT_BUFFER:
                continue
            if rc != 0:
                return None
            num_entries = wintypes.DWORD.from_buffer(buf).value
            row_size = ctypes.sizeof(row_type)
            header_size = ctypes.sizeof(wintypes.DWORD)
            max_rows = max(0, (len(buf) - header_size) // row_size)
            count = min(int(num_entries), max_rows)
            for idx in range(count):
                row = row_type.from_buffer(buf, header_size + idx * row_size)
                if int(row.dwOwningPid) in tree_pids and int(row.dwState) == _MIB_TCP_STATE_ESTAB:
                    return True
            return False
        return None

    def _win32_tcp_established(tree_pids: set[int], *, pids_complete: bool = True) -> bool | None:
        if not tree_pids:
            return None
        v4 = _win32_check_tcp_af(_AF_INET, _MIB_TCPROW_OWNER_PID, tree_pids)
        if v4 is True:
            return True
        v6 = _win32_check_tcp_af(_AF_INET6, _MIB_TCP6ROW_OWNER_PID, tree_pids)
        return _merge_tcp_states(v4, v6, False if pids_complete else None)

    def _win32_is_benign(details: Win32PidStats, exe_by_pid: dict[int, str], pid: int) -> bool:
        return (getattr(details, "exe", None) or exe_by_pid.get(pid, "")).casefold() in _WIN32_BENIGN_HELPER_EXES

    def _sample_win32(
        mp: ManagedProcess,
        root_pid: int,
        *,
        check_tcp: bool,
        worktree_sig: tuple[int, int, int] | None,
    ) -> ProcessLivenessSample:
        job_handle = mp.job_handle
        job_accounting_ok = False
        job_pids: set[int] | None = None
        job_cpu_s = 0.0
        job_io_bytes = job_other_io_bytes = job_total = job_active = 0
        desc_pids: set[int] = set()
        exe_by_pid: dict[int, str] = {}
        desc_ok = False
        captured = False
        known_escaped = mp.escaped_accounting.known_escaped_pids()
        seed_ctimes = {pid: ctime for pid, ctime in known_escaped}
        if mp.root_ctime is not None:
            seed_ctimes[root_pid] = mp.root_ctime

        if job_handle:
            info = _JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION()
            ok = _kernel32.QueryInformationJobObject(
                job_handle,
                _JOB_OBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION_CLASS,
                ctypes.byref(info),
                ctypes.sizeof(info),
                None,
            )
            if ok:
                job_accounting_ok = True
                job_cpu_s = (info.BasicInfo.TotalUserTime + info.BasicInfo.TotalKernelTime) * 1e-7
                job_io_bytes = int(info.IoInfo.ReadTransferCount + info.IoInfo.WriteTransferCount)
                job_other_io_bytes = int(info.IoInfo.OtherTransferCount)
                job_total = int(info.BasicInfo.TotalProcesses)
                job_active = int(info.BasicInfo.ActiveProcesses)
                job_pids = _win32_job_pids(job_handle)
                seeds = set(job_pids or ()) | {root_pid}
                seeds.update(pid for pid, _ in known_escaped)
                desc_pids, exe_by_pid, desc_ok = _win32_descendant_snapshot(
                    seeds, root_pid=root_pid, root_ctime=mp.root_ctime, seed_ctimes=seed_ctimes
                )
                captured = True

                if job_pids is not None and (len(job_pids) > 0 or job_active == 0):
                    escaped_pids = desc_pids - job_pids
                    active_escaped: dict[tuple[int, int, int], tuple[float, int, int]] = {}
                    counters_complete = True
                    for pid in escaped_pids:
                        # A process spawned between the job-PID query and the snapshot may
                        # now be inside the job; never attribute it as escaped.
                        if _win32_is_pid_in_job(pid, job_handle):
                            continue
                        details = _win32_query_pid_details(pid)
                        if details.status == "ok" and details.ctime is not None:
                            active_escaped[(pid, details.ctime[0], details.ctime[1])] = (details.cpu_s, details.io_bytes, details.other_io_bytes)
                        elif details.status in ("denied", "error") and not _win32_is_benign(details, exe_by_pid, pid):
                            counters_complete = False
                    mp.escaped_accounting.update_live(active_escaped)
                    acc = mp.escaped_accounting
                    root_details = _win32_query_pid_details(root_pid)
                    root_identity_ok = root_details.status == "ok"
                    if root_identity_ok and mp.root_ctime is not None and root_details.ctime != mp.root_ctime:
                        root_identity_ok = False
                    if mp.root_ctime is not None and root_pid not in desc_pids and root_pid not in job_pids:
                        root_identity_ok = root_identity_ok and root_details.ctime == mp.root_ctime
                    root_stats_ok = root_identity_ok
                    pids_complete = desc_ok
                    tcp: bool | None = None
                    if check_tcp:
                        tree_pids = job_pids | desc_pids | ({root_pid} if root_identity_ok else set())
                        tcp = _win32_tcp_established(tree_pids, pids_complete=pids_complete)
                    return ProcessLivenessSample(
                        source="win32_job",
                        reliable=True,
                        tree_cpu_s=job_cpu_s + acc.tree_cpu_s,
                        root_cpu_s=root_details.cpu_s if root_stats_ok else 0.0,
                        tree_io_bytes=job_io_bytes + acc.tree_io_bytes,
                        root_io_bytes=root_details.io_bytes if root_stats_ok else 0,
                        tree_other_io_bytes=job_other_io_bytes + acc.tree_other_io_bytes,
                        total_processes=job_total + acc.total_seen_count,
                        active_processes=job_active + acc.active_count,
                        escaped_processes=acc.active_count,
                        tcp_established=tcp,
                        worktree_sig=worktree_sig,
                        pids_complete=pids_complete,
                        counters_complete=counters_complete,
                        root_stats_ok=root_stats_ok,
                    )

        if not captured:
            seeds = {root_pid}
            seeds.update(pid for pid, _ in known_escaped)
            desc_pids, exe_by_pid, desc_ok = _win32_descendant_snapshot(
                seeds, root_pid=root_pid, root_ctime=mp.root_ctime, seed_ctimes=seed_ctimes
            )

        root_details = _win32_query_pid_details(root_pid)
        root_stats_ok = False
        root_recycled = False
        tree_cpu_s = 0.0
        tree_io_bytes = tree_other_io_bytes = 0
        root_cpu_s = 0.0
        root_io_bytes = 0
        queried = 0
        counters_complete = True
        for pid in desc_pids:
            details = root_details if pid == root_pid else _win32_query_pid_details(pid)
            if pid == root_pid and mp.root_ctime is not None and details.status == "ok" and details.ctime != mp.root_ctime:
                # Root exited and its PID was reused after the snapshot: never attribute
                # the recycled process's counters, activity, or sockets to the tree.
                root_recycled = True
                continue
            if details.status == "ok":
                queried += 1
                tree_cpu_s += details.cpu_s
                tree_io_bytes += details.io_bytes
                tree_other_io_bytes += details.other_io_bytes
                if pid == root_pid:
                    root_cpu_s = details.cpu_s
                    root_io_bytes = details.io_bytes
                    root_stats_ok = mp.root_ctime is None or details.ctime == mp.root_ctime
            elif details.status in ("denied", "error") and not _win32_is_benign(details, exe_by_pid, pid):
                counters_complete = False
        if queried == 0:
            return ProcessLivenessSample(
                source="win32_snapshot",
                reliable=False,
                tcp_established=None,
                worktree_sig=worktree_sig,
                pids_complete=False,
                counters_complete=False,
                root_stats_ok=False,
            )
        if not job_accounting_ok:
            pids_complete = desc_ok
        elif job_pids is None or (job_active > 0 and not job_pids):
            # Active in-job PIDs are unknown here, so the snapshot cannot prove completeness.
            pids_complete = False
        else:
            pids_complete = desc_ok
        tcp_pids = desc_pids - {root_pid} if root_recycled else desc_pids
        tcp = _win32_tcp_established(tcp_pids, pids_complete=pids_complete) if check_tcp else None
        return ProcessLivenessSample(
            source="win32_snapshot",
            reliable=True,
            tree_cpu_s=tree_cpu_s,
            root_cpu_s=root_cpu_s,
            tree_io_bytes=tree_io_bytes,
            root_io_bytes=root_io_bytes,
            tree_other_io_bytes=tree_other_io_bytes,
            total_processes=queried,
            active_processes=queried,
            tcp_established=tcp,
            worktree_sig=worktree_sig,
            pids_complete=pids_complete,
            counters_complete=counters_complete,
            root_stats_ok=root_stats_ok,
        )


def _parse_linux_stat(raw: str) -> tuple[int, int, int, int, int, int] | None:
    """Parse `(ppid, pgrp, utime, stime, cutime, cstime)` from `/proc/<pid>/stat`."""
    rparen = raw.rfind(")")
    if rparen == -1:
        return None
    fields = raw[rparen + 2 :].split()
    if len(fields) < 15:
        return None
    try:
        ppid = int(fields[1])
        pgrp = int(fields[2])
        utime = int(fields[11])
        stime = int(fields[12])
        cutime = int(fields[13])
        cstime = int(fields[14])
        return ppid, pgrp, utime, stime, cutime, cstime
    except ValueError:
        return None


def _read_linux_io_bytes(pid: int) -> int:
    total = 0
    try:
        text = Path(f"/proc/{pid}/io").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return 0
    for line in text.splitlines():
        if line.startswith(("rchar:", "wchar:")):
            parts = line.split(":", 1)
            try:
                total += int(parts[1].strip())
            except (IndexError, ValueError):
                pass
    return total


def _inspect_linux_net_tables(
    inodes: set[str],
    ns_pids: list[int],
    *,
    fd_incomplete: bool,
    proc_root: Path = Path("/proc"),
) -> bool | None:
    """Check `/proc/<pid>/net/{tcp,tcp6}` for ESTABLISHED matches and prove all open socket inodes are accounted for."""
    if not inodes:
        return None if fd_incomplete else False
    if not ns_pids:
        return None

    ipv6_disabled = not (proc_root / "sys" / "net" / "ipv6").exists()
    table_states: list[bool | None] = []
    known_inodes: set[str] = set()
    for pid in ns_pids:
        net_dir = proc_root / str(pid) / "net"
        for table_name in ("tcp", "tcp6"):
            net_path = net_dir / table_name
            try:
                lines = net_path.read_text(encoding="utf-8", errors="replace").splitlines()
            except FileNotFoundError:
                if table_name == "tcp6" and ipv6_disabled:
                    table_states.append(False)
                else:
                    table_states.append(None)
                continue
            except OSError:
                table_states.append(None)
                continue
            for line in lines[1:]:
                cols = line.split()
                if len(cols) >= 10:
                    known_inodes.add(cols[9])
                    if cols[3] == "01" and cols[9] in inodes:
                        return True
            table_states.append(False)

        # Also collect inodes from non-TCP tables in the same netns so normal UDP/UNIX FDs are
        # accounted for, while an FD opened in another namespace prior to `setns` stays unaccounted -> None.
        for table_name, inode_col in (("udp", 9), ("udp6", 9), ("unix", 6)):
            try:
                lines = (net_dir / table_name).read_text(encoding="utf-8", errors="replace").splitlines()
            except OSError:
                continue
            for line in lines[1:]:
                cols = line.split()
                if len(cols) > inode_col:
                    known_inodes.add(cols[inode_col])

    unaccounted = bool(inodes - known_inodes)
    return _merge_tcp_states(*table_states, None if (fd_incomplete or unaccounted) else False)


def _linux_tcp_established(tree_pids: set[int]) -> bool | None:
    if not tree_pids:
        return None
    inodes: set[str] = set()
    fd_incomplete = False
    for pid in tree_pids:
        fd_dir = Path(f"/proc/{pid}/fd")
        try:
            with os.scandir(fd_dir) as it:
                for entry in it:
                    try:
                        target = os.readlink(entry.path)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        fd_incomplete = True
                        continue
                    if target.startswith("socket:[") and target.endswith("]"):
                        inodes.add(target[8:-1])
        except FileNotFoundError:
            if Path(f"/proc/{pid}").exists():
                fd_incomplete = True
        except OSError:
            fd_incomplete = True

    if not inodes:
        return None if fd_incomplete else False

    # Inspect each distinct process network namespace via `/proc/<pid>/net/tcp{,6}`
    # so children in isolated netns are never missed by reading only the sampler's namespace.
    seen_ns: set[str] = set()
    ns_pids: list[int] = []
    for pid in sorted(tree_pids):
        try:
            ns_id = os.readlink(f"/proc/{pid}/ns/net")
        except FileNotFoundError:
            if Path(f"/proc/{pid}").exists():
                ns_pids.append(pid)
            continue
        except OSError:
            ns_pids.append(pid)
            continue
        if ns_id not in seen_ns:
            seen_ns.add(ns_id)
            ns_pids.append(pid)

    return _inspect_linux_net_tables(inodes, ns_pids, fd_incomplete=fd_incomplete)


def _sample_linux(
    root_pid: int,
    *,
    check_tcp: bool,
    worktree_sig: tuple[int, int, int] | None,
) -> ProcessLivenessSample:
    proc_root = Path("/proc")
    if not proc_root.is_dir():
        return ProcessLivenessSample(
            source="linux_proc",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )
    clk_tck = 100
    if hasattr(os, "sysconf"):
        try:
            clk_tck = int(os.sysconf("SC_CLK_TCK")) or 100
        except (OSError, ValueError):
            clk_tck = 100

    stats_by_pid: dict[int, tuple[int, int, int, int, int, int]] = {}
    children_map: dict[int, list[int]] = {}
    try:
        with os.scandir(proc_root) as it:
            for entry in it:
                if not entry.name.isdigit():
                    continue
                pid = int(entry.name)
                try:
                    raw = Path(entry.path, "stat").read_text(encoding="utf-8", errors="replace")
                except OSError:
                    continue
                parsed = _parse_linux_stat(raw)
                if parsed is None:
                    continue
                stats_by_pid[pid] = parsed
                children_map.setdefault(parsed[0], []).append(pid)
    except OSError:
        return ProcessLivenessSample(
            source="linux_proc",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )

    tree_pids: set[int] = set()
    for pid, (_ppid, pgrp, *_rest) in stats_by_pid.items():
        if pid == root_pid or pgrp == root_pid:
            tree_pids.add(pid)
    # Also walk ppid descendants in case a child switched process groups
    stack = list(tree_pids) or ([root_pid] if root_pid in stats_by_pid else [])
    while stack:
        cur = stack.pop()
        for child in children_map.get(cur, ()):
            if child not in tree_pids and child in stats_by_pid:
                tree_pids.add(child)
                stack.append(child)

    if not tree_pids:
        return ProcessLivenessSample(
            source="linux_proc",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )

    tree_cpu_ticks = 0
    root_cpu_ticks = 0
    tree_io_bytes = 0
    root_io_bytes = 0
    for pid in tree_pids:
        _ppid, _pgrp, utime, stime, cutime, cstime = stats_by_pid[pid]
        tree_cpu_ticks += utime + stime + cutime + cstime
        io_b = _read_linux_io_bytes(pid)
        tree_io_bytes += io_b
        if pid == root_pid:
            root_cpu_ticks = utime + stime
            root_io_bytes = io_b

    tcp = _linux_tcp_established(tree_pids) if check_tcp else None
    return ProcessLivenessSample(
        source="linux_proc",
        reliable=True,
        tree_cpu_s=tree_cpu_ticks / clk_tck,
        root_cpu_s=root_cpu_ticks / clk_tck,
        tree_io_bytes=tree_io_bytes,
        root_io_bytes=root_io_bytes,
        total_processes=len(tree_pids),
        active_processes=len(tree_pids),
        tcp_established=tcp,
        worktree_sig=worktree_sig,
    )


def _parse_ps_time(raw: str) -> float:
    """Parse BSD/POSIX `ps` CPU time (`MM:SS.cc`, `HH:MM:SS`, `D-HH:MM:SS`) into seconds."""
    text = raw.strip()
    days = 0
    if "-" in text:
        day_part, text = text.split("-", 1)
        days = int(day_part)
    parts = text.split(":")
    if len(parts) == 2:
        minutes, seconds = int(parts[0]), float(parts[1])
        return days * 86400.0 + minutes * 60.0 + seconds
    if len(parts) == 3:
        hours, minutes, seconds = int(parts[0]), int(parts[1]), float(parts[2])
        return days * 86400.0 + hours * 3600.0 + minutes * 60.0 + seconds
    return float(text)


def _sample_darwin(
    root_pid: int,
    *,
    check_tcp: bool,
    worktree_sig: tuple[int, int, int] | None,
) -> ProcessLivenessSample:
    try:
        res = subprocess.run(
            ["ps", "-axo", "pid=,pgid=,ppid=,time="],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=1.0,
        )
    except (OSError, subprocess.SubprocessError):
        return ProcessLivenessSample(
            source="darwin_ps",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )
    if res.returncode != 0:
        return ProcessLivenessSample(
            source="darwin_ps",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )

    cpu_by_pid: dict[int, float] = {}
    pgid_by_pid: dict[int, int] = {}
    children_map: dict[int, list[int]] = {}
    for line in res.stdout.splitlines():
        cols = line.split()
        if len(cols) < 4:
            continue
        try:
            pid = int(cols[0])
            pgid = int(cols[1])
            ppid = int(cols[2])
            cpu_s = _parse_ps_time(cols[3])
        except ValueError:
            continue
        cpu_by_pid[pid] = cpu_s
        pgid_by_pid[pid] = pgid
        children_map.setdefault(ppid, []).append(pid)

    tree_pids: set[int] = {pid for pid, pgid in pgid_by_pid.items() if pid == root_pid or pgid == root_pid}
    stack = list(tree_pids) or ([root_pid] if root_pid in cpu_by_pid else [])
    while stack:
        cur = stack.pop()
        for child in children_map.get(cur, ()):
            if child not in tree_pids and child in cpu_by_pid:
                tree_pids.add(child)
                stack.append(child)

    if not tree_pids:
        return ProcessLivenessSample(
            source="darwin_ps",
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )

    tree_cpu_s = sum(cpu_by_pid[p] for p in tree_pids)
    root_cpu_s = cpu_by_pid.get(root_pid, 0.0)
    tcp: bool | None = None
    if check_tcp:
        try:
            pid_arg = ",".join(str(p) for p in sorted(tree_pids))
            lsof = subprocess.run(
                ["lsof", "-nP", "-a", "-p", pid_arg, "-iTCP", "-sTCP:ESTABLISHED", "-Fn"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=1.5,
            )
            if lsof.returncode == 0:
                if any(line.startswith("n") for line in lsof.stdout.splitlines()):
                    tcp = True
                else:
                    tcp = None if lsof.stderr.strip() else False
            elif lsof.returncode == 1 and not lsof.stderr.strip():
                tcp = False
            else:
                tcp = None
        except (OSError, subprocess.SubprocessError):
            tcp = None

    return ProcessLivenessSample(
        source="darwin_ps",
        reliable=True,
        tree_cpu_s=tree_cpu_s,
        root_cpu_s=root_cpu_s,
        tree_io_bytes=0,
        root_io_bytes=0,
        total_processes=len(tree_pids),
        active_processes=len(tree_pids),
        tcp_established=tcp,
        worktree_sig=worktree_sig,
    )


def sample_process_tree(
    mp: ManagedProcess,
    *,
    work_dir: Path | None = None,
    check_tcp: bool = False,
) -> ProcessLivenessSample:
    """Capture an OS process-tree + optional TCP + worktree liveness sample. Never raises."""
    worktree_sig = _scan_worktree_sig(work_dir)
    try:
        root_pid = int(mp.pid)
        if root_pid <= 0:
            return ProcessLivenessSample(
                source=sys.platform,
                reliable=False,
                tcp_established=None,
                worktree_sig=worktree_sig,
                pids_complete=False,
                counters_complete=False,
                root_stats_ok=False,
            )
        if sys.platform == "win32":
            return _sample_win32(mp, root_pid, check_tcp=check_tcp, worktree_sig=worktree_sig)
        if sys.platform.startswith("linux"):
            return _sample_linux(root_pid, check_tcp=check_tcp, worktree_sig=worktree_sig)
        if sys.platform == "darwin":
            return _sample_darwin(root_pid, check_tcp=check_tcp, worktree_sig=worktree_sig)
        return ProcessLivenessSample(
            source=sys.platform,
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )
    except Exception:
        return ProcessLivenessSample(
            source=sys.platform,
            reliable=False,
            tcp_established=None,
            worktree_sig=worktree_sig,
            pids_complete=False,
            counters_complete=False,
            root_stats_ok=False,
        )


__all__ = ["ProcessLivenessSample", "sample_process_tree"]
