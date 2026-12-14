"""Compatibility exports for runtime_primitives."""

import sys

from oh_bros import runtime_primitives
from oh_bros.ports import share_legacy_bindings
from oh_bros.runtime_primitives import (
    IS_WINDOWS as IS_WINDOWS, subprocess as subprocess, ManagedProcess as ManagedProcess,
    Win32EscapedAccounting as Win32EscapedAccounting, Win32JobHandle as Win32JobHandle,
    Win32PidStats as Win32PidStats, _WIN32_BENIGN_HELPER_EXES as _WIN32_BENIGN_HELPER_EXES,
    _WIN32_ESCAPED_ACCOUNTING_CAP as _WIN32_ESCAPED_ACCOUNTING_CAP, _write_stdin as _write_stdin,
    spawn_managed_process as spawn_managed_process,
)

if sys.platform == "win32":
    from oh_bros.runtime_primitives import (
        CREATE_NEW_PROCESS_GROUP as CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW as CREATE_NO_WINDOW,
        CREATE_SUSPENDED as CREATE_SUSPENDED, ERROR_MORE_DATA as ERROR_MORE_DATA, FILETIME as FILETIME,
        IO_COUNTERS as IO_COUNTERS, JOBOBJECT_BASIC_LIMIT_INFORMATION as JOBOBJECT_BASIC_LIMIT_INFORMATION,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION as JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS as JOB_OBJECT_BASIC_PROCESS_ID_LIST_CLASS,
        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS as JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE as JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, MAX_PATH as MAX_PATH,
        PROCESSENTRY32W as PROCESSENTRY32W, PROCESS_ALL_ACCESS as PROCESS_ALL_ACCESS,
        PROCESS_QUERY_LIMITED_INFORMATION as PROCESS_QUERY_LIMITED_INFORMATION,
        PROCESS_SET_QUOTA as PROCESS_SET_QUOTA, PROCESS_SUSPEND_RESUME as PROCESS_SUSPEND_RESUME,
        PROCESS_TERMINATE as PROCESS_TERMINATE, TH32CS_SNAPPROCESS as TH32CS_SNAPPROCESS,
        _win32_descendant_snapshot as _win32_descendant_snapshot, _win32_job_pids as _win32_job_pids,
        _win32_kill_descendants as _win32_kill_descendants, _win32_open_for_job as _win32_open_for_job,
        _win32_process_create_time as _win32_process_create_time,
        _win32_query_pid_details as _win32_query_pid_details, _win32_resume_process as _win32_resume_process,
        _win32_snapshot_descendants as _win32_snapshot_descendants, kernel32 as kernel32, ntdll as ntdll,
    )

share_legacy_bindings(__name__, runtime_primitives, (
    "subprocess", "ManagedProcess", "Win32JobHandle", "kernel32", "ntdll", "_win32_job_pids",
    "_win32_resume_process", "_win32_process_create_time", "_win32_query_pid_details",
    "_win32_kill_descendants", "_win32_snapshot_descendants", "_win32_descendant_snapshot",
))
