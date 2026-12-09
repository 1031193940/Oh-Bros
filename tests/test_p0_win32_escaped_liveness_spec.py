"""Frozen Track 1 (P0) contract: escaped-descendant liveness and safe Win32 teardown."""

import ctypes
import ctypes.wintypes
import importlib
import subprocess
import sys
from types import SimpleNamespace

import pytest

from oh_bros.execution import process_tree


def _liveness():
    return importlib.import_module("oh_bros.execution.liveness")


def _require(module, name):
    value = getattr(module, name, None)
    assert value is not None, f"{module.__name__}.{name} is required by the frozen Track 1 contract"
    return value


def _read(obj, name):
    value = getattr(obj, name, None)
    if callable(value):
        try:
            value = value()
        except TypeError:
            return None
    return value


def test_process_liveness_sample_additive_defaults():
    sample_cls = _require(_liveness(), "ProcessLivenessSample")
    sample = sample_cls(source="fixture", reliable=True)
    assert (sample.pids_complete, sample.counters_complete, sample.root_stats_ok) == (True, True, True)
    assert sample.tree_other_io_bytes == 0
    assert sample.escaped_processes == 0


def test_unreliable_fallback_marks_completeness_false():
    class Denied(process_tree.ManagedProcess):
        @property
        def pid(self):
            raise PermissionError("process accounting denied")

    mp = Denied(SimpleNamespace(pid=2**31 - 1))
    sample = _require(_liveness(), "sample_process_tree")(mp, work_dir=None, check_tcp=True)
    assert sample.reliable is False and sample.tcp_established is None
    assert (sample.pids_complete, sample.counters_complete, sample.root_stats_ok) == (False, False, False)


def _accounting_class():
    return _require(process_tree, "Win32EscapedAccounting")


def _accounting_record(acc, pid, ctime, cpu, io_bytes, other):
    key = (pid, *ctime)
    attempts = (
        (pid, ctime, cpu, io_bytes, other),
        (pid, *ctime, cpu, io_bytes, other),
        (pid, ctime, (cpu, io_bytes, other)),
        (key, (cpu, io_bytes, other)),
        ({key: (cpu, io_bytes, other)},),
    )
    for name in ("record", "update", "observe", "add", "accumulate"):
        method = getattr(acc, name, None)
        if not callable(method):
            continue
        for args in attempts:
            try:
                method(*args)
                return
            except TypeError:
                continue
        try:
            method(pid=pid, ctime=ctime, cpu_s=cpu, io_bytes=io_bytes, other_io_bytes=other)
            return
        except TypeError:
            continue
    pytest.fail("Win32EscapedAccounting must expose a record/update/observe method")


def _accounting_totals(acc):
    for prefix in ("tree_", "total_", ""):
        keys = (f"{prefix}cpu_s", f"{prefix}io_bytes", f"{prefix}other_io_bytes")
        if all(hasattr(acc, key) for key in keys):
            values = [_read(acc, key) for key in keys]
            if all(value is not None for value in values):
                return float(values[0]), int(values[1]), int(values[2])
    for name in ("totals", "snapshot", "get_totals"):
        result = _read(acc, name)
        if isinstance(result, (tuple, list)) and len(result) >= 3:
            return float(result[0]), int(result[1]), int(result[2])
    pytest.fail("Win32EscapedAccounting must expose cumulative tree CPU/IO/Other totals")


def _accounting_seen(acc):
    for name in ("total_seen_count", "escaped_total_seen", "total_seen", "seen_count"):
        value = _read(acc, name)
        if isinstance(value, int):
            return value
    pytest.fail("Win32EscapedAccounting must expose total_seen_count")


def _assert_totals(actual, expected):
    assert actual[0] == pytest.approx(expected[0])
    assert (actual[1], actual[2]) == (expected[1], expected[2])


def test_win32_escaped_accounting_retains_short_lived_child():
    acc = _accounting_class()()
    _accounting_record(acc, 500, (1, 2), 2.0, 100_000, 7_000)
    _assert_totals(_accounting_totals(acc), (2.0, 100_000, 7_000))
    assert _accounting_seen(acc) == 1


def test_win32_escaped_accounting_transient_miss_does_not_double_count():
    acc = _accounting_class()()
    _accounting_record(acc, 501, (3, 4), 1.0, 10_000, 1_000)
    _accounting_record(acc, 501, (3, 4), 1.0, 10_000, 1_000)
    _assert_totals(_accounting_totals(acc), (1.0, 10_000, 1_000))
    assert _accounting_seen(acc) == 1
    _accounting_record(acc, 501, (3, 4), 0.5, 5_000, 500)
    _assert_totals(_accounting_totals(acc), (1.0, 10_000, 1_000))
    _accounting_record(acc, 501, (3, 4), 1.5, 15_000, 1_500)
    _assert_totals(_accounting_totals(acc), (1.5, 15_000, 1_500))
    assert _accounting_seen(acc) == 1


def test_win32_escaped_accounting_pid_reuse_new_ctime_is_separate():
    acc = _accounting_class()()
    _accounting_record(acc, 502, (10, 1), 10.0, 100_000, 10_000)
    assert _accounting_seen(acc) == 1
    _accounting_record(acc, 502, (10, 2), 0.1, 1_000, 100)
    _assert_totals(_accounting_totals(acc), (10.1, 101_000, 10_100))
    assert _accounting_seen(acc) == 2


def test_win32_escaped_accounting_known_pids_excludes_inactive_tombstones():
    acc = _accounting_class()()
    acc.update_live({(600, 1, 2): (1.0, 1_000, 10)})
    assert acc.known_escaped_pids() == [(600, (1, 2))]
    acc.update_live({})
    assert acc.known_escaped_pids() == []
    _assert_totals(_accounting_totals(acc), (1.0, 1_000, 10))


def test_win32_escaped_accounting_never_evicts_active_keys_at_cap():
    acc = _accounting_class()(cap=2)
    active = {
        (10, 1, 10): (5.0, 100_000, 0),
        (11, 1, 11): (5.0, 100_000, 0),
        (12, 1, 12): (5.0, 100_000, 0),
    }
    for _ in range(2):
        acc.update_live(active)
        _assert_totals(_accounting_totals(acc), (15.0, 300_000, 0))
        assert _accounting_seen(acc) == 3


def test_managed_process_tolerates_job_without_handle():
    class JobWithoutHandle:
        def terminate(self, exit_code=1):
            pass

        def close(self):
            pass

    mp = process_tree.ManagedProcess(popen=SimpleNamespace(pid=1234), job=JobWithoutHandle(), assigned_to_job=True)
    assert mp.job_handle is None


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 suspended-spawn semantics")
def test_win32_spawn_sets_root_ctime_before_resuming_root(tmp_path, monkeypatch):
    created, resumed, ctime = {}, [], (0x1234, 0x5678)
    popen = SimpleNamespace(pid=4242, stdin=None, poll=lambda: None, kill=lambda: None, wait=lambda timeout=None: 0)
    job = SimpleNamespace(handle=1, assign_pid=lambda pid: True, terminate=lambda exit_code=1: None, close=lambda: None)
    original = process_tree.ManagedProcess

    def make(*args, **kwargs):
        created["mp"] = original(*args, **kwargs)
        return created["mp"]
    fake_subprocess = SimpleNamespace(
        Popen=lambda *args, **kwargs: popen, PIPE=subprocess.PIPE,
        DEVNULL=subprocess.DEVNULL, TimeoutExpired=subprocess.TimeoutExpired,
    )
    monkeypatch.setattr(process_tree, "subprocess", fake_subprocess)
    for name, value in (
        ("ManagedProcess", make),
        ("Win32JobHandle", lambda: job),
        ("_win32_resume_process", lambda pid: resumed.append(created["mp"].root_ctime)),
        ("_win32_process_create_time", lambda pid: ctime),
        ("_win32_query_pid_details", lambda pid: SimpleNamespace(
            status="ok", ctime=ctime, cpu_s=0.0, io_bytes=0, other_io_bytes=0)),
    ):
        monkeypatch.setattr(process_tree, name, value, raising=False)
    mp = process_tree.spawn_managed_process(
        [sys.executable, "-c", "pass"], cwd=tmp_path,
        stdout_target=subprocess.DEVNULL, stderr_target=subprocess.DEVNULL,
    )
    try:
        assert isinstance(mp.root_ctime, tuple) and len(mp.root_ctime) == 2
        assert all(isinstance(part, int) for part in mp.root_ctime)
        assert resumed and resumed[0] == mp.root_ctime
    finally:
        mp.close()


class _Detail:
    def __init__(self, status, ctime, cpu_s=0.0, io_bytes=0, other_io_bytes=0, exe="python.exe"):
        self.status, self.ctime, self.exe = status, ctime, exe
        self.cpu_s = self.cpu = cpu_s
        self.io_bytes = self.io = io_bytes
        self.other_io_bytes = self.other = other_io_bytes

    def __iter__(self):
        return iter((self.status, self.ctime, self.cpu_s, self.io_bytes, self.other_io_bytes))

    def __getitem__(self, key):
        return getattr(self, key) if isinstance(key, str) else tuple(self)[key]


class _FakeWin32:
    def __init__(self, entries, *, complete=True, job_info=None):
        self.entries, self.complete, self.job_info = entries, complete, job_info
        self.snapshot_calls = self._index = 0

    def CreateToolhelp32Snapshot(self, *args):
        self.snapshot_calls += 1
        self._index = 0
        return 1234

    def Process32FirstW(self, snap, entry_ref):
        self._index = 0
        return self._fill(entry_ref)

    def Process32NextW(self, snap, entry_ref):
        self._index += 1
        return self._fill(entry_ref)

    def _fill(self, entry_ref):
        entry = getattr(entry_ref, "_obj", entry_ref)
        if self._index >= len(self.entries):
            ctypes.set_last_error(18 if self.complete else 0)
            return False
        pid, parent_pid, exe = self.entries[self._index]
        entry.th32ProcessID, entry.th32ParentProcessID = pid, parent_pid
        if hasattr(entry, "szExeFile"):
            entry.szExeFile = exe
        ctypes.set_last_error(0)
        return True

    def CloseHandle(self, handle):
        return True

    def QueryInformationJobObject(self, handle, info_class, info_ref, size, ret):
        if self.job_info is None:
            return False
        info = getattr(info_ref, "_obj", info_ref)
        info.BasicInfo.TotalUserTime = self.job_info["user_100ns"]
        info.BasicInfo.TotalKernelTime = self.job_info["kernel_100ns"]
        info.BasicInfo.TotalProcesses = self.job_info["total"]
        info.BasicInfo.ActiveProcesses = self.job_info["active"]
        info.IoInfo.ReadTransferCount = self.job_info["read"]
        info.IoInfo.WriteTransferCount = self.job_info["write"]
        info.IoInfo.OtherTransferCount = self.job_info["other"]
        return True


class _KillWin32(_FakeWin32):
    """Toolhelp mock that also records ctime-checked TerminateProcess calls."""

    def __init__(self, entries, ctimes):
        super().__init__(entries)
        self.ctimes = ctimes
        self.terminated = []

    def OpenProcess(self, access, inherit, pid):
        return pid if pid in self.ctimes else 0

    def GetProcessTimes(self, handle, created, exited, kernel, user):
        target = getattr(created, "_obj", created)
        high, low = self.ctimes[handle]
        target.dwHighDateTime, target.dwLowDateTime = high, low
        return True

    def TerminateProcess(self, handle, exit_code):
        self.terminated.append(handle)
        return True


_MISSING = object()


def _patch_win32(monkeypatch, *, entries, ctimes, details, complete=True, job_info=None, job_pids=_MISSING):
    fake = _FakeWin32(entries, complete=complete, job_info=job_info)
    liveness = _liveness()

    def create_time(pid):
        return ctimes.get(pid)

    def detail_of(pid):
        return details.get(pid)

    def stats(pid):
        detail = details.get(pid)
        return None if detail is None or detail.status != "ok" else (detail.cpu_s, detail.io_bytes)

    for module, name in ((liveness, "_kernel32"), (process_tree, "kernel32")):
        if hasattr(module, name):
            monkeypatch.setattr(module, name, fake)
    for module in (liveness, process_tree):
        for name, value in (
            ("_win32_process_create_time", create_time),
            ("_win32_query_pid_details", detail_of),
            ("_win32_query_pid_stats", stats),
        ):
            if hasattr(module, name):
                monkeypatch.setattr(module, name, value)
    if job_pids is not _MISSING and hasattr(liveness, "_win32_job_pids"):
        monkeypatch.setattr(liveness, "_win32_job_pids", lambda handle: job_pids)
    return fake, liveness


def _descendant_snapshot_func():
    liveness = _liveness()
    for module in (process_tree, liveness):
        function = getattr(module, "_win32_descendant_snapshot", None)
        if callable(function):
            return function
    pytest.fail("_win32_descendant_snapshot must be exported for ctime/PID-reuse safety")


def _call_snapshot(function, root_pid, root_ctime):
    try:
        return function(root_pid, root_ctime=root_ctime)
    except TypeError:
        try:
            return function(root_pid, root_ctime)
        except TypeError:
            pytest.fail("_win32_descendant_snapshot must accept root_ctime")


def _snapshot_pids(result):
    for name in ("desc_pids", "pids", "processes", "tree_pids"):
        if hasattr(result, name):
            result = getattr(result, name)
            break
    if isinstance(result, tuple):
        result = next((item for item in result if isinstance(item, (set, frozenset, dict, list))), result[0])
    if isinstance(result, dict):
        return set(result)
    if isinstance(result, (set, frozenset, list, tuple)):
        return {int(item[0]) if isinstance(item, (tuple, list)) else int(item) for item in result}
    pytest.fail(f"unsupported descendant snapshot shape: {result!r}")


def _snapshot_with(monkeypatch, entries, ctimes, root_pid, root_ctime):
    details = {pid: _Detail("ok", ctimes[pid], exe=exe) for pid, _, exe in entries}
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details)
    return _snapshot_pids(_call_snapshot(_descendant_snapshot_func(), root_pid, root_ctime))


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 ctime filtering")
def test_win32_descendant_snapshot_excludes_phantom_child_with_older_ctime(monkeypatch):
    entries = [(500, 0, "python.exe"), (501, 500, "python.exe"), (502, 500, "node.exe"), (503, 502, "python.exe")]
    pids = _snapshot_with(monkeypatch, entries, {500: (5, 0), 501: (6, 0), 502: (4, 0), 503: (7, 0)}, 500, (5, 0))
    assert 501 in pids and 502 not in pids and 503 not in pids


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 root identity check")
def test_win32_descendant_snapshot_refuses_reused_root_pid(monkeypatch):
    entries = [(600, 0, "python.exe"), (601, 600, "python.exe")]
    pids = _snapshot_with(monkeypatch, entries, {600: (6, 0), 601: (7, 0)}, 600, (1, 0))
    assert 601 not in pids


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 ctime filtering")
@pytest.mark.parametrize("current_ctime", [(99, 0), None])
def test_win32_descendant_snapshot_drops_unverified_escaped_seed(monkeypatch, current_ctime):
    entries = [(700, 0, "python.exe"), (800, 999, "node.exe"), (801, 800, "python.exe")]
    ctimes = {700: (10, 0), 801: (100, 0)}
    if current_ctime is not None:
        ctimes[800] = current_ctime
    details = {pid: _Detail("ok", ctimes[pid], exe=exe) for pid, _, exe in entries if pid in ctimes}
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details)
    function = _descendant_snapshot_func()
    result = function({700, 800}, root_pid=700, root_ctime=(10, 0), seed_ctimes={800: (12, 0)})
    pids = _snapshot_pids(result)
    assert 700 in pids and 800 not in pids and 801 not in pids


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 root identity check")
def test_win32_descendant_snapshot_walks_gone_root_children_with_ctime_floor(monkeypatch):
    entries = [(700, 0, "python.exe"), (701, 700, "python.exe"), (702, 700, "node.exe")]
    ctimes = {701: (11, 0), 702: (9, 0)}
    details = {
        700: _Detail("gone", (10, 0), exe="python.exe"),
        701: _Detail("ok", (11, 0), exe="python.exe"),
        702: _Detail("ok", (9, 0), exe="node.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details)
    pids = _snapshot_pids(_call_snapshot(_descendant_snapshot_func(), 700, (10, 0)))
    assert 701 in pids and 702 not in pids and 700 not in pids


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 ctime filtering")
def test_win32_descendant_snapshot_walks_gone_escaped_seed_children_with_ctime_floor(monkeypatch):
    entries = [(100, 0, "python.exe"), (200, 999, "node.exe"), (300, 200, "python.exe"), (301, 200, "python.exe")]
    ctimes = {100: (1, 100), 300: (1, 300), 301: (1, 50)}
    details = {
        100: _Detail("ok", (1, 100), exe="python.exe"),
        200: _Detail("gone", (1, 200), exe="node.exe"),
        300: _Detail("ok", (1, 300), exe="python.exe"),
        301: _Detail("ok", (1, 50), exe="python.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details)

    result = process_tree._win32_snapshot_descendants(100, root_ctime=(1, 100), extra_seeds=[(200, (1, 200))])

    # Dead escaped seed 200 must still expose live grandchild 300, but its ctime floor
    # must reject the older phantom 301 that merely reuses parent PID 200.
    assert result == [(300, (1, 300))]


@pytest.mark.skipif(sys.platform != "win32", reason="Toolhelp32 ctime filtering")
def test_win32_snapshot_descendants_reports_live_ctime_for_reused_seed_pid(monkeypatch):
    # Escaped seed 200 exited and the root spawned a brand-new child that was assigned
    # the recycled PID 200: the snapshot must report the live ctime, never the stale seed one.
    entries = [(100, 0, "python.exe"), (200, 100, "node.exe")]
    ctimes = {100: (1, 100), 200: (1, 300)}
    details = {
        100: _Detail("ok", (1, 100), exe="python.exe"),
        200: _Detail("ok", (1, 300), exe="node.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details)

    result = process_tree._win32_snapshot_descendants(100, root_ctime=(1, 100), extra_seeds=[(200, (1, 200))])

    assert result == [(200, (1, 300))]


@pytest.mark.skipif(sys.platform != "win32", reason="Win64 job-object prototype")
def test_win32_query_information_job_object_declares_argtypes():
    # A Win64 HANDLE above 2^31 - 1 overflows ctypes' default int marshalling unless the
    # prototype declares HANDLE; guard the declaration used by _win32_job_pids.
    query = process_tree.kernel32.QueryInformationJobObject
    assert query.argtypes is not None
    assert query.argtypes[0] is ctypes.wintypes.HANDLE
    assert query.restype is ctypes.wintypes.BOOL


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 terminate safety")
def test_win32_kill_descendants_skips_missing_ctime(monkeypatch):
    calls = []

    class Kernel:
        def OpenProcess(self, *args):
            calls.append(args)
            return 0

    monkeypatch.setattr(process_tree, "kernel32", Kernel())
    monkeypatch.setattr(
        process_tree, "_win32_process_create_time",
        lambda pid: pytest.fail("orig_ctime=None must never be verified or blind-killed by bare PID"),
        raising=False,
    )
    process_tree._win32_kill_descendants([(43210, None)])
    assert calls == []


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 terminate safety")
def test_win32_terminate_tree_never_kills_recycled_escaped_seed(monkeypatch):
    recycled_ctime = (99, 0)
    entries = [(100, 0, "python.exe"), (101, 100, "python.exe"), (200, 999, "node.exe"), (201, 200, "python.exe")]
    ctimes = {100: (10, 0), 101: (11, 0), 200: recycled_ctime, 201: (100, 0)}
    details = {pid: _Detail("ok", ctimes[pid], exe=exe) for pid, _, exe in entries}
    fake = _KillWin32(entries, ctimes)
    monkeypatch.setattr(process_tree, "kernel32", fake)
    monkeypatch.setattr(process_tree, "_win32_process_create_time", lambda pid: ctimes.get(pid))
    monkeypatch.setattr(process_tree, "_win32_query_pid_details", lambda pid: details.get(pid))
    popen = SimpleNamespace(pid=100, stdin=None, poll=lambda: None, kill=lambda: None, wait=lambda timeout=None: 0)
    job = SimpleNamespace(handle=0x1234, terminate=lambda exit_code=1: None, close=lambda: None)
    mp = process_tree.ManagedProcess(popen=popen, job=job, assigned_to_job=True, root_ctime=(10, 0))
    # Still marked active with its old ctime: termination must verify the seed rather
    # than BFS from the recycled PID and sweep its unrelated child.
    mp.escaped_accounting.update_live({(200, 12, 0): (2.0, 200_000, 20_000)})

    mp.terminate_tree()

    assert 101 in fake.terminated
    assert 200 not in fake.terminated and 201 not in fake.terminated


_ENTRIES = [(100, 0, "python.exe"), (101, 100, "python.exe"), (200, 100, "node.exe")]
_CTIMES = {100: (10, 0), 101: (11, 0), 200: (12, 0)}
_JOB_INFO = {"user_100ns": 50_000_000, "kernel_100ns": 50_000_000, "total": 5, "active": 2,
             "read": 400_000, "write": 600_000, "other": 100_000}


def _details(*, escaped_status="ok", escaped_exe="node.exe", root_status="ok"):
    return {
        100: _Detail(root_status, _CTIMES[100], 5.0, 500_000, 50_000, "python.exe"),
        101: _Detail("ok", _CTIMES[101], 9.0, 900_000, 90_000, "python.exe"),
        200: _Detail(escaped_status, _CTIMES[200], 2.0, 200_000, 20_000, escaped_exe),
    }


def _managed_for_sample():
    popen = SimpleNamespace(pid=100, stdin=None, poll=lambda: None)
    return process_tree.ManagedProcess(popen=popen, job=SimpleNamespace(handle=0x1234), assigned_to_job=True)


def _patch_tcp_no_match(monkeypatch, liveness):
    calls = []

    def check(*args, **kwargs):
        pids = kwargs.get("tree_pids") or next((arg for arg in args if isinstance(arg, (set, frozenset))), set())
        calls.append(set(pids))
        return False

    for module in (liveness, process_tree):
        if hasattr(module, "_win32_check_tcp_af"):
            monkeypatch.setattr(module, "_win32_check_tcp_af", check)
    return calls


def _run_sample(monkeypatch, *, details=None, complete=True, job_pids=_MISSING, check_tcp=False, tcp=False):
    fake, liveness = _patch_win32(
        monkeypatch, entries=_ENTRIES, ctimes=_CTIMES, details=details or _details(),
        complete=complete, job_info=_JOB_INFO, job_pids=job_pids,
    )
    calls = _patch_tcp_no_match(monkeypatch, liveness) if tcp else []
    return fake, liveness._sample_win32(_managed_for_sample(), 100, check_tcp=check_tcp, worktree_sig=None), calls


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_sample_unions_escaped_pids_and_adds_only_escaped_counters(monkeypatch):
    _fake, sample, tcp_calls = _run_sample(monkeypatch, job_pids={100, 101}, check_tcp=True, tcp=True)
    assert sample.source == "win32_job" and sample.reliable is True
    assert sample.tree_cpu_s == pytest.approx(12.0)
    assert (sample.tree_io_bytes, sample.tree_other_io_bytes) == (1_200_000, 120_000)
    assert sample.escaped_processes == 1
    assert sample.pids_complete is True and sample.counters_complete is True
    assert tcp_calls and all(pids == {100, 101, 200} for pids in tcp_calls)


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_root_stat_failure_keeps_sample_usable(monkeypatch):
    _fake, sample, _calls = _run_sample(monkeypatch, details=_details(root_status="denied"), job_pids={100, 101})
    assert sample.reliable is True and sample.source == "win32_job"
    assert sample.root_stats_ok is False
    assert sample.tree_cpu_s == pytest.approx(12.0)


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
@pytest.mark.parametrize(
    ("exe", "status", "complete"),
    [
        ("CONHOST.EXE", "denied", True),
        ("conhost.exe", "denied", True),
        ("OpenConsole.exe", "denied", True),
        ("node.exe", "denied", False),
        ("node.exe", "error", False),
    ],
)
def test_win32_denied_escaped_helper_completeness(monkeypatch, exe, status, complete):
    _fake, sample, _calls = _run_sample(
        monkeypatch, details=_details(escaped_status=status, escaped_exe=exe), job_pids={100, 101}
    )
    assert sample.counters_complete is complete


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
@pytest.mark.parametrize("job_pids", [set(), None])
def test_win32_empty_or_missing_job_pids_reuses_single_snapshot(monkeypatch, job_pids):
    fake, sample, _calls = _run_sample(monkeypatch, job_pids=job_pids)
    assert sample.source == "win32_snapshot"
    assert sample.tree_cpu_s == pytest.approx(16.0)
    assert (sample.tree_io_bytes, sample.tree_other_io_bytes) == (1_600_000, 160_000)
    assert fake.snapshot_calls == 1
    assert sample.pids_complete is False
    assert sample.counters_complete is True


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_sample_never_accounts_recycled_escaped_tombstone(monkeypatch):
    recycled_ctime = (99, 0)
    entries = [(100, 0, "python.exe"), (101, 100, "python.exe"), (200, 999, "node.exe"), (201, 200, "python.exe")]
    ctimes = {100: (10, 0), 101: (11, 0), 200: recycled_ctime, 201: (100, 0)}
    details = {
        pid: _Detail("ok", ctimes[pid], exe=exe) for pid, _, exe in entries
    }
    _patch_win32(
        monkeypatch, entries=entries, ctimes=ctimes, details=details, job_info=_JOB_INFO, job_pids={100, 101}
    )
    liveness = _liveness()
    mp = _managed_for_sample()
    mp.root_ctime = (10, 0)
    # A previous sample saw escaped PID 200 with an older creation time; it is now a
    # dead tombstone (_peaks) whose PID has been recycled by an unrelated process.
    mp.escaped_accounting.update_live({(200, 12, 0): (2.0, 200_000, 20_000)})
    mp.escaped_accounting.update_live({})
    assert mp.escaped_accounting.known_escaped_pids() == []

    sample = liveness._sample_win32(mp, 100, check_tcp=False, worktree_sig=None)

    assert sample.escaped_processes == 0
    assert sample.tree_cpu_s == pytest.approx(12.0)  # job 10.0 + historical tombstone 2.0, never reused 20.0
    assert mp.escaped_accounting.known_escaped_pids() == []


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_sample_skips_pid_that_entered_job_after_pid_query(monkeypatch):
    class JobAwareFake(_FakeWin32):
        def OpenProcess(self, access, inherit, pid):
            return pid

        def IsProcessInJob(self, handle, job_handle, result_ref):
            result = getattr(result_ref, "_obj", result_ref)
            result.value = 1 if handle == 200 else 0
            return True

    detail_map = _details()
    fake = JobAwareFake(_ENTRIES, job_info=_JOB_INFO)
    liveness = _liveness()
    monkeypatch.setattr(liveness, "_kernel32", fake)
    monkeypatch.setattr(process_tree, "kernel32", fake)
    for module in (liveness, process_tree):
        for name, value in (
            ("_win32_process_create_time", lambda pid: _CTIMES.get(pid)),
            ("_win32_query_pid_details", lambda pid: detail_map.get(pid)),
        ):
            if hasattr(module, name):
                monkeypatch.setattr(module, name, value)
    monkeypatch.setattr(liveness, "_win32_job_pids", lambda handle: {100, 101})

    sample = liveness._sample_win32(_managed_for_sample(), 100, check_tcp=False, worktree_sig=None)

    # PID 200 appeared in the snapshot but is now inside the job; it must not be escaped.
    assert sample.escaped_processes == 0


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_incomplete_snapshot_never_claims_no_tcp(monkeypatch):
    _fake, sample, _calls = _run_sample(monkeypatch, complete=False, job_pids={100}, check_tcp=True, tcp=True)
    assert sample.tcp_established is None and sample.pids_complete is False


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_job_recycled_root_pid_is_not_trusted(monkeypatch):
    entries = [(100, 0, "python.exe"), (101, 100, "python.exe"), (200, 101, "node.exe")]
    ctimes = {100: (99, 0), 101: (11, 0), 200: (12, 0)}
    details = {
        100: _Detail("ok", (99, 0), 50.0, 5_000_000, 500_000, "python.exe"),
        101: _Detail("ok", (11, 0), 9.0, 900_000, 90_000, "python.exe"),
        200: _Detail("ok", (12, 0), 2.0, 200_000, 20_000, "node.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details, job_info=_JOB_INFO, job_pids={101})
    liveness = _liveness()
    calls = _patch_tcp_no_match(monkeypatch, liveness)
    mp = _managed_for_sample()
    mp.root_ctime = (10, 0)

    sample = liveness._sample_win32(mp, 100, check_tcp=True, worktree_sig=None)

    assert sample.source == "win32_job" and sample.reliable is True
    assert sample.root_stats_ok is False
    assert (sample.root_cpu_s, sample.root_io_bytes) == (0.0, 0)
    assert calls and all(100 not in pids for pids in calls)
    assert all(pids == {101, 200} for pids in calls)


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_snapshot_recycled_root_pid_is_not_trusted(monkeypatch):
    entries = [(100, 0, "python.exe"), (200, 999, "node.exe")]
    ctimes = {100: (99, 0), 200: (12, 0)}
    details = {
        100: _Detail("ok", (99, 0), 50.0, 5_000_000, 500_000, "python.exe"),
        200: _Detail("ok", (12, 0), 2.0, 200_000, 20_000, "node.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details, job_info=_JOB_INFO, job_pids=None)
    liveness = _liveness()
    calls = _patch_tcp_no_match(monkeypatch, liveness)
    mp = _managed_for_sample()
    mp.root_ctime = (10, 0)
    mp.escaped_accounting.update_live({(200, 12, 0): (2.0, 200_000, 20_000)})

    sample = liveness._sample_win32(mp, 100, check_tcp=True, worktree_sig=None)

    assert sample.source == "win32_snapshot" and sample.reliable is True
    assert sample.root_stats_ok is False
    assert (sample.root_cpu_s, sample.root_io_bytes) == (0.0, 0)
    assert sample.pids_complete is False
    assert calls and all(100 not in pids for pids in calls)
    assert all(pids == {200} for pids in calls)


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 job accounting")
def test_win32_snapshot_recycled_root_after_snapshot_is_not_accounted(monkeypatch):
    entries = [(100, 0, "python.exe"), (101, 100, "python.exe")]
    ctimes = {100: (10, 0), 101: (11, 0)}
    details = {
        100: _Detail("ok", (10, 0), 1.0, 100_000, 10_000, "python.exe"),
        101: _Detail("ok", (11, 0), 9.0, 900_000, 90_000, "python.exe"),
    }
    _patch_win32(monkeypatch, entries=entries, ctimes=ctimes, details=details, job_info=None, job_pids=None)
    liveness = _liveness()
    calls = _patch_tcp_no_match(monkeypatch, liveness)
    root_queries = {"count": 0}

    def detail_after_snapshot(pid):
        if pid == 100:
            root_queries["count"] += 1
            if root_queries["count"] > 1:
                # Snapshot verified root ctime (10, 0), but the root exited and its PID
                # was reused before the sampler queried it again.
                return _Detail("ok", (99, 0), 50.0, 5_000_000, 500_000, "python.exe")
        return details.get(pid)

    for module in (liveness, process_tree):
        monkeypatch.setattr(module, "_win32_query_pid_details", detail_after_snapshot)
    mp = _managed_for_sample()
    mp.root_ctime = (10, 0)

    sample = liveness._sample_win32(mp, 100, check_tcp=True, worktree_sig=None)

    assert sample.source == "win32_snapshot" and sample.reliable is True
    assert sample.root_stats_ok is False
    assert (sample.root_cpu_s, sample.root_io_bytes) == (0.0, 0)
    assert sample.tree_cpu_s == pytest.approx(9.0)
    assert (sample.tree_io_bytes, sample.tree_other_io_bytes) == (900_000, 90_000)
    assert (sample.total_processes, sample.active_processes) == (1, 1)
    assert calls and all(pids == {101} for pids in calls)


@pytest.mark.skipif(sys.platform != "win32", reason="Win32 terminate safety")
def test_win32_terminate_tree_seeds_live_job_pids(monkeypatch):
    entries = [(100, 0, "python.exe"), (101, 100, "python.exe"), (200, 101, "node.exe")]
    ctimes = {100: (99, 0), 101: (11, 0), 200: (12, 0)}
    details = {pid: _Detail("ok", ctimes[pid], exe=exe) for pid, _, exe in entries}
    fake = _KillWin32(entries, ctimes)
    monkeypatch.setattr(process_tree, "kernel32", fake)
    monkeypatch.setattr(process_tree, "_win32_process_create_time", lambda pid: ctimes.get(pid))
    monkeypatch.setattr(process_tree, "_win32_query_pid_details", lambda pid: details.get(pid))
    monkeypatch.setattr(process_tree, "_win32_job_pids", lambda handle: {101}, raising=False)
    popen = SimpleNamespace(pid=100, stdin=None, poll=lambda: None, kill=lambda: None, wait=lambda timeout=None: 0)
    job = SimpleNamespace(handle=0x1234, terminate=lambda exit_code=1: None, close=lambda: None)
    mp = process_tree.ManagedProcess(popen=popen, job=job, assigned_to_job=True, root_ctime=(10, 0))

    mp.terminate_tree()

    # Root PID 100 was recycled, so the escaped grandchild is only reachable by seeding
    # the still-live in-job PID 101 captured from the job object.
    assert 101 in fake.terminated
    assert 200 in fake.terminated
    assert 100 not in fake.terminated

