"""Regression coverage for descriptor-bound reads and legacy workspace hooks."""

from __future__ import annotations

import ast
import ctypes
import hashlib
import inspect
import os
import stat
import sys
from contextlib import contextmanager, nullcontext
from ctypes import wintypes
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from oh_bros.quality import arena_delivery, blind_review
from oh_bros.workspace import context_pack, isolation, safe_io


def test_safe_io_only_imports_stdlib():
    tree = ast.parse(Path(safe_io.__file__).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name.partition(".")[0] in sys.stdlib_module_names
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            assert node.module.partition(".")[0] in sys.stdlib_module_names


@contextmanager
def _win32(monkeypatch, loader):
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "msvcrt", SimpleNamespace(get_osfhandle=lambda fd: fd + 100))
        patch.setattr(ctypes, "WinDLL", loader, raising=False)
        patch.setattr(sys, "platform", "win32")
        patch.setattr(context_pack, "_KERNEL32", None)
        patch.setattr(safe_io, "_KERNEL32", None)
        yield patch


class _Dll:
    def __init__(self, path):
        self.path = path
        self.sizes = []

    def GetFinalPathNameByHandleW(self, handle, buf, size, flags):
        assert handle.value == 103 and flags == 0
        self.sizes.append(size)
        if len(self.path) >= size:
            return len(self.path) + 1
        buf.value = self.path
        return len(self.path)


@pytest.mark.parametrize("first,second", [(safe_io, context_pack), (context_pack, safe_io)])
def test_kernel32_independent_caches_and_stateless_isolation(monkeypatch, first, second):
    dlls = [_Dll(r"\\?\C:\mock" + str(i)) for i in range(4)]
    load = Mock(side_effect=dlls)
    with _win32(monkeypatch, load) as patch:
        assert first._win32_final_path_for_fd(3) == r"C:\mock0"
        assert first._kernel32() is dlls[0]
        assert second._KERNEL32 is None
        assert second._kernel32() is dlls[1]
        assert second._win32_final_path_for_fd(3) == r"C:\mock1"
        assert isolation._win32_final_path_for_fd(3) == r"C:\mock2"
        assert isolation._win32_final_path_for_fd(3) == r"C:\mock3"
        assert first._KERNEL32 is dlls[0] and second._KERNEL32 is dlls[1]
        patch.setattr(sys, "platform", "linux")
        assert safe_io._load_kernel32() is None
        for module in (first, second):
            assert module._kernel32() is None
            assert module._win32_final_path_for_fd(3) is None
        assert first._KERNEL32 is dlls[0] and second._KERNEL32 is dlls[1]
    assert load.call_args_list == [call("kernel32", use_last_error=True)] * 4


@pytest.mark.parametrize("dll", [None, object(), SimpleNamespace(GetFinalPathNameByHandleW=42)])
def test_missing_kernel32_or_export_fails_closed(monkeypatch, dll):
    with _win32(monkeypatch, Mock(return_value=dll)):
        for module in (safe_io, context_pack, isolation):
            assert module._win32_final_path_for_fd(3) is None


def test_bound_method_unc_and_buffer_retry(monkeypatch):
    dll = _Dll(r"\\?\UNC\server\share" + "x" * 512)
    with _win32(monkeypatch, Mock(return_value=dll)):
        assert context_pack._win32_final_path_for_fd(3) == r"\\server\share" + "x" * 512
        assert dll.sizes == [512, len(dll.path) + 2]


@pytest.mark.parametrize("result", [0, 65537])
def test_win32_failed_or_oversized_result(monkeypatch, result):
    dll = SimpleNamespace(GetFinalPathNameByHandleW=lambda *args: result)
    with _win32(monkeypatch, Mock(return_value=dll)):
        assert safe_io._win32_final_path_for_fd(3) is None


class _Export:
    argtypes = None

    def __init__(self):
        self.writes = []

    def __setattr__(self, name, value):
        if name in ("restype", "argtypes"):
            self.writes.append((name, value))
        super().__setattr__(name, value)

    def __call__(self, handle, buf, size, flags):
        buf.value = "test"
        return 4


def test_writable_export_configured_once_before_caching(monkeypatch):
    export = _Export()
    dll = SimpleNamespace(GetFinalPathNameByHandleW=export)
    with _win32(monkeypatch, Mock(return_value=dll)):
        assert context_pack._kernel32() is dll
        assert safe_io._KERNEL32 is None
        assert export.argtypes is not None
        assert safe_io._win32_final_path_for_fd(3) == "test"
        assert context_pack._win32_final_path_for_fd(3) == "test"
    assert export.writes == [
        ("restype", wintypes.DWORD),
        ("argtypes", [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]),
    ]


def test_read_only_export_and_late_kernel_hook(monkeypatch):
    class ReadOnly:
        __slots__ = ()
        argtypes = None

        def __call__(self, handle, buf, size, flags):
            buf.value = "fixed"
            return 5

    load = Mock(side_effect=AssertionError("unexpected DLL load"))
    with _win32(monkeypatch, load) as patch:
        dll = SimpleNamespace(GetFinalPathNameByHandleW=ReadOnly())
        patch.setattr(context_pack, "_kernel32", lambda: dll)
        assert context_pack._win32_final_path_for_fd(3) == "fixed"
        export = _Export()
        dll.GetFinalPathNameByHandleW = export
        assert context_pack._win32_final_path_for_fd(3) == "test"
        assert len(export.writes) == 2


def test_reparse_flag_propagates_and_restores(monkeypatch):
    modules = (isolation, context_pack, safe_io, blind_review, arena_delivery)
    assert context_pack.is_reparse_or_symlink is isolation.is_reparse_or_symlink
    original = isolation.IS_WINDOWS
    probe = Path("probe")
    real = os.lstat

    def lstat(path, *args, **kwargs):
        if path == probe:
            return SimpleNamespace(st_mode=stat.S_IFREG, st_file_attributes=0x0400)
        return real(path, *args, **kwargs)

    with monkeypatch.context() as outer:
        outer.setattr(os, "lstat", lstat)
        for windows in (True, False):
            with monkeypatch.context() as patch:
                patch.setattr(isolation, "IS_WINDOWS", windows)
                assert safe_io.IS_WINDOWS is windows
                for module in modules:
                    assert module.is_reparse_or_symlink(probe) is windows
            assert isolation.IS_WINDOWS is safe_io.IS_WINDOWS is original
            for module in modules:
                assert module.is_reparse_or_symlink(probe) is original


def test_workspace_record_local_hooks_and_duplicate_keys(tmp_path, monkeypatch):
    record = tmp_path / "view.json"
    record.write_bytes(b'{"view": 1}')
    assert arena_delivery.read_workspace_record is isolation.read_workspace_record
    assert arena_delivery.read_workspace_record(tmp_path, record) == {"view": 1}
    with monkeypatch.context() as patch:
        patch.setattr(isolation, "is_reparse_or_symlink", lambda path: path == tmp_path)
        with pytest.raises(ValueError, match="unsafe_arena_directory"):
            arena_delivery.read_workspace_record(tmp_path, record)
    with monkeypatch.context() as patch:
        read = Mock(return_value=b'{"view": 1, "view": 2}')
        patch.setattr(isolation, "_arena_file", read)
        with pytest.raises(ValueError, match="duplicate JSON key"):
            arena_delivery.read_workspace_record(tmp_path, record)
        read.assert_called_once_with(tmp_path, record, 16 << 20)


def test_blind_review_uses_local_hooks(tmp_path, monkeypatch):
    path = tmp_path / "pack.md"
    assert arena_delivery._arena_file is blind_review._arena_file
    with monkeypatch.context() as patch:
        patch.setattr(blind_review, "is_reparse_or_symlink", Mock(side_effect=OSError))
        with pytest.raises(ValueError, match="unsafe_arena_directory"):
            arena_delivery._arena_file(tmp_path, path, 3)
        patch.setattr(blind_review, "_is_link_fail_closed", lambda _: False)
        read = Mock(return_value=b"abc")
        patch.setattr(blind_review, "_read_bounded_file", read)
        assert arena_delivery._arena_file(tmp_path, path, 3) == b"abc"
        read.assert_called_once_with(tmp_path, tmp_path.resolve(), path.name, require_single_link=True, max_bytes=3)


def test_call_time_limits_for_bytes_and_text(tmp_path, monkeypatch):
    data = b"abcdef"
    path = tmp_path / "sample.txt"
    path.write_bytes(data)
    args = tmp_path, tmp_path.resolve(), path.name
    with monkeypatch.context() as patch:
        patch.setattr(context_pack, "_MAX_FILE_BYTES", 3)
        assert context_pack._read_file_bytes_safe(*args) == b"abc"
        assert safe_io._read_file_bytes_safe(*args) == data
        with pytest.raises(ValueError, match="arena_input_too_large"):
            context_pack._read_file_bytes_safe(*args, require_single_link=True)
        assert context_pack._read_file_bytes_safe(*args, require_single_link=True, max_bytes=6) == data
        for limit in (0, -1):
            assert context_pack._read_file_bytes_safe(*args, max_bytes=limit) == b""
            assert context_pack._read_text_safe(*args, max_bytes=limit) == ""
            with pytest.raises(ValueError, match="arena_input_too_large"):
                context_pack._read_file_bytes_safe(*args, require_single_link=True, max_bytes=limit)
        with path.open("rb") as stream:
            assert context_pack._read_fd_text_strict(stream.fileno()) == "abc"
        assert context_pack._read_text_with_meta_safe(*args) == ("abc", hashlib.sha256(data).hexdigest(), True)
        assert context_pack._read_text_safe(*args) == "abc"
        patch.setattr(context_pack, "_MAX_FILE_BYTES", 1)
        assert context_pack._read_text_safe(*args) == "a"
        assert context_pack._read_file_bytes_safe(*args) == b"a"


def test_context_pack_fd_zero_and_read_hooks(tmp_path, monkeypatch):
    args = tmp_path, tmp_path.resolve(), "sample"
    with monkeypatch.context() as patch:
        opened = Mock(side_effect=lambda *a, **kw: nullcontext(0))
        read = Mock(side_effect=[b"ok", OSError(), ValueError("arena_input_too_large")])
        patch.setattr(context_pack, "_open_file_fd_safe", opened)
        patch.setattr(context_pack, "_read_fd_bounded", read)
        patch.setattr(context_pack, "_MAX_FILE_BYTES", 2)
        assert context_pack._read_file_bytes_safe(*args, require_single_link=True) == b"ok"
        opened.assert_called_once_with(*args, require_single_link=True)
        read.assert_called_once_with(0, 2, reject_overflow=True)
        assert context_pack._read_file_bytes_safe(*args) is None
        with pytest.raises(ValueError, match="arena_input_too_large"):
            context_pack._read_file_bytes_safe(*args, require_single_link=True)
        patch.setattr(context_pack, "_open_file_fd_safe", lambda *a, **kw: nullcontext(None))
        assert context_pack._read_file_bytes_safe(*args) is None
        assert read.call_count == 3


def test_secret_hook_applies_to_walk_entry_open_and_read(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    (tmp_path / "private").mkdir()
    for rel in ("private/file", "other.txt", "public.txt"):
        (tmp_path / rel).write_bytes(b"ok")
    assert context_pack.is_secret_filename is isolation.is_secret_filename is safe_io.is_secret_filename
    with monkeypatch.context() as patch:
        patch.setattr(context_pack, "is_secret_filename", lambda name: name in {"private", "other.txt"})
        assert context_pack._safe_walk_files(tmp_path, root) == ["public.txt"]
        for rel in ("private/file", "other.txt"):
            assert context_pack._safe_entry(tmp_path, root, rel) is None
            with context_pack._open_file_fd_safe(tmp_path, root, rel) as fd:
                assert fd is None
            assert context_pack._read_file_bytes_safe(tmp_path, root, rel) is None
            assert context_pack._read_text_safe(tmp_path, root, rel) is None
            assert safe_io._read_file_bytes_safe(tmp_path, root, rel) == b"ok"


@pytest.mark.parametrize("rel", [".env", ".Env.Local", "secret.KEY", "cert.PEM", "NODE_MODULES/a", ".GiT/a"])
def test_ignored_and_secret_paths_are_unreadable(tmp_path, rel):
    path = tmp_path / rel
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(b"private")
    for module in (safe_io, context_pack):
        assert module._safe_entry(tmp_path, tmp_path.resolve(), rel) is None
        assert module._read_file_bytes_safe(tmp_path, tmp_path.resolve(), rel) is None


def test_safe_entry_only_checks_path_components(tmp_path, monkeypatch):
    path = tmp_path / "file"
    path.write_bytes(b"data")
    args = tmp_path, tmp_path.resolve(), path.name
    for module in (safe_io, context_pack):
        assert "final_path_fn" not in inspect.signature(module._safe_entry).parameters
        assert module._safe_entry(*args) == path
    assert safe_io._safe_entry(*args, is_link_fn=lambda p: p == path) is None
    with monkeypatch.context() as patch:
        patch.setattr(context_pack, "is_reparse_or_symlink", lambda p: p == path)
        assert context_pack._safe_entry(*args) is None


def test_arena_requires_single_link_and_bounded_read(tmp_path):
    path = tmp_path / "record"
    path.write_bytes(b"data")
    assert safe_io._arena_file(tmp_path, path, 4) == b"data"
    with pytest.raises(ValueError, match="arena_input_too_large"):
        safe_io._arena_file(tmp_path, path, 3)
    (tmp_path / "other").hardlink_to(path)
    assert context_pack._read_file_bytes_safe(tmp_path, tmp_path.resolve(), path.name) == b"data"
    for module in (safe_io, isolation, blind_review):
        with pytest.raises(ValueError, match="unsafe_arena_file"):
            module._arena_file(tmp_path, path, 4)


@pytest.mark.skipif(sys.platform == "win32", reason="requires POSIX dir_fd and O_NOFOLLOW")
def test_posix_descriptor_walk_refuses_links_and_fifo(tmp_path):
    folder = tmp_path / "dir"
    folder.mkdir()
    (folder / "file").write_bytes(b"data")
    (tmp_path / "alias").symlink_to(folder, target_is_directory=True)
    (folder / "alias").symlink_to(folder / "file")
    os.mkfifo(folder / "fifo")
    for rel in ("alias/file", "dir/alias", "dir/fifo", "dir/../dir/file"):
        assert context_pack._read_file_bytes_safe(tmp_path, tmp_path.resolve(), rel) is None
    with context_pack._open_file_fd_safe(tmp_path, tmp_path.resolve(), "dir/file") as fd:
        assert fd is not None and os.read(fd, 4) == b"data"
    with pytest.raises(OSError):
        os.fstat(fd)


@pytest.mark.skipif(sys.platform != "win32", reason="requires native Win32 file handles")
def test_native_win32_final_paths_and_local_hooks(tmp_path, monkeypatch):
    path = tmp_path / "record"
    path.write_bytes(b"{}")
    args = tmp_path, tmp_path.resolve(), path.name
    with path.open("rb") as stream:
        for module in (safe_io, context_pack, isolation):
            assert Path(module._win32_final_path_for_fd(stream.fileno())).samefile(path)
    with monkeypatch.context() as patch:
        patch.setattr(isolation, "_win32_final_path_for_fd", lambda fd: None)
        with pytest.raises(ValueError, match="unsafe_arena_file"):
            arena_delivery.read_workspace_record(tmp_path, path)
        assert context_pack._read_file_bytes_safe(*args) == b"{}"
    with monkeypatch.context() as patch:
        hook = Mock(return_value=None)
        patch.setattr(context_pack, "_safe_entry", hook)
        assert context_pack._read_file_bytes_safe(tmp_path, args[1], "./record") is None
        hook.assert_called_once_with(*args)
    with monkeypatch.context() as patch:
        patch.setattr(context_pack, "_win32_final_path_for_fd", lambda _: str(tmp_path.parent / "escape"))
        assert context_pack._read_file_bytes_safe(*args) is None
        assert arena_delivery.read_workspace_record(tmp_path, path) == {}


def test_windows_rechecks_link_and_file_identity(tmp_path, monkeypatch):
    path = tmp_path / "record"
    path.write_bytes(b"abc")
    other = tmp_path / "other"
    other.write_bytes(b"xyz")
    args = tmp_path, tmp_path.resolve(), path.name
    with monkeypatch.context() as patch:
        patch.setattr(sys, "platform", "win32")
        patch.setattr(context_pack, "_win32_final_path_for_fd", lambda _: str(path))
        patch.setattr(context_pack, "_safe_entry", lambda *args: path)
        patch.setattr(context_pack, "is_reparse_or_symlink", lambda p: p == path)
        assert context_pack._read_file_bytes_safe(*args) is None
        patch.setattr(context_pack, "is_reparse_or_symlink", lambda _: False)
        assert context_pack._read_file_bytes_safe(*args) == b"abc"
        patch.setattr(context_pack, "_safe_entry", lambda *args: other)
        assert context_pack._read_file_bytes_safe(*args) is None
