"""v0.18.1 storage, stable reads and incremental sync regressions."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import stat
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from oh_bros.paths import resolve_paths
from oh_bros.storage import code_index as index
from oh_bros.storage.evidence_state import s8_a_capability_status
from oh_bros.workspace import index_source as source
from oh_bros.workspace import perforce, safe_io


@pytest.fixture
def paths():
    return resolve_paths()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    monkeypatch.setattr(perforce, "detect_p4_workspace", lambda root: None)
    return root


def test_secret_concurrent_first_publication_and_whitespace(paths):
    start = Barrier(10)

    def publish(i):
        start.wait(timeout=10)
        name = str(i)
        index.publish_query_auth(paths, paths.runs_dir / name, run_id=name, project_root=Path.cwd(), tree_key="tree")

    with ThreadPoolExecutor(max_workers=10) as pool:
        list(pool.map(publish, range(10)))
    for i in range(10):
        name = str(i)
        assert index.verify_query_auth(paths, paths.runs_dir / name, run_id=name)["tree_key"] == "tree"
    key_path = index._host_query_secret_path(paths)
    assert len(key_path.read_bytes()) == 32
    for byte in b"\t\n\v\f\r ":
        key = bytes([byte]) + b"X" * 30 + bytes([byte])
        key_path.write_bytes(key)
        assert index._load_or_create_host_query_secret(paths, create=False) == key
    key_path.write_bytes(b"x" * 31)
    with pytest.raises(ValueError, match="corrupt_host_query_secret"):
        index._load_or_create_host_query_secret(paths)


def test_first_secret_keeps_whitespace_on_both_ends(paths):
    key = b"\n" + b"-" * 30 + b"\t"
    with patch.object(index.secrets, "token_bytes", side_effect=lambda n: key if n == 32 else b"x" * n):
        assert index._load_or_create_host_query_secret(paths) == key
    assert index._load_or_create_host_query_secret(paths, create=False) == key


def test_windows_lock_checks_size_and_fails_closed_on_contention(tmp_path):
    with index._try_writer_lock(tmp_path) as acquired:
        assert acquired
        with index._try_writer_lock(tmp_path) as other:
            assert not other

    win = SimpleNamespace(LK_NBLCK=1, LK_UNLCK=2, locking=Mock())
    fdopen = os.fdopen

    def no_read(fd, mode):
        stream = fdopen(fd, mode)
        stream.read = Mock(side_effect=AssertionError("must not read a potentially locked byte"))
        return stream

    with (
        patch.object(index, "sys", SimpleNamespace(platform="win32")),
        patch.dict(sys.modules, msvcrt=win),
        patch.object(os, "fdopen", side_effect=no_read),
        patch.object(os, "fstat", side_effect=OSError("locked")) as stat,
        index._try_writer_lock(tmp_path) as acquired,
    ):
        assert not acquired
        stat.assert_called_once()
        win.locking.assert_not_called()


def test_kimi_code_no_shell_exit():
    assert s8_a_capability_status(access="write", role="worker", adapter_kind="kimi-code") == (
        False, "s8_a_unavailable:kimi_no_shell_exit",
    )


@pytest.mark.parametrize("bad", [b"\0", b"\xff", b"\xf0\x90"])
def test_strict_rejects_bad_bytes_even_after_preview(repo, bad):
    target = repo / "a.py"
    target.write_bytes(b"valid" + bad)
    assert safe_io.read_file_stable_dual_digest(repo, repo, target.name) is not None
    assert safe_io.read_file_stable_dual_digest(repo, repo, target.name, strict_utf8_no_nul=True) is None
    target.write_bytes(b"x" * 131072 + bad)
    assert safe_io.read_file_stable_oversized_preview(repo, repo, target.name, max_preview_bytes=2) is None


def test_oversize_report_and_streamed_preview(repo):
    prefix = b"a\r\n" + b"x" * (65535 - 3)
    char = b"\xf0\x9f\x8c\x8d"
    raw = prefix + char + b"tail" * 150000
    (repo / "a.py").write_bytes(raw)
    assert safe_io.read_file_stable_dual_digest(repo, repo, "a.py") is None
    info = safe_io.read_file_stable_dual_digest(repo, repo, "a.py", report_oversized=True)
    assert info.oversized and info.size == len(raw) and not info.unstable_source
    assert info.raw_bytes == b"" and not info.raw_sha256 and not info.line_table.line_count
    for cut, expected in [(0, b""), (65535, prefix), (65536, prefix + char), (65538, prefix + char)]:
        result = safe_io.read_file_stable_oversized_preview(repo, repo, "a.py", max_preview_bytes=cut)
        assert result.oversized and result.size == len(raw)
        assert result.raw_bytes == expected and result.line_table.total_bytes == len(expected)
        assert result.raw_sha256 == hashlib.sha256(raw).hexdigest()
        assert result.rendered_sha256 == hashlib.sha256(expected.replace(b"\r\n", b"\n")).hexdigest()


def test_preview_retries_and_marks_persistent_drift(repo):
    path = repo / "a.py"
    path.write_bytes(b"abc")
    original = safe_io._stream_preview

    def grow(fd, limit):
        preview = original(fd, limit)
        with path.open("ab") as stream:
            stream.write(b"d")
        return preview

    with patch.object(safe_io, "_stream_preview", side_effect=grow) as read:
        result = safe_io.read_file_stable_oversized_preview(repo, repo, "a.py", max_preview_bytes=1)
        assert result.unstable_source and not result.raw_bytes and read.call_count == 3
    assert safe_io.read_file_stable_oversized_preview(repo, repo, "../a.py") is None


def test_parse_rename_copy_and_recreated_delete():
    present, deleted, dirty = source.parse_git_status_porcelain_z(
        b"C  dst.py\0src.py\0 R new.py\0old.py\0D  a.py\0?? a.py\0"
    )
    assert present == {"dst.py", "new.py", "a.py"}
    assert deleted == {"old.py"}
    assert dirty == present | deleted | {"src.py"}


def test_tree_binding_precedes_cursor_and_auth(paths, repo):
    with pytest.raises(ValueError, match="tree_key_required"):
        index.publish_query_auth(paths, paths.runs_dir / "run", run_id="run", project_root=repo, tree_key="  ")
    assert not index._host_query_secret_path(paths).exists()
    sync = source.sync_code_index(repo, paths=paths)
    result = index.query_sealed_snapshot(paths, repo, {"op": "index_stats"}, expected_tree_key="other", cursor_token="?")
    assert result == {
        "ok": False, "error": "code_index_tree_mismatch", "tree_key": sync.tree_key,
        "generation": sync.generation, "items": [],
    }
    with pytest.raises(ValueError, match="code_index_tree_mismatch"):
        with index.open_pinned_sealed_snapshot(paths, repo, expected_tree_key="other"):
            pytest.fail("unexpected snapshot")


def test_outline_limit_and_pinned_read_across_generations(paths, repo):
    names = [f"m{i}.py" for i in range(61)]
    for name in names:
        (repo / name).write_bytes(b"def f(): pass\n")
    first = source.sync_code_index(repo, paths=paths)
    query = {"op": "file_outline", "paths": names}
    with index.open_pinned_sealed_snapshot(paths, repo, expected_tree_key=first.tree_key) as pinned:
        conn, meta, snap = pinned
        assert len(index.query_pinned_connection(conn, meta, snap, paths, query)["items"]) == 61
        explicit = index.query_pinned_connection(*pinned, paths, {**query, "limit": 3})
        assert len(explicit["items"]) == 3 and explicit["has_more"]
        (repo / "extra.py").write_bytes(b"x = 1")
        second = source.sync_code_index(repo, paths=paths)
        assert second.generation == first.generation + 1
        assert index.query_pinned_connection(*pinned, paths, {"op": "index_stats"})["stats"]["files"] == 61
        with pytest.raises(sqlite3.OperationalError):
            conn.execute("DELETE FROM meta")
    with pytest.raises(sqlite3.ProgrammingError):
        conn.execute("SELECT 1")
    assert index.query_sealed_snapshot(paths, repo, {"op": "index_stats"})["stats"]["files"] == 62


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_sidecars_prevent_warm_noop_and_snapshot_reads(paths, repo, suffix):
    first = source.sync_code_index(repo, paths=paths)
    snap = Path(first.snapshot_path)
    assert index.is_valid_sealed_snapshot(snap, expected_tree_key=first.tree_key, expected_generation=1)
    assert not index.is_valid_sealed_snapshot(snap, expected_generation=2)
    assert not index.is_valid_sealed_snapshot(snap, expected_tree_key="other")
    Path(f"{snap}{suffix}").touch()
    assert not index.is_valid_sealed_snapshot(snap)
    assert index.find_latest_sealed_snapshot(paths, repo) is None
    with pytest.raises(ValueError):
        with index._open_sealed_immutable(snap):
            pytest.fail("opened a snapshot with a live sidecar")
    second = source.sync_code_index(repo, paths=paths)
    assert second.generation == first.generation + 1
    assert index.is_valid_sealed_snapshot(Path(second.snapshot_path), require_refs_json=True)


@pytest.mark.parametrize("error", [FileNotFoundError, sqlite3.OperationalError])
def test_concurrent_prune_retries_only_snapshot_open(paths, repo, error):
    first = source.sync_code_index(repo, paths=paths)
    second = source.sync_code_index(repo, paths=paths, force_full=True)
    original = index._open_sealed_immutable

    def raced(path):
        if path == Path(second.snapshot_path):
            raise error("pruned")
        return original(path)

    with patch.object(index, "_open_sealed_immutable", side_effect=raced) as opened:
        with pytest.raises(sqlite3.OperationalError, match="caller"):
            with index.open_pinned_sealed_snapshot(paths, repo) as pinned:
                assert pinned[1].generation == first.generation
                raise sqlite3.OperationalError("caller")
        assert opened.call_count == 2


def test_stale_writer_does_not_reset_or_publish(paths, repo):
    (repo / "a.py").write_bytes(b"x = 1")
    first = source.sync_code_index(repo, paths=paths)
    store = index.CodeIndexStore(paths, repo)
    committed, rejected = store.commit_generation(
        tree_key=first.tree_key, head_commit="", source_kind="local", upserts=[], tombstones=["a.py"],
        prev_dirty_paths=[], prev_overlay_paths=[], reset_tree=True, expected_base_generation=0,
    )
    assert not committed and rejected.generation == first.generation
    assert rejected.coverage == "partial" and not rejected.negative_result_authoritative
    assert store.read_meta() == first.meta
    assert set(store.existing_file_stamps(first.tree_key)) == {"a.py"}
    assert index.find_latest_sealed_snapshot(paths, repo) == Path(first.snapshot_path)


@pytest.mark.parametrize("legacy", ["absent", "null", "replace"])
def test_additive_backfill_and_reuse_without_parsing(paths, repo, legacy):
    content = b"import helper\n\ndef call(): return helper.invoke()\n"
    (repo / "a.py").write_bytes(content)
    first = source.sync_code_index(repo, paths=paths)
    store = index.CodeIndexStore(paths, repo)
    key = index.make_l1_key(hashlib.sha256(content).hexdigest(), "python")
    original = store.get_l1_blob(key)
    assert original.symbols and original.refs and original.raw_imports and original.skeleton_text
    assert original.decoding_policy == "utf-8-strict-lf"
    assert key != index.make_l1_key(original.raw_sha256, "python", decoding_policy="utf-8-replace-lf")
    with closing(sqlite3.connect(store.db_path)) as db:
        if legacy == "absent":
            db.execute("ALTER TABLE l1_blobs DROP COLUMN refs_json")
        elif legacy == "null":
            db.execute("UPDATE l1_blobs SET refs_json = NULL")
        else:
            db.execute("UPDATE l1_blobs SET decoding_policy = 'utf-8-replace-lf'")
        db.execute("DELETE FROM l2_refs")
        db.commit()
    assert store.get_l1_blob(key) is None
    assert store.legacy_or_missing_refs_paths(first.tree_key) == {"a.py"}
    if legacy == "absent":
        with closing(sqlite3.connect(store.db_path)) as db:
            assert "refs_json" not in {r[1] for r in db.execute("PRAGMA table_info(l1_blobs)")}
    rebuilt = source.sync_code_index(repo, paths=paths)
    assert rebuilt.indexed_files == 1 and rebuilt.generation == first.generation + 1
    assert source.sync_code_index(repo, paths=paths).generation == rebuilt.generation
    assert store.get_l1_blob(key) == original and not store.legacy_or_missing_refs_paths(first.tree_key)
    (repo / "a.py").rename(repo / "b.py")
    with patch.object(source, "extract_l1_blob", side_effect=AssertionError("unexpected parse")):
        moved = source.sync_code_index(repo, paths=paths)
        assert moved.reused_l1_blobs == 1
    refs = index.query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "invoke"})
    assert [r["rel_path"] for r in refs["items"]] == ["b.py"]
    with closing(sqlite3.connect(store.db_path)) as db:
        db.execute("UPDATE l1_blobs SET refs_json = 'invalid'")
        db.commit()
    assert store.get_l1_blob(key) is None


@pytest.mark.parametrize("kind", ["local", "p4"])
def test_scan_removes_oversized_and_missing_rows(paths, repo, kind, monkeypatch):
    if kind == "p4":
        p4 = perforce.P4WorkspaceInfo(is_p4=True, client_name="client", client_root=repo)
        monkeypatch.setattr(perforce, "detect_p4_workspace", lambda root: p4)
        monkeypatch.setattr(perforce, "list_p4_opened", lambda root: ([], True))
    for name in ("big.py", "gone.py", "binary.py"):
        (repo / name).write_bytes(b"x = 1")
    first = source.sync_code_index(repo, paths=paths)
    assert first.indexed_files == 3 and first.source_kind == kind
    (repo / "big.py").write_bytes(b"_" * (512 * 1024 + 1))
    (repo / "gone.py").unlink()
    (repo / "binary.py").write_bytes(b"\x00\xff")
    second = source.sync_code_index(repo, paths=paths)
    assert second.coverage == "partial" and not second.negative_result_authoritative
    assert second.tombstoned_files == 3
    assert not index.query_sealed_snapshot(paths, repo, {"op": "search_files"})["items"]


@pytest.fixture
def git_view(repo, monkeypatch):
    """Control Git responses independently of disk edits to reproduce mid-sync races."""
    content = b"def original(): pass\n"
    (repo / "a.py").write_bytes(content)
    oid = hashlib.sha1(b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest().encode()
    view = SimpleNamespace(
        head=b"a" * 40, tree=b"100644 blob " + oid + b"\ta.py\0", status=b"", failures=set(), calls=[],
    )

    def readonly(root, args, **kwargs):
        view.calls.append(args)
        responses = {"rev-parse": view.head, "ls-tree": view.tree, "status": view.status, "diff-files": b""}
        return subprocess.CompletedProcess(args, int(args[0] in view.failures), responses[args[0]])

    monkeypatch.setattr(source, "_run_git_readonly", readonly)
    return view


@pytest.fixture(params=["local", "git"])
def indexed_file(request, paths, repo):
    content = b"def caller(): return invoke()\n"
    if request.param == "git":
        view = request.getfixturevalue("git_view")
        view.tree = f"100644 blob {source._git_blob_oid(content)}\ta.py\0".encode()
    (repo / "a.py").write_bytes(content)
    initial = source.sync_code_index(repo, paths=paths)
    assert initial.ok and initial.source_kind == request.param and initial.generation == 1
    return index.CodeIndexStore(paths, repo), initial


def _db_image(store):
    return store.db_path.read_bytes(), store.db_path.stat().st_mtime_ns


def _assert_sync_aborts(store, initial, *, meta_error):
    before = _db_image(store)
    with (
        patch.object(index.CodeIndexStore, "commit_generation", side_effect=AssertionError("unexpected write")),
        patch.object(index.CodeIndexStore, "get_l1_blob", side_effect=AssertionError("unexpected reuse")),
    ):
        result = source.sync_code_index(store.project_root, paths=store.paths)
    assert result == source.IndexSyncResult(
        ok=False, committed=False, source_kind="" if meta_error else initial.source_kind,
        tree_key="" if meta_error else initial.tree_key, generation=0, coverage="partial",
        negative_result_authoritative=False,
    )
    assert _db_image(store) == before


@pytest.mark.parametrize("method", ["read_meta", "existing_file_stamps", "legacy_or_missing_refs_paths"])
@pytest.mark.parametrize("error", [sqlite3.OperationalError, OSError, FileNotFoundError])
def test_index_read_failure_never_becomes_cold_or_warm_success(indexed_file, method, error, monkeypatch):
    store, initial = indexed_file
    original = getattr(index.CodeIndexStore, method)

    def broken(self, *args, **kwargs):
        with patch.object(sqlite3, "connect", side_effect=error("read failed")):
            return original(self, *args, **kwargs)

    monkeypatch.setattr(index.CodeIndexStore, method, broken)
    args = () if method == "read_meta" else (initial.tree_key,)
    kwargs = {} if method == "legacy_or_missing_refs_paths" else {"strict": True}
    with pytest.raises(index.IndexReadError, match="read failed"):
        getattr(store, method)(*args, **kwargs)
    if kwargs:
        assert getattr(store, method)(*args) == (index.IndexGenerationMeta() if not args else {})
    _assert_sync_aborts(store, initial, meta_error=not args)


@pytest.mark.parametrize("key,value", [
    ("prev_dirty_paths_json", "{"), ("prev_overlay_paths_json", "[1]"), ("prev_dirty_paths_json", "{}"),
    ("generation", "-1"), ("generation", "bad"), ("coverage", "unknown"), ("source_coverage", "unknown"),
    ("mtime_ns", "bad"), ("file_size", "bad"),
])
def test_invalid_sync_metadata_or_stamps_abort(indexed_file, key, value):
    store, initial = indexed_file
    stamp = key in ("mtime_ns", "file_size")
    with closing(sqlite3.connect(store.db_path)) as db:
        if stamp:
            db.execute(f"UPDATE l2_files SET {key} = ?", (value,))
        else:
            db.execute("UPDATE meta SET value = ? WHERE key = ?", (value, key))
        db.commit()
    with pytest.raises(index.IndexReadError):
        if stamp:
            store.existing_file_stamps(initial.tree_key, strict=True)
        else:
            store.read_meta(strict=True)
    if stamp:
        assert store.existing_file_stamps(initial.tree_key) == {}
    _assert_sync_aborts(store, initial, meta_error=not stamp)


@pytest.mark.parametrize("fault", ["symlink", "reparse", "directory", "denied", "missing"])
def test_writer_rechecks_database_inside_lock(indexed_file, fault, monkeypatch):
    store, initial = indexed_file
    real_lock, real_lstat = index._try_writer_lock, os.lstat

    def changed(path, *args, **kwargs):
        if path != store.db_path:
            return real_lstat(path, *args, **kwargs)
        if fault == "missing":
            raise FileNotFoundError
        if fault == "denied":
            raise PermissionError
        mode = {"symlink": stat.S_IFLNK, "directory": stat.S_IFDIR, "reparse": stat.S_IFREG}[fault]
        return SimpleNamespace(st_mode=mode, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT if fault == "reparse" else 0)

    @contextmanager
    def race(directory):
        with real_lock(directory) as acquired, patch.object(os, "lstat", changed):
            assert acquired
            if fault != "missing":
                with pytest.raises(index.IndexReadError):
                    store.read_meta(strict=True)
            yield acquired

    monkeypatch.setattr(index, "_try_writer_lock", race)
    with patch.object(store, "_connect_rw", side_effect=AssertionError("unsafe open")):
        committed, result = store.commit_generation(
            tree_key=initial.tree_key, head_commit="", source_kind=initial.source_kind,
            upserts=[], tombstones=[], prev_dirty_paths=[], prev_overlay_paths=[],
            expected_base_generation=initial.generation,
        )
    assert not committed and result.coverage == "partial" and not result.negative_result_authoritative
    assert store.read_meta(strict=True) == initial.meta


@pytest.mark.parametrize("raw", [
    "invalid", "{}", "[false]", '[["f", 9223372036854775808, "call"]]', None,
    '[["", 1, "call"]]', '[["f", true, "call"]]', '[["f", 0, "call"]]', '[["f", 1, ""]]',
])
def test_corrupt_refs_heal_at_fixed_stamps_then_warm_noop(indexed_file, raw):
    store, initial = indexed_file
    stamps = store.existing_file_stamps(initial.tree_key, strict=True)
    key = stamps["a.py"][3]
    with closing(sqlite3.connect(store.db_path)) as db:
        db.execute("UPDATE l1_blobs SET refs_json = ?", (raw,))
        db.execute("DELETE FROM l2_refs")
        db.commit()
    before = _db_image(store)
    with patch.object(sqlite3, "connect", wraps=sqlite3.connect) as connect:
        assert store.read_meta(strict=True) == initial.meta
        assert store.existing_file_stamps(initial.tree_key, strict=True) == stamps
        assert store.get_l1_blob(key) is None
        assert store.legacy_or_missing_refs_paths(initial.tree_key) == {"a.py"}
        assert all(c.args[0].endswith("?mode=ro") and c.kwargs["uri"] for c in connect.call_args_list)
    assert _db_image(store) == before
    fixed = source.sync_code_index(store.project_root, paths=store.paths)
    assert fixed.ok and fixed.committed and fixed.generation == initial.generation + 1
    assert fixed.indexed_files == 1 and fixed.reused_l1_blobs == 0 and fixed.coverage == "complete"
    assert store.existing_file_stamps(initial.tree_key, strict=True) == stamps
    refs = index.query_sealed_snapshot(store.paths, store.project_root, {"op": "find_references", "symbol": "invoke"})
    assert [item["rel_path"] for item in refs["items"]] == ["a.py"]
    assert not store.legacy_or_missing_refs_paths(initial.tree_key)
    with patch.object(index.CodeIndexStore, "commit_generation", side_effect=AssertionError("warm write")):
        warm = source.sync_code_index(store.project_root, paths=store.paths)
    assert warm.ok and warm.generation == fixed.generation and warm.indexed_files == 0


def test_refs_validation_bounds_and_overflow_on_reset(indexed_file):
    assert index._is_valid_refs_json("[]") and index._is_valid_refs_json('[["f",9223372036854775807,"call"]]')
    assert not index._is_valid_refs_json(b"[]") and not index._is_valid_refs_json("[" * 2000 + "]" * 2000)
    store, initial = indexed_file
    with closing(sqlite3.connect(store.db_path)) as db:
        db.execute("UPDATE l1_blobs SET refs_json = ?", ('[["f",9223372036854775808,"call"]]',))
        db.commit()
    fixed = source.sync_code_index(store.project_root, paths=store.paths, force_full=True)
    assert fixed.ok and fixed.generation == initial.generation + 1 and fixed.reused_l1_blobs == 0
    with patch.object(index.CodeIndexStore, "_connect_rw", side_effect=OverflowError):
        failed = source.sync_code_index(store.project_root, paths=store.paths, force_full=True)
    assert not failed.committed and failed.coverage == "partial" and not failed.negative_result_authoritative
    assert store.read_meta(strict=True) == fixed.meta


def test_newly_ignored_host_file_is_tombstoned(paths, repo, git_view):
    private = repo / "host.py"
    private.write_bytes(b"def private(): pass\n")
    git_view.status = b"?? host.py\0"
    assert source.sync_code_index(repo, paths=paths).indexed_files == 2
    git_view.status = b""
    clean = source.sync_code_index(repo, paths=paths)
    assert clean.tombstoned_files == 1 and private.is_file()
    assert set(index.CodeIndexStore(paths, repo).existing_file_stamps(clean.tree_key)) == {"a.py"}


def test_git_backfills_legacy_blob_and_replaces_old_snapshot(paths, repo, git_view):
    first = source.sync_code_index(repo, paths=paths)
    store = index.CodeIndexStore(paths, repo)
    snap = Path(first.snapshot_path)
    for path in (store.db_path, snap):
        with closing(sqlite3.connect(path)) as db:
            db.execute("ALTER TABLE l1_blobs DROP COLUMN refs_json")
            db.execute("UPDATE l1_blobs SET decoding_policy = 'utf-8-replace-lf'")
            db.commit()
    assert index.is_valid_sealed_snapshot(snap) and not index.is_valid_sealed_snapshot(snap, require_refs_json=True)
    rebuilt = source.sync_code_index(repo, paths=paths)
    assert rebuilt.indexed_files == 1 and rebuilt.reused_l1_blobs == 0
    assert index.is_valid_sealed_snapshot(Path(rebuilt.snapshot_path), require_refs_json=True)
    assert source.sync_code_index(repo, paths=paths).generation == rebuilt.generation


def test_unchanged_dirty_no_churn_and_same_mtime_rehash(paths, repo, git_view):
    target = repo / "a.py"
    target.write_bytes(b"def before(): pass\n")
    git_view.status = b" M a.py\0 D missing.py\0"
    dirty = source.sync_code_index(repo, paths=paths)
    git_view.calls.clear()
    warm = source.sync_code_index(repo, paths=paths)
    assert warm.generation == dirty.generation and not warm.indexed_files and not warm.tombstoned_files
    assert git_view.calls == [["rev-parse", "--verify", "HEAD"], ["status", "--porcelain=v1", "-z", "-uall"]]
    st = target.stat()
    target.write_bytes(b"def edited(): pass\n")
    os.utime(target, ns=(st.st_atime_ns, st.st_mtime_ns))
    edited = source.sync_code_index(repo, paths=paths)
    assert edited.generation == dirty.generation + 1
    assert index.query_sealed_snapshot(paths, repo, {"op": "find_symbol"})["items"][0]["name"] == "edited"


def test_status_failure_preserves_dirty_and_partial_forces_rescan(paths, repo, git_view):
    git_view.status = b" M a.py\0"
    assert source.sync_code_index(repo, paths=paths).meta.prev_dirty_paths == ["a.py"]
    git_view.failures.add("status")
    failed = source.sync_code_index(repo, paths=paths)
    assert failed.coverage == "partial" and failed.meta.prev_dirty_paths == ["a.py"]
    git_view.failures.clear()
    git_view.calls.clear()
    recovered = source.sync_code_index(repo, paths=paths)
    assert recovered.coverage == "complete" and recovered.indexed_files == 1
    assert any(cmd[0] == "ls-tree" for cmd in git_view.calls)


def test_failed_tree_scan_recovers_from_partial_and_reseals(paths, repo, git_view):
    git_view.failures.add("ls-tree")
    failed = source.sync_code_index(repo, paths=paths)
    assert failed.coverage == "partial" and not failed.negative_result_authoritative
    git_view.failures.clear()
    recovered = source.sync_code_index(repo, paths=paths)
    assert recovered.coverage == "complete" and recovered.indexed_files == 1
    Path(f"{recovered.snapshot_path}-journal").touch()
    assert source.sync_code_index(repo, paths=paths).generation == recovered.generation + 1
    (repo / "a.py").write_bytes(b"#" * (512 * 1024 + 1))
    git_view.status = b" M a.py\0"
    big = source.sync_code_index(repo, paths=paths)
    assert big.coverage == "partial" and not big.negative_result_authoritative and big.tombstoned_files == 1
    with patch.object(source, "_run_git_readonly", side_effect=subprocess.TimeoutExpired("ls-tree", 1)):
        assert source._collect_git_tracked_paths(repo, "head") == ({}, False)


@pytest.mark.parametrize("dirty,persistent", [(False, False), (True, False), (True, True)])
def test_edit_after_extraction_retries_once(paths, repo, git_view, dirty, persistent):
    target = repo / "a.py"
    if dirty:
        git_view.status = b" M a.py\0"
        target.write_bytes(b"def dirty(): pass\n")
    original = source._extract_candidates
    edits = iter([b"def changed_once(): pass\n", b"def twice(): pass\n"] if persistent else [b"def changed_once(): pass\n"])

    def edit_after_read(*args, **kwargs):
        result = original(*args, **kwargs)
        data = next(edits, None)
        if data:
            target.write_bytes(data)
            git_view.status = b" M a.py\0"
        return result

    with patch.object(source, "_extract_candidates", side_effect=edit_after_read) as extract:
        sync = source.sync_code_index(repo, paths=paths)
        assert extract.call_count == 2 and sync.generation == 1
    assert sync.meta.prev_dirty_paths == ["a.py"]
    assert sync.negative_result_authoritative is not persistent
    assert sync.coverage == ("partial" if persistent else "complete")
    assert index.query_sealed_snapshot(paths, repo, {"op": "find_symbol"})["items"][0]["name"] == "changed_once"


def test_clean_oid_drift_without_status_change(paths, repo, git_view):
    (repo / "a.py").write_bytes(b"def different(): pass\n")
    git_view.failures.add("diff-files")
    result = source.sync_code_index(repo, paths=paths)
    assert result.coverage == "partial" and not result.negative_result_authoritative
    assert result.meta.prev_dirty_paths == ["a.py"]
    assert git_view.calls.count(["diff-files", "--quiet", "--", "a.py"]) == 2


def test_git_crlf_and_ident_filters_are_clean(paths, repo):
    # Use a real staged tree as the clean baseline so Git applies its own attributes and filters.
    def git(*args):
        return subprocess.run(["git", *args], cwd=repo, env=source._git_clean_env(), capture_output=True, check=True).stdout

    git("init")
    (repo / ".gitattributes").write_bytes(b"*.py text eol=crlf\nid.py ident\n")
    (repo / "a.py").write_bytes(b"def normal(): pass\r\n")
    (repo / "id.py").write_bytes(b"# $Id: " + b"a" * 40 + b" $\r\n")
    git("add", ".")
    tree = git("write-tree").strip().decode("ascii")
    with (
        patch.object(source, "_git_head_commit", return_value=(tree, False)),
        patch.object(source, "_git_status", return_value=(set(), set(), set())),
        patch.object(source, "_run_git_readonly", wraps=source._run_git_readonly) as run,
    ):
        result = source.sync_code_index(repo, paths=paths)
    assert result.coverage == "complete" and result.indexed_files == 2
    assert [c.args[1] for c in run.call_args_list if c.args[1][0] == "diff-files"] == [
        ["diff-files", "--quiet", "--", "id.py"]
    ]


@pytest.mark.parametrize("path,content,state", [
    ("b.py", b"if :\nrecoverable()\n", "fallback"),
    ("b.py", b"if :\n" + b"invoke()\n" * 8193, "fallback_overflow"),
    ("b.py", b"invoke()\n" * 8193, "overflow"),
    ("b.js", b"invoke()\n" * 8193, "overflow"),
])
def test_git_partial_extraction_warm_reuse_and_last_file_recovery(paths, repo, git_view, path, content, state):
    target = repo / path
    target.write_bytes(content)
    git_view.tree += f"100644 blob {source._git_blob_oid(content)}\t{path}\0".encode()
    first = source.sync_code_index(repo, paths=paths)
    assert first.ok and first.committed and first.indexed_files == 2
    assert first.source_coverage == first.meta.source_coverage == "complete"
    assert first.coverage == first.meta.coverage == "partial" and not first.negative_result_authoritative
    assert first.parser_version == first.meta.parser_version == "v2"
    assert first.schema_version == first.meta.schema_version == 2
    store = index.CodeIndexStore(paths, repo)
    key = store.existing_file_stamps(first.tree_key)[path][3]
    blob = store.get_l1_blob(key)
    assert blob.refs_state == state and not store.legacy_or_missing_refs_paths(first.tree_key)
    assert len(blob.refs) == (1 if state == "fallback" else 8192)
    stats = index.query_sealed_snapshot(paths, repo, {"op": "index_stats"})
    assert stats["stats"]["incomplete_files"] == 1
    outline = index.query_sealed_snapshot(paths, repo, {"op": "file_outline", "path": path})
    item, = outline["items"]
    assert item["refs_state"] == state and item["coverage"] == "partial"
    missing = index.query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "absent"})
    assert missing["items"] == []
    for response in (stats, outline, missing):
        assert response["ok"] and response["source_coverage"] == "complete"
        assert response["parser_version"] == "v2" and response["schema_version"] == 2
        assert response["coverage"] == "partial" and not response["negative_result_authoritative"]

    git_view.calls.clear()
    with patch.object(source, "extract_l1_blob", side_effect=AssertionError("unexpected parse")):
        warm = source.sync_code_index(repo, paths=paths)
        assert warm.generation == first.generation and warm.indexed_files == 0
        assert warm.coverage == "partial" and not warm.negative_result_authoritative
        assert warm.source_coverage == "complete" and not any(cmd[0] == "ls-tree" for cmd in git_view.calls)
        reset = source.sync_code_index(repo, paths=paths, force_full=True)
        assert reset.reused_l1_blobs == 2 and reset.coverage == "partial"
        assert not reset.negative_result_authoritative

    # An unrelated incremental edit must account for the untouched incomplete row.
    (repo / "a.py").write_bytes(b"other()\n")
    git_view.status = b" M a.py\0"
    edited = source.sync_code_index(repo, paths=paths)
    assert edited.indexed_files == 1 and edited.coverage == "partial"
    assert not edited.negative_result_authoritative and edited.source_coverage == "complete"
    if state.startswith("fallback"):
        target.write_bytes(b"repaired()\n")
        git_view.status += f" M {path}\0".encode()
    else:
        target.unlink()
        git_view.status += f" D {path}\0".encode()
    recovered = source.sync_code_index(repo, paths=paths)
    assert recovered.generation == edited.generation + 1
    assert recovered.coverage == "complete" and recovered.negative_result_authoritative
    stats = index.query_sealed_snapshot(paths, repo, {"op": "index_stats"})
    assert stats["stats"]["incomplete_files"] == 0 and stats["negative_result_authoritative"]


def test_local_exact_budget_overflow_warm_noop_and_repair(paths, repo):
    target = repo / "calls.js"
    text = b"invoke()\n" * 8191 + b"last(); last(); print();\n"
    target.write_bytes(text)
    exact = source.sync_code_index(repo, paths=paths)
    assert exact.coverage == "complete" and exact.negative_result_authoritative
    refs = index.query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "last"})
    assert [r["line"] for r in refs["items"]] == [8192]
    target.write_bytes(text + b"missing();\n")
    overflow = source.sync_code_index(repo, paths=paths)
    assert overflow.coverage == "partial" and overflow.source_coverage == "complete"
    warm = source.sync_code_index(repo, paths=paths)
    assert warm.generation == overflow.generation and warm.meta == overflow.meta
    assert warm.coverage == "partial" and not warm.negative_result_authoritative
    target.write_bytes(text)
    fixed = source.sync_code_index(repo, paths=paths)
    assert fixed.reused_l1_blobs == 1 and fixed.coverage == "complete" and fixed.negative_result_authoritative


def test_stop_name_only_disables_authority_for_its_reference_query(paths, repo):
    (repo / "a.py").write_bytes(b"print(len([]))\n")
    assert source.sync_code_index(repo, paths=paths).negative_result_authoritative
    assert index.STOP_REF_NAMES is source._STOP_REF_NAMES
    result = index.query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": " len "})
    assert result["ok"] and result["coverage"] == "complete" and not result["negative_result_authoritative"]
    with index.open_pinned_sealed_snapshot(paths, repo) as pinned:
        for op, name, expected in [
            ("find_references", "print", False), ("find_references", "other", True), ("find_symbol", "len", True),
        ]:
            page = index.query_pinned_connection(*pinned, paths, {"op": op, "name": name})
            assert page["ok"] and page["items"] == [] and page["negative_result_authoritative"] is expected


@pytest.mark.parametrize("failure", ["unreadable", "oversized", "rejected"])
def test_acquisition_failures_force_git_rescan(paths, repo, git_view, failure):
    target = repo / "a.py"
    original = target.read_bytes()
    if failure == "oversized":
        target.write_bytes(b"x" * (safe_io._MAX_FILE_BYTES + 1))
    elif failure == "rejected":
        target.write_bytes(b"\xff")
    with patch.object(source, "read_file_stable_dual_digest", wraps=source.read_file_stable_dual_digest) as read:
        if failure == "unreadable":
            read.side_effect = PermissionError
        skipped = source.sync_code_index(repo, paths=paths)
    assert skipped.committed and skipped.coverage == skipped.source_coverage == "partial"
    assert not skipped.negative_result_authoritative and skipped.indexed_files == 0
    target.write_bytes(original)
    git_view.calls.clear()
    recovered = source.sync_code_index(repo, paths=paths)
    assert recovered.coverage == recovered.source_coverage == "complete" and recovered.negative_result_authoritative
    assert any(cmd[0] == "ls-tree" for cmd in git_view.calls)


def test_v1_seal_is_structural_only_and_upgrade_rebuilds_active_tree(indexed_file):
    store, first = indexed_file
    paths, repo, snap = store.paths, store.project_root, Path(first.snapshot_path)
    stamps = store.existing_file_stamps(first.tree_key)
    raw_sha, current_key = stamps["a.py"][2:]
    legacy_key = index.make_l1_key(raw_sha, "python", parser_version="v1")
    assert current_key != legacy_key and index.RESOLVER_VERSION == "v1"
    for database in (store.db_path, snap):
        with closing(sqlite3.connect(database)) as db:
            db.execute("UPDATE meta SET value = '1' WHERE key = 'schema_version'")
            db.execute("DELETE FROM meta WHERE key IN ('parser_version','source_coverage')")
            db.execute("ALTER TABLE l1_blobs DROP COLUMN refs_state")
            db.execute("UPDATE l1_blobs SET parser_version = 'v1', l1_key = ?, refs_json = '[]'", (legacy_key,))
            db.execute("UPDATE l2_files SET l1_key = ?", (legacy_key,))
            db.execute("UPDATE l2_symbols SET l1_key = ?", (legacy_key,))
            db.execute("DELETE FROM l2_refs")
            db.commit()

    before = _db_image(store)
    legacy = store.read_meta(strict=True)
    assert legacy.schema_version == 1 and not legacy.is_current and not legacy.negative_result_authoritative
    assert store.get_l1_blob(legacy_key) is None
    assert store.legacy_or_missing_refs_paths(first.tree_key) == {"a.py"}
    assert index.is_valid_sealed_snapshot(snap) and not index.is_valid_sealed_snapshot(snap, require_refs_json=True)
    assert not source._snapshot_matches(legacy) and not source._snapshot_matches(first.meta)
    assert index.find_latest_sealed_snapshot(paths, repo) is None
    query = {"op": "find_references", "symbol": "invoke"}
    unavailable = {
        "ok": False, "error": "code_index_unavailable", "items": [], "coverage": "partial",
        "negative_result_authoritative": False,
    }
    assert index.query_sealed_snapshot(paths, repo, query) == unavailable
    with index._open_sealed_immutable(snap) as conn:
        for meta in (legacy, first.meta):
            assert index.query_pinned_connection(conn, meta, snap, paths, query) == unavailable
    assert _db_image(store) == before

    with patch.object(index.CodeIndexStore, "existing_file_stamps", side_effect=AssertionError("stamp shortcut")):
        rebuilt = source.sync_code_index(repo, paths=paths)
    assert rebuilt.generation == first.generation + 1 and rebuilt.indexed_files == 1 and rebuilt.reused_l1_blobs == 0
    assert rebuilt.tree_key == first.tree_key and rebuilt.meta.head_commit == first.meta.head_commit
    assert rebuilt.meta == store.read_meta(strict=True) and rebuilt.meta.is_current
    assert store.existing_file_stamps(first.tree_key) == stamps
    assert [r["rel_path"] for r in index.query_sealed_snapshot(paths, repo, query)["items"]] == ["a.py"]
    with closing(sqlite3.connect(store.db_path)) as db:
        rows = dict(db.execute("SELECT l1_key, refs_state FROM l1_blobs"))
        assert rows == {legacy_key: None, current_key: "complete"}
        meta = dict(db.execute("SELECT key, value FROM meta"))
        assert meta["schema_version"] == "2" and meta["parser_version"] == "v2"
        assert meta["coverage"] == meta["source_coverage"] == "complete"
        assert meta["negative_result_authoritative"] == "1"
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE l1_blobs SET refs_state = 'invalid'")
    assert source.sync_code_index(repo, paths=paths).generation == rebuilt.generation


@pytest.mark.parametrize("kind", ["git", "local", "p4"])
def test_missing_parser_metadata_reconstructs_l2_before_stamp_checks(paths, repo, kind, monkeypatch, request):
    if kind == "git":
        request.getfixturevalue("git_view")
    if kind == "p4":
        p4 = perforce.P4WorkspaceInfo(is_p4=True, client_name="client", client_root=repo)
        monkeypatch.setattr(perforce, "detect_p4_workspace", lambda root: p4)
        monkeypatch.setattr(perforce, "list_p4_opened", lambda root: ([], True))
    (repo / "a.py").write_bytes(b"invoke()\n")
    first = source.sync_code_index(repo, paths=paths)
    assert first.source_kind == kind
    store = index.CodeIndexStore(paths, repo)
    with closing(sqlite3.connect(store.db_path)) as db:
        db.execute("DELETE FROM meta WHERE key='parser_version'")
        db.execute("DELETE FROM l2_refs")
        db.commit()
    rebuilt = source.sync_code_index(repo, paths=paths)
    assert rebuilt.generation == first.generation + 1 and rebuilt.indexed_files == 1
    assert rebuilt.meta.is_current and rebuilt.negative_result_authoritative
    refs = index.query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "invoke"})
    assert [r["rel_path"] for r in refs["items"]] == ["a.py"]


def test_future_schema_rejected_before_wal_or_ddl(indexed_file):
    store, first = indexed_file
    with closing(sqlite3.connect(store.db_path)) as db:
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("ALTER TABLE l1_blobs DROP COLUMN refs_state")
        db.execute("UPDATE meta SET value='3' WHERE key='schema_version'")
        db.commit()
    _assert_sync_aborts(store, first, meta_error=True)
    before = _db_image(store)
    committed, meta = store.commit_generation(
        tree_key=first.tree_key, head_commit="", source_kind=first.source_kind, upserts=[], tombstones=[],
        prev_dirty_paths=[], prev_overlay_paths=[], reset_tree=True, expected_base_generation=first.generation,
    )
    assert not committed and not meta.negative_result_authoritative
    assert _db_image(store) == before
    assert index.find_latest_sealed_snapshot(store.paths, store.project_root) == Path(first.snapshot_path)


@pytest.mark.parametrize("fault", ["absent", "null", "invalid", "parser", "key", "l2", "l1"])
def test_invalid_ref_metadata_heals_without_stamp_changes(paths, repo, git_view, fault):
    first = source.sync_code_index(repo, paths=paths)
    store = index.CodeIndexStore(paths, repo)
    key = store.existing_file_stamps(first.tree_key)["a.py"][3]
    with closing(sqlite3.connect(store.db_path)) as db:
        if fault == "invalid":
            db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute({
            "absent": "ALTER TABLE l1_blobs DROP COLUMN refs_state",
            "null": "UPDATE l1_blobs SET refs_state=NULL",
            "invalid": "UPDATE l1_blobs SET refs_state='unknown'",
            "parser": "UPDATE l1_blobs SET parser_version='v1'",
            "key": "UPDATE l1_blobs SET language='javascript'",
            "l2": "UPDATE l2_files SET coverage='partial'",
            "l1": "UPDATE l1_blobs SET refs_state='fallback'",
        }[fault])
        db.commit()
    before = _db_image(store)
    if fault not in ("l1", "l2"):
        assert store.get_l1_blob(key) is None
    assert store.legacy_or_missing_refs_paths(first.tree_key) == {"a.py"}
    assert _db_image(store) == before
    fixed = source.sync_code_index(repo, paths=paths)
    assert fixed.generation == first.generation + 1 and fixed.indexed_files == 1 and fixed.negative_result_authoritative
    assert store.get_l1_blob(key).refs_state == "complete" and not store.legacy_or_missing_refs_paths(first.tree_key)


@pytest.mark.parametrize("change", [
    "UPDATE meta SET value='1' WHERE key='schema_version'",
    "UPDATE meta SET value='v1' WHERE key='parser_version'",
    "DELETE FROM meta WHERE key='source_coverage'",
    "ALTER TABLE l1_blobs DROP COLUMN refs_state",
    "ALTER TABLE l1_blobs DROP COLUMN refs_json",
    "ALTER TABLE l2_files DROP COLUMN coverage",
    "ALTER TABLE l2_symbols DROP COLUMN signature",
    "ALTER TABLE l2_refs RENAME COLUMN ref_kind TO legacy_kind",
])
def test_incompatible_seal_alone_prevents_warm_noop_and_queries(paths, repo, git_view, change):
    first = source.sync_code_index(repo, paths=paths)
    snap = Path(first.snapshot_path)
    with closing(sqlite3.connect(snap)) as db:
        db.execute(change)
        db.commit()
    assert index.is_valid_sealed_snapshot(snap) and not source._snapshot_matches(first.meta)
    result = index.query_sealed_snapshot(paths, repo, {"op": "index_stats"})
    assert result["error"] == "code_index_unavailable" and not result["negative_result_authoritative"]
    resealed = source.sync_code_index(repo, paths=paths)
    assert resealed.generation == first.generation + 1 and source._snapshot_matches(resealed.meta)


def test_warm_noop_preserves_explicitly_withheld_authority(indexed_file):
    store, first = indexed_file
    committed, meta = store.commit_generation(
        tree_key=first.tree_key, head_commit=first.meta.head_commit, source_kind=first.source_kind,
        upserts=[], tombstones=[], prev_dirty_paths=[], prev_overlay_paths=[],
        source_coverage="complete", negative_result_authoritative=False, expected_base_generation=first.generation,
    )
    assert committed and meta.coverage == "complete" and not meta.negative_result_authoritative
    warm = source.sync_code_index(store.project_root, paths=store.paths)
    assert warm.meta == meta and warm.coverage == "complete" and not warm.negative_result_authoritative
    query = {"op": "find_references", "symbol": "absent"}
    result = index.query_sealed_snapshot(store.paths, store.project_root, query)
    assert result["ok"] and not result["items"] and not result["negative_result_authoritative"]
