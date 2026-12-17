"""Wave 1 M2: scoped replay snapshot selection, strict descriptor copy, and manifest verification."""

from __future__ import annotations

import errno
import hashlib
import os
import shutil
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from oh_bros.workspace import context_pack, isolation
from oh_bros.workspace.isolation import (
    WorkspaceSnapshotError,
    copy_tree_without_links,
    preflight_snapshot_budget,
)


def test_include_paths_prunes_sibling_dirs_before_scandir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    proj = tmp_path / "proj"
    (proj / "src").mkdir(parents=True)
    (proj / "Assets" / "deep").mkdir(parents=True)
    (proj / "src" / "main.py").write_bytes(b"print('hi')\n")
    (proj / "src" / "data.py").write_bytes(b"data = 1\n")
    (proj / "Assets" / "deep" / "huge.bin").write_bytes(b"x" * 10_000)
    (proj / "keep.txt").write_bytes(b"keep\n")
    dest = tmp_path / "dest"
    dest.mkdir()

    seen: list[Path] = []
    real_scandir = os.scandir

    def spy(path: object = ".") -> object:
        seen.append(Path(os.fspath(path)))
        return real_scandir(path)

    monkeypatch.setattr(isolation.os, "scandir", spy)

    files_n, bytes_n = preflight_snapshot_budget(
        proj, dest, include_paths=["src/**"], max_bytes=100, max_files=10, min_free_bytes=0
    )
    assert (files_n, bytes_n) == (2, len(b"print('hi')\n") + len(b"data = 1\n"))
    assert seen
    assert all("Assets" not in p.parts for p in seen)

    seen.clear()
    out = tmp_path / "copied"
    copy_tree_without_links(
        proj, out, include_paths=["src/**"], max_bytes=100, max_files=10, strict_fd=True
    )
    assert (out / "src" / "main.py").read_bytes() == b"print('hi')\n"
    assert (out / "src" / "data.py").exists()
    assert not (out / "Assets").exists()
    assert not (out / "keep.txt").exists()
    assert seen
    assert all("Assets" not in p.parts for p in seen)

    # A literal include also prunes unmatched sibling directories before scandir.
    seen.clear()
    files_n, bytes_n = preflight_snapshot_budget(
        proj, dest, include_paths=["src/main.py"], max_bytes=100, max_files=10, min_free_bytes=0
    )
    assert (files_n, bytes_n) == (1, len(b"print('hi')\n"))
    assert seen
    assert all("Assets" not in p.parts for p in seen)


def test_bounded_include_paths_zero_match_literal_missing_and_excluded(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    (proj / "secrets").mkdir(parents=True)
    (proj / "keep.txt").write_text("keep", encoding="utf-8")
    (proj / ".env").write_text("TOKEN=1", encoding="utf-8")
    (proj / "secrets" / ".env").write_text("TOKEN=2", encoding="utf-8")
    (proj / "skip.log").write_text("log", encoding="utf-8")
    dest = tmp_path / "dest"
    dest.mkdir()

    with pytest.raises(WorkspaceSnapshotError, match="replay_paths matched no regular files"):
        preflight_snapshot_budget(
            proj, dest, include_paths=["missing/**"], max_files=10, max_bytes=1000, min_free_bytes=0
        )
    with pytest.raises(WorkspaceSnapshotError, match="replay_paths matched no regular files"):
        copy_tree_without_links(
            proj, dest / "zero", include_paths=["missing/**"], max_files=10, max_bytes=1000
        )

    for index, include in enumerate((["missing.txt"], ["secrets"], [".env"], ["skip.log"])):
        with pytest.raises(WorkspaceSnapshotError):
            preflight_snapshot_budget(
                proj,
                dest,
                include_paths=include,
                extra_excludes=["*.log"],
                max_files=10,
                max_bytes=1000,
                min_free_bytes=0,
            )
        for strict_fd in (False, True):
            with pytest.raises(WorkspaceSnapshotError):
                copy_tree_without_links(
                    proj,
                    dest / f"literal-{index}-{strict_fd}",
                    include_paths=include,
                    extra_excludes=["*.log"],
                    max_files=10,
                    max_bytes=1000,
                    strict_fd=strict_fd,
                )

    # A missing literal alongside a matching glob must still fail in both preflight and copy.
    with pytest.raises(WorkspaceSnapshotError):
        preflight_snapshot_budget(
            proj, dest, include_paths=["keep.txt", "gone.txt"], max_files=10, max_bytes=1000, min_free_bytes=0
        )
    for strict_fd in (False, True):
        with pytest.raises(WorkspaceSnapshotError):
            copy_tree_without_links(
                proj,
                dest / f"mixed-{strict_fd}",
                include_paths=["keep.txt", "gone.txt"],
                max_files=10,
                max_bytes=1000,
                strict_fd=strict_fd,
            )


def test_required_frozen_paths_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    proj = tmp_path / "proj"
    (proj / "tests").mkdir(parents=True)
    (proj / "config").mkdir()
    (proj / "config" / "app.pem").write_text("secret", encoding="utf-8")
    (proj / "config" / "ok.txt").write_text("ok", encoding="utf-8")
    (proj / "config" / "ignored.txt").write_text("ignored", encoding="utf-8")
    (proj / "tests" / "test_a.py").write_text("def test_a(): pass\n", encoding="utf-8")
    (proj / "tests" / "helper.py").write_text("x = 1\n", encoding="utf-8")
    dest_root = tmp_path / "out"
    dest_root.mkdir()

    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest_root / "ok",
        include_paths=["tests/**", "config/**"],
        extra_excludes=["config/ignored.txt"],
        max_files=20,
        max_bytes=10_000,
        strict_fd=True,
        record_hashes=hashes,
        required_frozen_paths=["tests/test_a.py", "tests/*.py"],
    )
    assert set(hashes) == {"tests/test_a.py", "tests/helper.py", "config/ok.txt"}

    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "missing-frozen",
            include_paths=["tests/**"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["tests/test_missing.py"],
        )

    # Secret/excluded frozen file, excluded ancestor directory, and frozen glob with zero matches all fail.
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "excluded-frozen",
            include_paths=["config/**"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["config/app.pem"],
        )
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "excluded-frozen-dir",
            include_paths=["tests/**"],
            extra_excludes=["tests"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["tests/test_a.py"],
        )
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "excluded-frozen-pattern",
            include_paths=["tests/**"],
            extra_excludes=["tests"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["tests/*.py"],
        )

    # Ordinary non-frozen excluded files are still skipped silently while frozen requirements are met.
    ordinary: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest_root / "ordinary-skip",
        include_paths=["tests/**", "config/**"],
        extra_excludes=["config/ignored.txt"],
        max_files=20,
        max_bytes=10_000,
        strict_fd=True,
        record_hashes=ordinary,
        required_frozen_paths=["tests/test_a.py"],
    )
    assert "config/ignored.txt" not in ordinary
    assert "config/app.pem" not in ordinary
    assert "tests/test_a.py" in ordinary

    # A frozen path that is a symlink/reparse point fails; ordinary globs keep silently skipping links.
    linked = proj / "tests" / "linked.py"
    linked.write_text("linked", encoding="utf-8")
    real_is_reparse = isolation.is_reparse_or_symlink

    def fake_is_reparse(path: object) -> bool:
        return Path(os.fspath(path)) == linked or real_is_reparse(Path(path))

    monkeypatch.setattr(isolation, "is_reparse_or_symlink", fake_is_reparse)
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "linked-frozen",
            include_paths=["tests/**"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["tests/linked.py"],
        )
    skipped_hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest_root / "linked-skipped",
        include_paths=["tests/**"],
        max_files=20,
        max_bytes=10_000,
        strict_fd=True,
        record_hashes=skipped_hashes,
    )
    assert "tests/linked.py" not in skipped_hashes
    assert "tests/test_a.py" in skipped_hashes
    monkeypatch.setattr(isolation, "is_reparse_or_symlink", real_is_reparse)

    # A frozen file that cannot be opened safely fails with WorkspaceSnapshotError.
    real_open_fd = isolation._open_snapshot_regular_fd

    @contextmanager
    def deny_frozen_open(
        root: Path, root_resolved: Path, rel: str, *, extra_patterns: tuple[str, ...]
    ) -> Iterator[int]:
        if rel == "tests/helper.py":
            raise OSError(errno.EACCES, "access denied", rel)
        with real_open_fd(root, root_resolved, rel, extra_patterns=extra_patterns) as fd:
            yield fd

    monkeypatch.setattr(isolation, "_open_snapshot_regular_fd", deny_frozen_open)
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        copy_tree_without_links(
            proj,
            dest_root / "unreadable-frozen",
            include_paths=["tests/**"],
            max_files=20,
            max_bytes=10_000,
            strict_fd=True,
            required_frozen_paths=["tests/helper.py"],
        )
    monkeypatch.setattr(isolation, "_open_snapshot_regular_fd", real_open_fd)


def test_strict_fd_copy_behavior_record_hashes_and_error_propagation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    a = proj / "a.py"
    a.write_bytes(b"print('a')\n")
    b = proj / "b.txt"
    b.write_bytes(b"b" * 100)
    if sys.platform != "win32":
        os.chmod(a, 0o755)
    dest_root = tmp_path / "dest"
    dest_root.mkdir()
    real_copy2 = shutil.copy2

    with pytest.raises(ValueError, match="record_hashes requires strict_fd=True"):
        copy_tree_without_links(proj, dest_root / "bad-record", record_hashes={})

    def forbidden_copy2(*args: object, **kwargs: object) -> object:
        raise AssertionError("shutil.copy2 must not be called when strict_fd=True")

    monkeypatch.setattr(isolation.shutil, "copy2", forbidden_copy2)
    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest_root / "strict",
        include_paths=["a.py", "b.txt"],
        max_files=10,
        max_bytes=1000,
        strict_fd=True,
        record_hashes=hashes,
    )
    assert hashes == {
        "a.py": hashlib.sha256(b"print('a')\n").hexdigest(),
        "b.txt": hashlib.sha256(b"b" * 100).hexdigest(),
    }
    assert (dest_root / "strict" / "a.py").read_bytes() == b"print('a')\n"
    if sys.platform != "win32":
        assert stat.S_IMODE((dest_root / "strict" / "a.py").stat().st_mode) == 0o755

    # Default mode preserves shutil.copy2 error propagation.
    def deny_copy2(src: object, dst: object, *args: object, **kwargs: object) -> object:
        raise PermissionError(errno.EACCES, "access denied", str(src))

    monkeypatch.setattr(isolation.shutil, "copy2", deny_copy2)
    with pytest.raises(PermissionError):
        copy_tree_without_links(proj, dest_root / "non-strict-denied")

    # Default mode still skips a transiently vanished file, while strict_fd fails closed.
    def vanish_copy2(src: object, dst: object, *args: object, **kwargs: object) -> object:
        if Path(src) == a:
            raise FileNotFoundError(errno.ENOENT, "gone", str(src))
        return real_copy2(src, dst, *args, **kwargs)

    monkeypatch.setattr(isolation.shutil, "copy2", vanish_copy2)
    transient_out = dest_root / "transient"
    copy_tree_without_links(proj, transient_out)
    assert (transient_out / "b.txt").exists()
    assert not (transient_out / "a.py").exists()
    monkeypatch.setattr(isolation.shutil, "copy2", real_copy2)

    # Bind the original helper so the wrapper does not recurse after monkeypatch.
    real_open_fd = isolation._open_snapshot_regular_fd

    @contextmanager
    def vanish_open_fd(
        root: Path, root_resolved: Path, rel: str, *, extra_patterns: tuple[str, ...]
    ) -> Iterator[int]:
        if rel == "a.py":
            raise FileNotFoundError(errno.ENOENT, "gone", rel)
        with real_open_fd(root, root_resolved, rel, extra_patterns=extra_patterns) as fd:
            yield fd

    monkeypatch.setattr(isolation, "_open_snapshot_regular_fd", vanish_open_fd)
    with pytest.raises(WorkspaceSnapshotError):
        copy_tree_without_links(
            proj,
            dest_root / "strict-vanish",
            include_paths=["a.py", "b.txt"],
            max_files=10,
            max_bytes=1000,
            strict_fd=True,
        )
    monkeypatch.setattr(isolation, "_open_snapshot_regular_fd", real_open_fd)

    with pytest.raises(WorkspaceSnapshotError, match="runtime limit"):
        copy_tree_without_links(
            proj,
            dest_root / "too-many",
            include_paths=["a.py", "b.txt"],
            max_files=1,
            max_bytes=1000,
            strict_fd=True,
        )


def test_strict_fd_runtime_growth_fails_before_writing_excess(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    (proj / "grow.bin").write_bytes(b"a" * 10)
    (proj / "oversize.bin").write_bytes(b"z" * 100)
    dest = tmp_path / "dest"

    real_read = os.read
    real_write = os.write
    writes: list[int] = []
    reads = 0

    def fake_read(fd: int, n: int) -> bytes:
        nonlocal reads
        reads += 1
        if reads == 1:
            return b"a" * 40
        if reads == 2:
            return b"a" * 40
        return b""

    def spy_write(fd: int, data: object) -> int:
        written = real_write(fd, data)  # type: ignore[arg-type]
        writes.append(len(data))  # type: ignore[arg-type]
        return written

    monkeypatch.setattr(isolation.os, "read", fake_read)
    monkeypatch.setattr(isolation.os, "write", spy_write)
    with pytest.raises(WorkspaceSnapshotError, match="runtime limit"):
        copy_tree_without_links(
            proj,
            dest,
            include_paths=["grow.bin"],
            max_files=10,
            max_bytes=64,
            strict_fd=True,
        )
    assert sum(writes) <= 64
    assert not (dest / "grow.bin").exists()
    assert reads >= 2

    # Remove the fake reader so the oversize check reads the real file.
    monkeypatch.setattr(isolation.os, "read", real_read)
    monkeypatch.setattr(isolation.os, "write", real_write)
    with pytest.raises(WorkspaceSnapshotError, match="runtime limit"):
        copy_tree_without_links(
            proj,
            tmp_path / "dest-oversize",
            include_paths=["oversize.bin"],
            max_files=10,
            max_bytes=50,
            strict_fd=True,
        )
    assert not (tmp_path / "dest-oversize" / "oversize.bin").exists()


def test_strict_fd_detects_changed_size_and_preserves_short_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    target = proj / "data.txt"
    target.write_bytes(b"0123456789")
    dest = tmp_path / "dest"

    real_read = os.read
    reads = 0

    def shrinking_read(fd: int, n: int) -> bytes:
        nonlocal reads
        reads += 1
        if reads == 1:
            return real_read(fd, n)[:5]
        return b""

    monkeypatch.setattr(isolation.os, "read", shrinking_read)
    with pytest.raises(WorkspaceSnapshotError, match="changed while copying"):
        copy_tree_without_links(
            proj, dest / "shrink", include_paths=["data.txt"], max_files=10, max_bytes=100, strict_fd=True
        )
    assert not (dest / "shrink" / "data.txt").exists()
    monkeypatch.undo()

    # Keep the source fd's first read short but total bytes equal to st_size: copy still verifies identity
    # and handles short writes from os.write without truncating the destination.
    real_write = os.write
    calls = {"read": 0, "write": 0}

    def short_read(fd: int, n: int) -> bytes:
        calls["read"] += 1
        if calls["read"] == 1:
            return real_read(fd, min(n, 4))
        return real_read(fd, n)

    def short_write(fd: int, data: object) -> int:
        calls["write"] += 1
        view = memoryview(data)  # type: ignore[arg-type]
        return real_write(fd, view[: min(3, len(view))])

    monkeypatch.setattr(isolation.os, "read", short_read)
    monkeypatch.setattr(isolation.os, "write", short_write)
    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest / "short",
        include_paths=["data.txt"],
        max_files=10,
        max_bytes=100,
        strict_fd=True,
        record_hashes=hashes,
    )
    assert (dest / "short" / "data.txt").read_bytes() == b"0123456789"
    assert hashes["data.txt"] == hashlib.sha256(b"0123456789").hexdigest()
    assert calls["write"] > 1


def test_open_snapshot_regular_fd_policy_and_containment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "root"
    (root / "pkg").mkdir(parents=True)
    good = root / "pkg" / "data.txt"
    good.write_bytes(b"hello")
    (root / "pkg" / ".env").write_text("SECRET=1", encoding="utf-8")
    (root / "pkg" / "secret").mkdir()
    (root / "pkg" / "secret" / "file.txt").write_text("x", encoding="utf-8")
    resolved = root.resolve()

    with isolation._open_snapshot_regular_fd(root, resolved, "pkg/data.txt", extra_patterns=()) as fd:
        assert os.read(fd, 16) == b"hello"
    with pytest.raises(WorkspaceSnapshotError):
        with isolation._open_snapshot_regular_fd(root, resolved, "pkg/.env", extra_patterns=()) as fd:
            pass
    with pytest.raises(WorkspaceSnapshotError):
        with isolation._open_snapshot_regular_fd(
            root, resolved, "pkg/secret/file.txt", extra_patterns=("pkg/secret",)
        ) as fd:
            pass
    with pytest.raises(WorkspaceSnapshotError):
        with isolation._open_snapshot_regular_fd(root, resolved, "../outside.txt", extra_patterns=()) as fd:
            pass

    if sys.platform != "win32":
        link = root / "pkg" / "link.txt"
        link.symlink_to(good)
        with pytest.raises((OSError, WorkspaceSnapshotError)):
            with isolation._open_snapshot_regular_fd(root, resolved, "pkg/link.txt", extra_patterns=()) as fd:
                pass
    else:
        real_is_reparse = isolation.is_reparse_or_symlink
        monkeypatch.setattr(
            isolation, "is_reparse_or_symlink", lambda p: Path(p) == good or real_is_reparse(Path(p))
        )
        with pytest.raises(WorkspaceSnapshotError):
            with isolation._open_snapshot_regular_fd(root, resolved, "pkg/data.txt", extra_patterns=()) as fd:
                pass


def test_verify_snapshot_manifest_detects_source_dest_toctou(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    (proj / "src").mkdir(parents=True)
    (proj / "src" / "a.py").write_bytes(b"a = 1\n")
    (proj / "src" / "b.py").write_bytes(b"b = 2\n")
    (proj / "src" / ".env").write_text("SECRET=1", encoding="utf-8")
    (proj / "Assets").mkdir()
    (proj / "Assets" / "big.bin").write_bytes(b"x" * 1000)
    dest = tmp_path / "dest"
    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest,
        include_paths=["src/**"],
        max_files=10,
        max_bytes=1000,
        strict_fd=True,
        record_hashes=hashes,
    )
    assert set(hashes) == {"src/a.py", "src/b.py"}
    kwargs = {
        "include_paths": ["src/**"],
        "extra_excludes": [".git"],
        "max_files": 10,
        "max_bytes": 1000,
    }
    isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    isolation.verify_snapshot_manifest(proj, dest, hashes, **kwargs)

    # Same-size modification in source.
    (proj / "src" / "a.py").write_bytes(b"a = 9\n")
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    (proj / "src" / "a.py").write_bytes(b"a = 1\n")
    isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)

    # Added source file.
    added = proj / "src" / "new.py"
    added.write_bytes(b"new = 1\n")
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    added.unlink()

    # Deleted source file.
    b_file = proj / "src" / "b.py"
    original_b = b_file.read_bytes()
    b_file.unlink()
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    b_file.write_bytes(original_b)
    isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)

    # Extra destination file.
    extra = dest / "src" / "extra.py"
    extra.write_bytes(b"extra = 1\n")
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    extra.unlink()

    # Modified destination file (same size).
    dest_a = dest / "src" / "a.py"
    original_dest_a = dest_a.read_bytes()
    dest_a.write_bytes(b"a = 7\n")
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
    dest_a.write_bytes(original_dest_a)
    isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)

    # Symlink inside destination (skip only when unprivileged Windows denies symlink creation).
    link = dest / "src" / "link.py"
    created_link = False
    try:
        os.symlink(dest_a, link)
        created_link = True
    except (OSError, NotImplementedError):
        if sys.platform != "win32":
            raise
    if created_link:
        with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
            isolation._verify_snapshot_manifest(proj, dest, hashes, **kwargs)
        link.unlink()

    # Verify enforces max_files/max_bytes and expected digest equality.
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(
            proj, dest, hashes, include_paths=["src/**"], extra_excludes=[".git"], max_files=10, max_bytes=5
        )
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(
            proj, dest, hashes, include_paths=["src/**"], extra_excludes=[".git"], max_files=1, max_bytes=1000
        )
    with pytest.raises(WorkspaceSnapshotError, match="Snapshot manifest verification failed"):
        isolation._verify_snapshot_manifest(proj, dest, {**hashes, "src/a.py": "0" * 64}, **kwargs)


def test_git_extra_exclude_prunes_nested_git_file_without_changing_hashes(tmp_path: Path) -> None:
    root = tmp_path / "root"
    (root / "pkg").mkdir(parents=True)
    (root / ".git").mkdir()
    (root / ".git" / "config").write_bytes(b"[core]\n")
    git_file = root / "pkg" / ".git"
    git_file.write_bytes(b"gitdir: elsewhere\n")
    (root / "keep.txt").write_bytes(b"keep\n")

    dest = tmp_path / "dest"
    copy_tree_without_links(root, dest, extra_excludes=[".git"], strict_fd=True)
    assert not (dest / ".git").exists()
    assert not (dest / "pkg" / ".git").exists()
    assert (dest / "keep.txt").read_bytes() == b"keep\n"

    dest2 = tmp_path / "dest2"
    copy_tree_without_links(root, dest2, strict_fd=True)
    assert not (dest2 / ".git").exists()
    assert (dest2 / "pkg" / ".git").read_bytes() == b"gitdir: elsewhere\n"

    files_n, bytes_n = preflight_snapshot_budget(
        root, dest, extra_excludes=[".git"], max_files=10, max_bytes=1000, min_free_bytes=0
    )
    assert (files_n, bytes_n) == (1, len(b"keep\n"))

    hashes = isolation.snapshot_directory_hashes(root)
    assert hashes["pkg/.git"] == hashlib.sha256(b"gitdir: elsewhere\n").hexdigest()
    assert hashes["keep.txt"] == hashlib.sha256(b"keep\n").hexdigest()
    assert ".git/config" not in hashes

    with pytest.raises(WorkspaceSnapshotError):
        copy_tree_without_links(
            root, dest / "bounded", extra_excludes=[".git"], include_paths=["pkg/.git"], strict_fd=True
        )


def test_strict_fd_does_not_inherit_context_pack_ignore_semantics(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    nested = proj / "pkg" / "node_modules"
    nested.mkdir(parents=True)
    keep = nested / "keep.txt"
    keep.write_text("nested-keep", encoding="utf-8")

    assert context_pack._is_ignored_or_secret(["pkg", "node_modules", "keep.txt"]) is True
    assert isolation._is_excluded("node_modules", "pkg/node_modules", (), is_top=False) is False

    dest = tmp_path / "dest"
    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest,
        include_paths=["pkg/node_modules/keep.txt"],
        strict_fd=True,
        record_hashes=hashes,
    )
    assert hashes == {"pkg/node_modules/keep.txt": hashlib.sha256(b"nested-keep").hexdigest()}
    assert (dest / "pkg" / "node_modules" / "keep.txt").read_text(encoding="utf-8") == "nested-keep"


def test_remove_readonly_copy_handles_missing_and_readonly_files(tmp_path: Path) -> None:
    isolation._remove_readonly_copy(tmp_path / "missing-view")

    view = tmp_path / "view"
    (view / "sub").mkdir(parents=True)
    readonly = view / "sub" / "file.txt"
    readonly.write_text("data", encoding="utf-8")
    if os.name == "nt":
        os.chmod(readonly, stat.S_IREAD)
    else:
        os.chmod(readonly, 0o444)
    isolation._remove_readonly_copy(view)
    assert not view.exists()


def _cache_project(tmp_path: Path) -> Path:
    proj = tmp_path / "proj"
    (proj / "tests" / "__pycache__").mkdir(parents=True)
    (proj / "tests" / "__pycache__" / "a.pyc").write_bytes(b"pyc")
    (proj / "tests" / ".pytest_cache").mkdir()
    (proj / "tests" / ".pytest_cache" / "state").write_text("x", encoding="utf-8")
    (proj / "tests" / "test_a.py").write_text("def test_a():\n    pass\n", encoding="utf-8")
    return proj


def _copy_scoped(
    proj: Path,
    dest: Path,
    frozen: list[str],
    *,
    extra_excludes: list[str] | None = None,
    ignorable_frozen_excludes: frozenset[str] | None = None,
) -> dict[str, str]:
    hashes: dict[str, str] = {}
    copy_tree_without_links(
        proj,
        dest,
        include_paths=["tests/**"],
        extra_excludes=extra_excludes,
        ignorable_frozen_excludes=ignorable_frozen_excludes or (),
        max_files=20,
        max_bytes=10_000,
        strict_fd=True,
        record_hashes=hashes,
        required_frozen_paths=frozen,
    )
    return hashes


def test_ignorable_cache_dirs_do_not_fail_broad_frozen_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    proj = _cache_project(tmp_path)
    ignorable = isolation._BUILT_IN_CACHE_SKIP_NAMES_CASEFOLD
    for index, frozen in enumerate((["tests/**"], ["tests/"], ["tests/**/*.py"])):
        hashes = _copy_scoped(
            proj,
            tmp_path / f"broad-{index}",
            frozen,
            extra_excludes=sorted(ignorable),
            ignorable_frozen_excludes=ignorable,
        )
        assert set(hashes) == {"tests/test_a.py"}
        assert not (tmp_path / f"broad-{index}" / "tests" / "__pycache__").exists()

    for index, frozen in enumerate((["tests/__pycache__"], ["tests/__pycache__/a.pyc"])):
        with pytest.raises(WorkspaceSnapshotError, match="frozen"):
            _copy_scoped(
                proj,
                tmp_path / f"literal-{index}",
                frozen,
                extra_excludes=sorted(ignorable),
                ignorable_frozen_excludes=ignorable,
            )

    (proj / "tests" / ".env").write_text("TOKEN=1", encoding="utf-8")
    (proj / "tests" / "secret.py").write_text("s = 1\n", encoding="utf-8")
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _copy_scoped(
            proj,
            tmp_path / "secret-env",
            ["tests/**"],
            extra_excludes=sorted(ignorable),
            ignorable_frozen_excludes=ignorable,
        )
    (proj / "tests" / ".env").unlink()
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _copy_scoped(
            proj,
            tmp_path / "user-exclude",
            ["tests/**"],
            extra_excludes=[*sorted(ignorable), "tests/secret.py"],
            ignorable_frozen_excludes=ignorable,
        )
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _copy_scoped(
            proj,
            tmp_path / "explicit-cache-path",
            ["tests/**"],
            extra_excludes=[*sorted(ignorable), "tests/__pycache__"],
            ignorable_frozen_excludes=ignorable,
        )

    cache = proj / "tests" / "__pycache__"
    real_is_reparse = isolation.is_reparse_or_symlink

    def fake_is_reparse(path: object) -> bool:
        return Path(os.fspath(path)) == cache or real_is_reparse(Path(path))

    monkeypatch.setattr(isolation, "is_reparse_or_symlink", fake_is_reparse)
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _copy_scoped(
            proj,
            tmp_path / "linked-cache",
            ["tests/**"],
            extra_excludes=sorted(ignorable),
            ignorable_frozen_excludes=ignorable,
        )
    monkeypatch.setattr(isolation, "is_reparse_or_symlink", real_is_reparse)

    # Default ignorable set is empty: a cache dir under a broad frozen glob still fails closed.
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _copy_scoped(proj, tmp_path / "default-ignorable", ["tests/**"], extra_excludes=sorted(ignorable))


def test_windows_in_root_final_path_mismatch_is_rejected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    if sys.platform != "win32":
        pytest.skip("Windows handle path check")
    proj = tmp_path / "proj"
    (proj / "keep").mkdir(parents=True)
    (proj / "keep" / "a.txt").write_text("a", encoding="utf-8")
    (proj / "other").mkdir()
    (proj / "other" / "a.txt").write_text("b", encoding="utf-8")
    dest = tmp_path / "ok"
    copy_tree_without_links(proj, dest, strict_fd=True, max_files=10, max_bytes=1000)
    assert (dest / "keep" / "a.txt").read_text(encoding="utf-8") == "a"

    real_final = isolation._win32_final_path_for_fd
    swapped_tail = os.path.normcase(str(proj / "keep" / "a.txt"))

    def swapped(fd: int) -> str | None:
        found = real_final(fd)
        if found is not None and os.path.normcase(found).endswith(swapped_tail):
            return str((proj / "other" / "a.txt").resolve())
        return found

    monkeypatch.setattr(isolation, "_win32_final_path_for_fd", swapped)
    with pytest.raises(WorkspaceSnapshotError, match="does not match the opened relative path"):
        copy_tree_without_links(proj, tmp_path / "swapped", strict_fd=True, max_files=10, max_bytes=1000)


def test_materialize_scoped_replay_skips_cache_unless_contract_excludes_it(tmp_path: Path) -> None:
    import json
    import shutil

    from oh_bros.quality.review_replay import _materialize_isolated_workspace

    proj = _cache_project(tmp_path)
    copied = _materialize_isolated_workspace(
        proj, include_paths=["tests/**"], required_frozen_paths=["tests/**"]
    )
    try:
        assert (copied / "tests" / "test_a.py").is_file()
        assert not (copied / "tests" / "__pycache__").exists()
    finally:
        shutil.rmtree(copied, ignore_errors=True)

    (proj / ".oh-bros.yaml").write_text(
        json.dumps(
            {
                "hydration": {"mode": "none"},
                "snapshot_exclude": ["__pycache__"],
                "verification": {"baseline_required": False, "frozen_checks": []},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(WorkspaceSnapshotError, match="frozen"):
        _materialize_isolated_workspace(
            proj, include_paths=["tests/**"], required_frozen_paths=["tests/**"]
        )
