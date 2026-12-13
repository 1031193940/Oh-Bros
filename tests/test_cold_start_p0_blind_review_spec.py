"""P0-2 blind review spec: reverse-caller context reads through ONE `git cat-file --batch`."""

from __future__ import annotations

import io
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from oh_bros.contracts import TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality import blind_review as review
from oh_bros.storage.sqlite_ledger import Ledger

RUN = "r-p0-blind-batch"
CALLERS_PER_SYMBOL = 15
TOTAL_CALLERS = CALLERS_PER_SYMBOL * 2
_SECRET = "src/.env.py"
_BINARY = "src/binary_blob.py"
_OVERSIZED = "src/oversized.py"
_CORE_BASE = 'def compute_value(x):\n    return x\n\n\ndef format_value(x):\n    return str(x)\n'
_CORE_TIP = 'def compute_value(x):\n    return x + 1\n\n\ndef format_value(x):\n    return f"{x}!"\n'


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, text=True)


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A", "-f")
    _git(repo, "commit", "-m", message)
    return _git(repo, "rev-parse", "HEAD").stdout.strip()


@pytest.fixture()
def git_repo(tmp_path: Path) -> tuple[Path, str, str]:
    """30 caller source files plus secret, binary and oversized noise, committed twice."""
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init")
    _git(root, "config", "user.name", "Spec")
    _git(root, "config", "user.email", "spec@example.invalid")
    _git(root, "config", "core.autocrlf", "false")
    _git(root, "config", "commit.gpgsign", "false")
    (root / "src").mkdir()
    (root / "src" / "core.py").write_text(_CORE_BASE, encoding="utf-8", newline="\n")
    for index in range(TOTAL_CALLERS):
        symbol = "compute_value" if index < CALLERS_PER_SYMBOL else "format_value"
        caller = root / "src" / "callers" / f"c{index:02d}.py"
        caller.parent.mkdir(parents=True, exist_ok=True)
        caller.write_text(
            f"import core\n\nresult = core.{symbol}({index})\n", encoding="utf-8", newline="\n",
        )
    (root / _SECRET).write_text("leaked = core.compute_value(0)\n", encoding="utf-8", newline="\n")
    (root / _BINARY).write_bytes(b"hidden = core.compute_value(0)\n\x00\xff")
    (root / _OVERSIZED).write_text(
        "x = 1\n" * 100_000 + "hidden = core.compute_value(0)\n", encoding="utf-8", newline="\n",
    )
    (root / "src" / "space name.py").write_text("SAFE_VALUE = 1\n", encoding="utf-8", newline="\n")
    base = _commit(root, "base")
    (root / "src" / "core.py").write_text(_CORE_TIP, encoding="utf-8", newline="\n")
    tip = _commit(root, "integration")
    return root, base, tip


def _record_git_spawns(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """Record every git argv at the Popen boundary (covers both `run` and direct `Popen`)."""
    calls: list[list[str]] = []
    real_popen = subprocess.Popen

    def traced_popen(args, *pargs, **kwargs):
        if isinstance(args, (list, tuple)) and args and str(args[0]) == "git":
            calls.append([str(part) for part in args])
        return real_popen(args, *pargs, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", traced_popen)
    return calls


def _count(calls: list[list[str]], *prefix: str) -> int:
    return sum(tuple(call[: len(prefix)]) == prefix for call in calls)


def test_batch_reader_parses_objects_and_filters(git_repo, monkeypatch):
    root, _base, tip = git_repo
    calls = _record_git_spawns(monkeypatch)
    texts = review._read_context_texts_git_batch(
        root,
        tip,
        [
            "src/core.py", "src/space name.py", _SECRET, _BINARY, _OVERSIZED,
            "src/missing.py", "src/missing file.py", "src", "src/core.py",
        ],
        max_bytes=1024,
    )
    assert "def compute_value" in texts["src/core.py"]
    assert texts["src/space name.py"] == "SAFE_VALUE = 1\n"
    # Oversized blobs are streamed and truncated byte-exactly without decoding the tail.
    assert texts[_OVERSIZED] == ("x = 1\n" * 170 + "x = ")[:1024]
    assert "hidden = core.compute_value(0)" not in texts[_OVERSIZED]
    assert _SECRET not in texts  # filtered before the request is written
    assert _BINARY not in texts  # NUL byte in the first 8 KiB
    assert "src/missing.py" not in texts and "src/missing file.py" not in texts
    assert "src" not in texts  # non-blob tree object
    assert calls == [["git", "cat-file", "--batch"]]

    calls.clear()
    assert review._read_context_texts_git_batch(root, tip, [_SECRET]) == {}
    assert calls == []

    calls.clear()
    # An unknown revision is an object-level `missing` response, not a command failure.
    assert review._read_context_texts_git_batch(root, "refs/heads/does-not-exist", ["src/core.py"]) == {}
    assert _count(calls, "git", "cat-file", "--batch") == 1
    assert _count(calls, "git", "show") == 0

    calls.clear()
    plain = root.parent / "not-a-git-repo"
    plain.mkdir()
    assert review._read_context_texts_git_batch(plain, "HEAD", ["src/core.py"]) == {}
    assert _count(calls, "git", "cat-file", "--batch") == 1
    assert _count(calls, "git", "show") == 1  # unexpected command failure -> per-file fallback


def test_p0_blind_review_batches_reverse_caller_git_reads(git_repo, monkeypatch):
    root, base, tip = git_repo
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    brief = TaskBrief(goal="Batch reverse caller context", access="write", write_scope=["src/core.py"])
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id="batch", project_root=str(root), brief=brief,
        agent_id="worker", family="example", model=None, effort=None, base_commit=base,
    )
    ledger.mark_task_integrated(run_id=RUN, task_id=row["task_id"], status="merged", commit_sha=tip)
    ledger.set_run_integration_info(RUN, worktree=str(root))

    calls = _record_git_spawns(monkeypatch)
    pack = review.build_blind_review_pack(
        RUN, target="integration", ledger=ledger, paths=paths, include_callers_and_tests=True,
    )
    text = pack.pack_path.read_text(encoding="utf-8")

    caller_files = [f"src/callers/c{index:02d}.py" for index in range(TOTAL_CALLERS)]
    scanned = review._list_context_files_git(root, tip)
    assert all(rel in scanned for rel in caller_files)
    assert _BINARY in scanned and _OVERSIZED in scanned  # only the reader can reject these
    assert _SECRET not in scanned
    section = text.split("### 1-Hop Reverse Callers", 1)[1].split("\n### ", 1)[0]
    listed = [line for line in section.splitlines() if line.startswith("- `")]
    assert [line.split("`")[1] for line in listed] == (
        ["compute_value"] * CALLERS_PER_SYMBOL + ["format_value"] * CALLERS_PER_SYMBOL
    )
    assert [line.split("`")[3].rsplit(":", 1)[0] for line in listed] == caller_files

    for rel in (_SECRET, _BINARY, _OVERSIZED):
        assert rel not in text
    assert "\x00" not in text

    # 30 caller files were scanned, yet only the modified blob read and the batch command spawned.
    assert len(caller_files) == TOTAL_CALLERS
    assert _count(calls, "git", "cat-file", "--batch") == 1
    assert _count(calls, "git", "show") <= 1
    assert _count(calls, "git", "cat-file", "--batch") + _count(calls, "git", "show") <= 2


def test_context_file_enumeration_reports_max_files_truncation(
    git_repo, tmp_path: Path,
) -> None:
    root, _base, tip = git_repo
    git_state: dict[str, bool] = {}
    listed = review._list_context_files_git(root, tip, max_files=2, state=git_state)
    assert len(listed) == 2 and git_state["truncated"] is True

    plain = tmp_path / "plain"
    (plain / "src").mkdir(parents=True)
    (plain / "src" / "a.py").write_text("A = 1\n", encoding="utf-8")
    (plain / "src" / "b.py").write_text("B = 1\n", encoding="utf-8")
    exact_state: dict[str, bool] = {}
    assert len(review._safe_walk_context_files(plain, plain.resolve(), max_files=2, state=exact_state)) == 2
    assert exact_state.get("truncated", False) is False

    capped_state: dict[str, bool] = {}
    capped = review._safe_walk_context_files(plain, plain.resolve(), max_files=1, state=capped_state)
    assert len(capped) == 1 and capped_state["truncated"] is True


def test_build_context_propagates_enumeration_truncation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def capped(root: Path, git_ref: str, *, max_files: int = 0, state: dict[str, bool] | None = None) -> list[str]:
        if state is not None:
            state["truncated"] = True
        return []

    monkeypatch.setattr(review, "_list_context_files_git", capped)
    monkeypatch.setattr(review, "_read_context_text_git", lambda *a, **kw: (None, False))
    patch = "@@ -1,2 +1,2 @@\n def f():\n-    return 1\n+    return 2\n"
    assert review._build_self_contained_context(
        tmp_path, [("core.py", patch)], git_ref="HEAD", include_callers_and_tests=True,
    ) == ("", 0, True)


def test_read_context_text_git_caps_stream_and_reaps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    proc = SimpleNamespace(stdout=None, stderr=None, killed=False, returncode=None)
    read_total = 0

    def read(size: int) -> bytes:
        nonlocal read_total
        take = min(size, 100_000 - read_total)
        read_total += take
        return b"a" * take

    proc.stdout = SimpleNamespace(read=read, close=lambda: None)
    proc.poll = lambda: proc.returncode
    proc.kill = lambda: (setattr(proc, "killed", True), setattr(proc, "returncode", -9))
    proc.wait = lambda timeout=None: proc.returncode if proc.returncode is not None else 0
    monkeypatch.setattr(review.subprocess, "Popen", lambda *a, **kw: proc)
    text, truncated = review._read_context_text_git(tmp_path, "HEAD", "big.py", max_bytes=100)

    assert (text, truncated) == ("a" * 100, True)
    assert read_total == max(100, 8000) and proc.killed  # 8 KiB probe cap, never the 100 KB blob


def test_read_context_text_git_truncation_is_content_deterministic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_show(payload: bytes) -> None:
        proc = SimpleNamespace(
            stdout=io.BytesIO(payload), poll=lambda: None, kill=lambda: None, wait=lambda timeout=None: 0,
        )
        monkeypatch.setattr(review.subprocess, "Popen", lambda *a, **kw: proc)

    fake_show(b"a" * 100)
    assert review._read_context_text_git(tmp_path, "HEAD", "exact.py", max_bytes=100) == ("a" * 100, False)
    fake_show(b"a" * 101)
    text, truncated = review._read_context_text_git(tmp_path, "HEAD", "over.py", max_bytes=100)
    assert text == "a" * 100 and truncated is True


def test_batch_reader_mid_stream_stall_times_out_and_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_popen = subprocess.Popen
    monkeypatch.setattr(
        review.subprocess, "Popen",
        lambda *a, **kw: real_popen([sys.executable, "-c", "import time; time.sleep(10)"], **kw),
    )
    monkeypatch.setattr(review, "_GIT_BATCH_TIMEOUT_S", 0.2)
    fallback_calls: list[list[str]] = []

    def fallback(root: Path, git_ref: str, rel_paths: list[str], *, max_bytes: int, **_: Any):
        fallback_calls.append(list(rel_paths))
        yield "fallback.py", "ok"
    monkeypatch.setattr(review, "_iter_context_texts_git_per_file", fallback)
    started = time.monotonic()
    texts = review._read_context_texts_git_batch(Path("."), "HEAD", ["src/a.py"])
    assert time.monotonic() - started < 3.0
    assert texts == {"fallback.py": "ok"} and fallback_calls == [["src/a.py"]]


def test_iter_batch_streams_incrementally_and_falls_back_for_remaining(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # One valid blob response, then EOF: yield file 1, then fall back only for unyielded paths.
    payload = b"oid1 blob 4\na=1\n\n"
    procs: list[Any] = []

    class _FakeProc:
        def __init__(self) -> None:
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(payload)
            self.stderr = None

        def poll(self) -> int:
            return 0

        def kill(self) -> None:
            pass

        def wait(self, timeout: float | None = None) -> int:
            return 0

    def fake_popen(*args: Any, **kwargs: Any) -> _FakeProc:
        proc = _FakeProc()
        procs.append(proc)
        return proc

    monkeypatch.setattr(review.subprocess, "Popen", fake_popen)
    fallback_calls: list[list[str]] = []

    def fallback(root: Path, git_ref: str, rel_paths: list[str], *, max_bytes: int, **_: Any):
        fallback_calls.append(list(rel_paths))
        for rel in rel_paths:
            yield rel, f"<{rel}>"

    monkeypatch.setattr(review, "_iter_context_texts_git_per_file", fallback)
    stream = review._iter_context_texts_git_batch(
        Path("."), "HEAD", ["src/a.py", "src/b.py", "src/b.py", "src/deferred\npath.py"],
    )
    assert next(stream) == ("src/a.py", "a=1\n")
    # Streaming proof: only the first request was written before the first yield.
    assert procs[0].stdin.getvalue() == b"HEAD:src/a.py\n"
    rest = dict(stream)
    assert rest == {"src/b.py": "<src/b.py>", "src/deferred\npath.py": "<src/deferred\npath.py>"}
    assert fallback_calls == [["src/b.py", "src/deferred\npath.py"]]


def test_iter_batch_fallback_never_requeries_processed_missing_paths(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeProc:
        stdin = io.BytesIO()
        stdout = io.BytesIO(b"deadbeef missing\noid1 blob 4\nb=1\n\n")  # missing, blob, then EOF
        stderr = None
        poll = staticmethod(lambda: 0)
        kill = staticmethod(lambda: None)
        wait = staticmethod(lambda timeout=None: 0)

    fallback_calls: list[list[str]] = []

    def fallback(root: Path, git_ref: str, rel_paths: list[str], *, max_bytes: int, **_: Any):
        fallback_calls.append(list(rel_paths))
        for rel in rel_paths:
            yield rel, f"<{rel}>"

    monkeypatch.setattr(review.subprocess, "Popen", lambda *a, **kw: _FakeProc())
    monkeypatch.setattr(review, "_iter_context_texts_git_per_file", fallback)
    texts = review._read_context_texts_git_batch(
        Path("."), "HEAD", ["src/missing.py", "src/b.py", "src/tail.py"],
    )
    assert texts == {"src/b.py": "b=1\n", "src/tail.py": "<src/tail.py>"}
    assert fallback_calls == [["src/tail.py"]]  # missing+binary+yielded paths are never re-queried


def test_deferred_batch_and_fallback_timeout_share_and_mark_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_per_file, seen = review._iter_context_texts_git_per_file, []

    def per_file(root, git_ref, paths, *, max_bytes, deadline=None, state=None):
        seen.append(deadline)
        yield "fallback.py", "ok"

    monkeypatch.setattr(review, "_iter_context_texts_git_per_file", per_file)
    assert review._read_context_texts_git_batch(Path("."), "HEAD", ["a\rb.py", "c\nd.py"]) == {"fallback.py": "ok"}
    # Deferred CR/LF paths share ONE 30s budget instead of N * 30s.
    assert len(seen) == 1 and seen[0] is not None
    assert seen[0] - time.monotonic() == pytest.approx(review._GIT_BATCH_TIMEOUT_S, abs=1)

    state: dict[str, bool] = {}
    assert list(real_per_file(
        Path("."), "HEAD", ["a.py", "b.py"], max_bytes=10, deadline=time.monotonic() - 1, state=state,
    )) == [] and state["truncated"] is True

    def timed_out(root, ref, paths, *, max_bytes=0, state=None):
        state["truncated"] = True
        return
        yield  # pragma: no cover - makes this a generator so `stream.close()` works

    monkeypatch.setattr(review, "_iter_context_texts_git_batch", timed_out)
    assert review._scan_context_reverse_callers(
        Path("."), Path("."), [{"name": "compute_value", "file": "a.py", "line": 1}], ["b.py"], git_ref="HEAD",
    ) == ([], True)  # timeout truncation is never reported as complete


def test_read_context_text_git_timeout_marks_state_even_for_the_only_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_popen = subprocess.Popen
    monkeypatch.setattr(
        review.subprocess, "Popen",
        lambda *a, **kw: real_popen([sys.executable, "-c", "import time; time.sleep(10)"], **kw),
    )
    state: dict[str, bool] = {}
    assert review._read_context_text_git(
        tmp_path, "HEAD", "only.py", state=state, timeout_s=0.2,
    ) == (None, False)
    assert state["truncated"] is True  # the last/only file timing out is still a truncation


def test_build_context_propagates_modified_file_git_timeout_truncation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def timed_out(root, git_ref, rel, *, max_bytes=0, timeout_s=0.0, state=None):
        state["truncated"] = True
        return None, False

    monkeypatch.setattr(review, "_read_context_text_git", timed_out)
    patch = "@@ -1,2 +1,2 @@\n def f():\n-    return 1\n+    return 2\n"
    assert review._build_self_contained_context(
        tmp_path, [("a.py", patch)], git_ref="HEAD",
    ) == ("", 0, True)  # timeout on the only modified file is still a truncation


def test_iter_batch_preserves_exact_order_for_crlf_deferred_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    payload = b"oid1 blob 3\nAAA\n"
    monkeypatch.setattr(
        review.subprocess, "Popen",
        lambda *a, **kw: SimpleNamespace(
            stdin=io.BytesIO(), stdout=io.BytesIO(payload), stderr=None,
            poll=lambda: 0, kill=lambda: None, wait=lambda timeout=None: 0,
        ),
    )
    reads: list[tuple[str, float]] = []

    def fake_read(root, ref, rel, *, max_bytes=0, timeout_s=0.0, state=None):
        reads.append((rel, timeout_s))
        return f"<{rel}>", False

    monkeypatch.setattr(review, "_read_context_text_git", fake_read)
    paths = ["z.py", "a\rb.py", "m.py", "c\nd.py", "q.py"]
    out = list(review._iter_context_texts_git_batch(tmp_path, "HEAD", paths))

    assert [rel for rel, _ in out] == paths  # deferred paths keep their exact sorted slot
    assert [rel for rel, _ in reads] == ["a\rb.py", "m.py", "c\nd.py", "q.py"]
    assert reads[-1][1] <= reads[0][1]  # one shared deadline across deferred/fallback reads


def test_oversized_blob_and_text_set_truncated_on_batch_and_per_file_scans(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.name", "Spec")
    _git(repo, "config", "user.email", "spec@example.invalid")
    _git(repo, "config", "core.autocrlf", "false")
    _git(repo, "config", "commit.gpgsign", "false")
    (repo / "big.py").write_text("x = 1\n" * 10, encoding="utf-8", newline="\n")
    _commit(repo, "seed")

    batch_state: dict[str, bool] = {}
    batch = dict(review._iter_context_texts_git_batch(repo, "HEAD", ["big.py"], max_bytes=10, state=batch_state))
    assert len(batch["big.py"]) == 10 and batch_state["truncated"] is True

    per_file_state: dict[str, bool] = {}
    per_file = list(
        review._iter_context_texts_git_per_file(repo, "HEAD", ["big.py"], max_bytes=10, state=per_file_state)
    )
    assert len(per_file[0][1]) == 10 and per_file_state["truncated"] is True

    (tmp_path / "caller.py").write_text("value(1)\n" * 20, encoding="utf-8")
    real_read = review._read_context_text_safe

    def read_small(root: Path, root_resolved: Path, rel: str, *, max_bytes: int = 512 * 1024):
        return real_read(root, root_resolved, rel, max_bytes=10)

    monkeypatch.setattr(review, "_read_context_text_safe", read_small)
    callers, truncated = review._scan_context_reverse_callers(
        tmp_path, tmp_path.resolve(), [{"name": "value", "file": "a.py", "line": 1}], ["caller.py"],
    )
    assert callers and truncated is True
