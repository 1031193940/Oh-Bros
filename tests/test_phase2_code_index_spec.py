"""Phase 2 incremental code index, immutable snapshot, HMAC cursor, dual Hook, and P4/Git spec tests."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

from oh_bros import cli, hooks_cmd
from oh_bros.paths import OhBrosPaths, ensure_state_dirs
from oh_bros.recursion_guard import ALLOW_WORKTREE_HOST_ENV, check_code_query_host_guard
from oh_bros.storage.code_index import (
    CodeIndexStore,
    ExtractedRef,
    L1BlobRecord,
    decode_code_query_token,
    encode_code_query_token,
    find_latest_sealed_snapshot,
    publish_query_auth,
    query_sealed_snapshot,
    verify_query_auth,
)
from oh_bros.workspace import index_source, perforce
from oh_bros.workspace.safe_io import (
    build_physical_line_table,
    read_file_stable_dual_digest,
    validate_index_rel_path,
)


def _make_paths(tmp_path: Path) -> OhBrosPaths:
    data = tmp_path / "data"
    cfg = tmp_path / "config"
    cache = tmp_path / "cache"
    return OhBrosPaths(
        data_dir=data,
        config_dir=cfg,
        cache_dir=cache,
        db_path=data / "oh-bros.sqlite",
        runs_dir=data / "runs",
        default_worktree_root=cache / "wt",
        global_plugin_dir=tmp_path / "plugin",
        raw_cache_dir=cache,
    )


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", *args],
        cwd=str(repo),
        check=True,
        capture_output=True,
        env={
            **os.environ,
            "GIT_AUTHOR_NAME": "Test",
            "GIT_AUTHOR_EMAIL": "test@example.com",
            "GIT_COMMITTER_NAME": "Test",
            "GIT_COMMITTER_EMAIL": "test@example.com",
        },
    )


def test_r2_10_path_policy_physical_lines_and_dual_digest(tmp_path: Path) -> None:
    # POSIX literal backslash is NEVER folded to `/` — isolated so coverage marks partial.
    posix_bs = validate_index_rel_path("src\\evil.py", is_windows=False)
    assert posix_bs.allowed is False and posix_bs.isolated_backslash is True

    # Windows folds separators cleanly but rejects reserved names and ADS colons.
    win_ok = validate_index_rel_path("src\\app.py", is_windows=True)
    assert win_ok.allowed is True and win_ok.rel_path == "src/app.py"
    assert validate_index_rel_path("src/CON.py", is_windows=True).allowed is False
    assert validate_index_rel_path("src/a.py:ads", is_windows=True).allowed is False

    # Physical line table splits strictly on \r\n, \n, \r — NEVER on \f, \v, \u2028, \u2029.
    raw = "a\fb\vc\u2028d\r\ne\nf\rg".encode("utf-8")
    table = build_physical_line_table(raw)
    assert table.line_count == 4
    s1, e1 = table.byte_span(1, 1)
    assert raw[s1:e1] == "a\fb\vc\u2028d\r\n".encode("utf-8")

    # Tear-free stable read separates raw_sha256 (CRLF) from rendered_sha256 (LF).
    proj = tmp_path / "proj"
    proj.mkdir()
    target = proj / "mod.py"
    target.write_bytes(b"def alpha():\r\n    return 1\r\n")
    res = read_file_stable_dual_digest(proj, proj.resolve(), "mod.py")
    assert res is not None and res.unstable_source is False
    assert res.raw_sha256 != res.rendered_sha256
    assert res.rendered_text == "def alpha():\n    return 1\n"
    assert res.line_table.line_count == 2


def test_r2_04_git_incremental_dirty_to_clean_tombstones_and_l1_reuse(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    (repo / "src").mkdir()
    (repo / "src" / "calc.py").write_text(
        "class Calculator:\n    def add(self, a: int, b: int) -> int:\n        return a + b\n",
        encoding="utf-8",
    )
    (repo / "src" / "caller.py").write_text(
        "from src.calc import Calculator\n\ndef run() -> int:\n    return Calculator().add(1, 2)\n",
        encoding="utf-8",
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "initial")

    # Gen 1: clean initial Git index
    sync1 = index_source.sync_code_index(repo, paths=paths)
    assert sync1.ok and sync1.committed and sync1.source_kind == "git"
    assert sync1.coverage == "complete" and sync1.negative_result_authoritative is True
    assert sync1.generation == 1

    # Query symbol & references from sealed immutable snapshot
    sym_res = query_sealed_snapshot(paths, repo, {"op": "find_symbol", "name": "add"})
    assert sym_res["ok"] is True and any(it["qualified_name"] == "Calculator.add" for it in sym_res["items"])
    ref_res = query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "Calculator"})
    assert ref_res["ok"] is True and any(it["rel_path"] == "src/caller.py" for it in ref_res["items"])

    # Gen 2: dirty edit adds temporary symbol `ghost_dirty_fn`
    (repo / "src" / "calc.py").write_text(
        "class Calculator:\n    def add(self, a: int, b: int) -> int:\n        return a + b\n\ndef ghost_dirty_fn():\n    pass\n",
        encoding="utf-8",
    )
    sync2 = index_source.sync_code_index(repo, paths=paths)
    assert sync2.generation == 2
    dirty_sym = query_sealed_snapshot(paths, repo, {"op": "find_symbol", "name": "ghost_dirty_fn"})
    assert len(dirty_sym["items"]) == 1

    # Gen 3: revert dirty edit back to clean HEAD (`prev_dirty - curr_dirty` MUST purge `ghost_dirty_fn`!)
    _git(repo, "checkout", "--", "src/calc.py")
    sync3 = index_source.sync_code_index(repo, paths=paths)
    assert sync3.generation == 3
    cleaned_sym = query_sealed_snapshot(paths, repo, {"op": "find_symbol", "name": "ghost_dirty_fn"})
    assert cleaned_sym["items"] == []
    assert sync3.reused_l1_blobs >= 1  # L1 blob from Gen 1 reused cleanly!

    # Gen 4: commit deleting `src/caller.py` via two-endpoint `diff-tree` emits tombstone
    (repo / "src" / "caller.py").unlink()
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", "remove caller")
    sync4 = index_source.sync_code_index(repo, paths=paths)
    assert sync4.generation == 4
    gone_ref = query_sealed_snapshot(paths, repo, {"op": "find_references", "symbol": "Calculator"})
    assert gone_ref["items"] == []


def test_r2_11_p4_offline_short_circuit_and_clean_env(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    proj = tmp_path / "p4proj"
    proj.mkdir()
    (proj / "main.py").write_text("def p4_entry():\n    return 42\n", encoding="utf-8")

    # `_p4_clean_env` strips P4MERGE as well as P4DIFF/P4DIFFUNICODE/P4PAGER.
    with patch.dict(os.environ, {"P4MERGE": "evil.exe", "P4DIFF": "bad.exe"}, clear=False):
        clean_env = perforce._p4_clean_env()
        assert "P4MERGE" not in clean_env and "P4DIFF" not in clean_env

    # Offline policy MUST short-circuit BEFORE `detect_p4_workspace()` (zero P4 RPCs!).
    with patch("oh_bros.workspace.perforce.detect_p4_workspace", side_effect=AssertionError("must not call P4 RPC offline")):
        res = index_source.sync_code_index(proj, paths=paths, network_policy="offline")
    assert res.ok and res.committed and res.coverage == "partial"
    assert res.negative_result_authoritative is False

    # Online P4: any opened entry missing `where` mapping (`rel_path=None`) degrades to `partial`!
    fake_p4 = perforce.P4WorkspaceInfo(is_p4=True, client_root=proj, client_name="ws-test")
    unmapped = perforce.P4OpenedEntry(depot_file="//depot/x.py", client_file="//ws-test/x.py", action="edit", rel_path=None)
    with (
        patch("oh_bros.workspace.perforce.detect_p4_workspace", return_value=fake_p4),
        patch("oh_bros.workspace.perforce.list_p4_opened", return_value=([unmapped], True)),
    ):
        res_p4 = index_source.sync_code_index(proj, paths=paths, network_policy="auto")
    assert res_p4.ok and res_p4.source_kind == "p4" and res_p4.coverage == "partial"
    assert res_p4.negative_result_authoritative is False


def test_r2_03_hmac_cursor_query_auth_cli_zero_ledger_and_dual_hooks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    paths = _make_paths(tmp_path)
    ensure_state_dirs(paths)
    proj = tmp_path / "proj"
    proj.mkdir()
    for i in range(5):
        (proj / f"m{i}.py").write_text(f"def fn_{i}(x: int) -> int:\n    return x + {i}\n", encoding="utf-8")

    sync = index_source.sync_code_index(proj, paths=paths)
    assert sync.committed
    snap = find_latest_sealed_snapshot(paths, proj)
    assert snap is not None and not Path(f"{snap}-wal").exists()

    # Signed keyset pagination across pages + forged & stale cursor rejection
    p1 = query_sealed_snapshot(paths, proj, {"op": "find_symbol", "name": "fn_", "limit": 2})
    assert p1["ok"] is True and len(p1["items"]) == 2 and p1["has_more"] is True and p1["next_cursor"]
    p2 = query_sealed_snapshot(
        paths, proj, {"op": "find_symbol", "name": "fn_", "limit": 2}, cursor_token=p1["next_cursor"]
    )
    assert p2["ok"] is True and len(p2["items"]) == 2
    assert {it["name"] for it in p1["items"]}.isdisjoint({it["name"] for it in p2["items"]})

    # Forged cursor rejected
    bad_cur = query_sealed_snapshot(
        paths, proj, {"op": "find_symbol", "name": "fn_", "limit": 2}, cursor_token=p1["next_cursor"][:-2] + "AA"
    )
    assert bad_cur["ok"] is False and "cursor_invalid" in bad_cur["error"]

    # Generation bump makes old cursor stale
    (proj / "m5.py").write_text("def fn_5():\n    return 5\n", encoding="utf-8")
    index_source.sync_code_index(proj, paths=paths)
    stale_cur = query_sealed_snapshot(
        paths, proj, {"op": "find_symbol", "name": "fn_", "limit": 2}, cursor_token=p1["next_cursor"]
    )
    assert stale_cur["ok"] is False and "stale_cursor" in stale_cur["error"]

    # Cross-process query auth + CLI `status --code-query` with ZERO `Ledger` initialization
    run_id = "run-cq-test"
    run_dir = paths.runs_dir / run_id
    publish_query_auth(paths, run_dir, run_id=run_id, project_root=proj, tree_key=sync.tree_key, policy_digest="pol1")
    verified = verify_query_auth(paths, run_dir, run_id=run_id, expected_root=proj)
    assert verified["run_id"] == run_id

    token = encode_code_query_token({"op": "index_stats"})
    assert token.startswith("q1.") and "=" not in token and "@" not in token
    assert decode_code_query_token(token) == {"op": "index_stats"}

    monkeypatch.setattr(cli, "resolve_paths", lambda: paths)
    monkeypatch.setattr(cli, "check_recursion_guard", lambda: None)
    # Fail loudly if `Ledger` is ever touched on the `--code-query` path!
    with patch("oh_bros.storage.sqlite_ledger.Ledger", side_effect=AssertionError("Ledger must NOT init for --code-query")):
        rc = cli.main(["status", "--run-id", run_id, "--code-query", token, "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True and out["stats"]["files"] == 6

    # Mutual exclusion rejected BEFORE Ledger
    rc_bad = cli.main(["status", "--run-id", run_id, "--code-query", token, "--emit-capsule"])
    assert rc_bad == 2
    capsys.readouterr()

    # Strict worktree guard IGNORES `OH_BROS_ALLOW_WORKTREE_HOST=1`
    wt_dir = tmp_path / ".oh-bros-wt" / "slot1"
    wt_dir.mkdir(parents=True)
    with patch.dict(os.environ, {ALLOW_WORKTREE_HOST_ENV: "1"}, clear=False):
        assert check_code_query_host_guard(wt_dir) is not None

    # Interactive Hook allows PowerShell `& "C:\...\oh-bros.exe" status --run-id ... --code-query q1....`
    ps_cmd = f'& "C:\\Tools\\oh-bros.exe" status --run-id {run_id} --code-query {token} --json'
    with patch("oh_bros.hooks_cmd.resolve_paths", return_value=paths):
        res_allow = hooks_cmd.handle_pre_tool(
            {
                "workspaceRoot": str(proj),
                "toolCall": {"name": "run_command", "args": {"CommandLine": ps_cmd}},
            }
        )
    assert res_allow["decision"] == "allow"

    # Chained command is NEVER allowed by the `--code-query` allowlist
    res_chain = hooks_cmd.handle_pre_tool(
        {
            "workspaceRoot": str(proj),
            "toolCall": {"name": "run_command", "args": {"CommandLine": ps_cmd + "; whoami"}},
        }
    )
    assert res_chain["decision"] != "allow"

    # Non-blocking writer lock returns committed=False when already held
    store = CodeIndexStore(paths, proj)
    with patch("oh_bros.storage.code_index._try_writer_lock") as mock_lock:
        mock_lock.return_value.__enter__.return_value = False
        mock_lock.return_value.__exit__.return_value = False
        committed, fb = store.commit_generation(
            tree_key=sync.tree_key,
            head_commit="",
            source_kind="local",
            upserts=[],
            tombstones=[],
            prev_dirty_paths=[],
            prev_overlay_paths=[],
        )
    assert committed is False and fb.coverage == "partial" and fb.negative_result_authoritative is False


def _extract(text: str, path: str = "sample.py") -> L1BlobRecord:
    raw = text.encode()
    digest = hashlib.sha256(raw).hexdigest()
    return index_source.extract_l1_blob(
        rel_path=path, raw_sha256=digest, rendered_sha256=digest, rendered_text=text,
        line_table=build_physical_line_table(raw), byte_size=len(raw),
    )


def test_full_ast_imports_and_calls_follow_source_and_alias_order() -> None:
    text = """\
from . import *
if TYPE_CHECKING:
    from ..pkg import zebra as z, apple, len
class Worker:
    import team.member as teammate
    async def run(self):
        first(); import pkg.mod as local, other, other as alias; last()
        try:
            with manager():
                from .inner import assist as helper
                helper(); helper(); self.helper()
        except Exception:
            def nested():
                import nested.deep
                return wrap(inside())
finish()
"""
    blob = _extract(text)
    assert blob == _extract(text)
    assert blob.refs_state == "complete"
    assert blob.raw_imports == (
        "from . import *", "from ..pkg import zebra, apple, len", "team.member", "pkg.mod",
        "other", "other", "from .inner import assist", "nested.deep",
    )
    assert blob.refs == (
        ExtractedRef("zebra", 3, "import"), ExtractedRef("apple", 3, "import"),
        ExtractedRef("member", 5, "import"), ExtractedRef("first", 7, "call"),
        ExtractedRef("mod", 7, "import"), ExtractedRef("other", 7, "import"),
        ExtractedRef("last", 7, "call"), ExtractedRef("manager", 9, "call"),
        ExtractedRef("assist", 10, "import"), ExtractedRef("helper", 11, "call"),
        ExtractedRef("helper", 11, "attr"), ExtractedRef("deep", 14, "import"),
        ExtractedRef("wrap", 15, "call"), ExtractedRef("inside", 15, "call"),
        ExtractedRef("finish", 16, "call"),
    )
    assert [s.qualified_name for s in blob.symbols] == ["Worker", "Worker.run"]
    assert "async def run" in blob.skeleton_text


@pytest.mark.parametrize("path", ["sample.py", "sample.js"])
def test_ref_bound_counts_only_distinct_eligible_triples(path: str) -> None:
    text = "step()\n" * 8191 + "late(); late(); print(); len([])\n"
    exact = _extract(text, path)
    assert len(exact.refs) == 8192 and exact.refs_state == "complete"
    assert exact.refs[400] == ExtractedRef("step", 401, "call")
    assert exact.refs[2805] == ExtractedRef("step", 2806, "call")
    assert exact.refs[-1] == ExtractedRef("late", 8192, "call")

    tail = "import after\nclass Kept: pass\n" if path.endswith(".py") else "import after\nclass Kept {}\n"
    overflow = _extract(text + "omitted()\n" + tail, path)
    assert overflow.refs == exact.refs and overflow.refs_state == "overflow"
    assert overflow.raw_imports[-1].endswith("after")
    assert overflow.symbols[-1].name == "Kept" and "Kept" in overflow.skeleton_text


def test_python_imports_share_the_call_budget_and_keep_raw_imports() -> None:
    aliases = ", ".join(f"alias{i}" for i in range(8191))
    text = f"early()\nfrom . import {aliases}, alias0, len\n"
    exact = _extract(text)
    assert exact.refs_state == "complete" and len(exact.refs) == 8192
    assert exact.refs[0] == ExtractedRef("early", 1, "call")
    assert exact.refs[-1] == ExtractedRef("alias8190", 2, "import")
    overflow = _extract(text + "import pkg.extra\nfrom . import tail\n")
    assert overflow.refs_state == "overflow" and overflow.refs == exact.refs
    assert overflow.raw_imports[-2:] == ("pkg.extra", "from . import tail")


def test_find_references_in_real_cli_and_hook_sources(tmp_path: Path) -> None:
    paths = _make_paths(tmp_path)
    root = tmp_path / "repo"
    # Index the repository's real callers in isolation from other working tree changes.
    callers = {"src/oh_bros/cli.py", "src/oh_bros/hooks_cmd.py"}
    for rel in callers:
        target = root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((Path(__file__).parents[1] / rel).read_bytes())
    with patch.object(perforce, "detect_p4_workspace", return_value=None):
        result = index_source.sync_code_index(root, paths=paths)
    assert result.committed and result.coverage == "complete"
    refs = query_sealed_snapshot(paths, root, {"op": "find_references", "symbol": "check_code_query_host_guard"})
    for kind in ("call", "import"):
        assert {r["rel_path"] for r in refs["items"] if r["ref_kind"] == kind} == callers
