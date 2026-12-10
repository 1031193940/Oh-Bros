"""P0-3 cold-start contract: CLI startup must not pull the MCP/agent stack.

The latency-sensitive `oh-bros hook` path imports `oh_bros.cli`, builds the parser, and runs the
recursion guard. None of those steps may import `oh_bros.mcp_server`, the `mcp` SDK, the runner,
the DeepSeek Harness adapter, or the discovery engine. The recursion guard itself must stay
fail-closed for worker depth and worker-worktree cwds.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src"
FORBIDDEN_MODULES = (
    "oh_bros.mcp_server",
    "mcp",
    "oh_bros.runner",
    "oh_bros.adapters.deepseek_harness",
    "oh_bros.discovery.engine",
)


def _fresh_python(
    script: str,
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run `script` in a fresh interpreter with the checkout's `src` importable."""
    child_env = os.environ.copy()
    existing = child_env.get("PYTHONPATH", "")
    child_env["PYTHONPATH"] = os.pathsep.join(part for part in (str(SRC_ROOT), existing) if part)
    child_env["PYTHONDONTWRITEBYTECODE"] = "1"
    child_env.pop("OH_BROS_DEPTH", None)
    child_env.pop("OH_BROS_ALLOW_WORKTREE_HOST", None)
    if env:
        child_env.update(env)
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(cwd),
        env=child_env,
        capture_output=True,
        text=True,
        timeout=180,
    )


def _assert_clean(completed: subprocess.CompletedProcess[str]) -> None:
    assert completed.returncode == 0, (
        f"fresh import failed:\n--- stdout ---\n{completed.stdout}\n--- stderr ---\n{completed.stderr}"
    )


def test_fresh_cli_import_parser_and_guard_never_load_mcp_or_agent_stack(tmp_path: Path) -> None:
    script = f"""
import sys
from oh_bros.cli import _recursion_block_reason, build_parser

parser = build_parser()
assert parser.parse_args(["hook", "session-start"]).event == "session-start"
guard_result = _recursion_block_reason()
assert guard_result is None, guard_result

forbidden = {FORBIDDEN_MODULES!r}
loaded = [name for name in forbidden if name in sys.modules]
assert not loaded, loaded
"""
    _assert_clean(_fresh_python(script, cwd=tmp_path))


@pytest.mark.parametrize("depth", ["1", "2", " 1 ", "true"])
def test_fresh_cli_guard_blocks_worker_depth(tmp_path: Path, depth: str) -> None:
    script = """
from oh_bros.cli import _recursion_block_reason

reason = _recursion_block_reason()
assert reason, "depth guard failed open"
assert "OH_BROS_DEPTH" in reason, reason
"""
    _assert_clean(_fresh_python(script, cwd=tmp_path, env={"OH_BROS_DEPTH": depth}))


def test_fresh_cli_guard_blocks_worker_worktree_cwd_without_probe_files(tmp_path: Path) -> None:
    worker_dir = tmp_path / ".oh-bros-wt" / "task-1"
    worker_dir.mkdir(parents=True)
    before = sorted(path.name for path in worker_dir.iterdir())
    script = """
from oh_bros.cli import _recursion_block_reason

reason = _recursion_block_reason()
assert reason, "worktree guard failed open"
assert "worker worktree" in reason, reason
"""
    _assert_clean(_fresh_python(script, cwd=worker_dir))
    assert sorted(path.name for path in worker_dir.iterdir()) == before


def test_guard_blocks_configured_worktree_root_without_write_probes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import paths as paths_module
    from oh_bros.recursion_guard import check_recursion_guard

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(config_dir))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT", raising=False)

    probe_calls: list[Path] = []
    monkeypatch.setattr(paths_module, "_is_creatable_dir", lambda candidate: probe_calls.append(candidate) or False)

    assert check_recursion_guard() is None
    assert probe_calls == [], f"guard performed write probes: {probe_calls}"


def test_guard_blocks_machine_yaml_worktree_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.recursion_guard import check_recursion_guard

    config_dir = tmp_path / "config"
    config_dir.mkdir()
    worktree_root = tmp_path / "configured-wt"
    task_dir = worktree_root / "task-1"
    task_dir.mkdir(parents=True)
    (config_dir / "machine.yaml").write_text(
        f"worktree_root: {worktree_root.as_posix()}\n", encoding="utf-8"
    )
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(config_dir))
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT", raising=False)
    monkeypatch.chdir(task_dir)

    reason = check_recursion_guard()
    assert reason is not None and "Recursion" in reason


def test_guard_blocks_default_worktree_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.recursion_guard import check_recursion_guard

    cache_dir = tmp_path / "cache"
    task_dir = cache_dir / "wt" / "task-1"
    task_dir.mkdir(parents=True)
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(cache_dir))
    monkeypatch.delenv("OH_BROS_WORKTREE_ROOT", raising=False)
    monkeypatch.chdir(task_dir)

    reason = check_recursion_guard()
    assert reason is not None and "Recursion" in reason


def test_guard_blocks_junction_whose_resolved_cwd_is_a_worker_worktree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import recursion_guard

    lexical = tmp_path / "junc"
    lexical.mkdir()
    resolved = tmp_path / "other-drive" / ".oh-bros-wt" / "slot-1"
    resolved.mkdir(parents=True)
    real_resolve = recursion_guard.Path.resolve

    def fake_resolve(self: Path, *args: object, **kwargs: object) -> Path:
        return resolved if self == lexical else real_resolve(self, *args, **kwargs)

    monkeypatch.setattr(recursion_guard.Path, "cwd", classmethod(lambda cls: lexical))
    monkeypatch.setattr(recursion_guard.Path, "resolve", fake_resolve)
    for name in (recursion_guard.DEPTH_ENV, recursion_guard.ALLOW_WORKTREE_HOST_ENV,
                 recursion_guard.WORKTREE_ROOT_ENV):
        monkeypatch.delenv(name, raising=False)

    reason = recursion_guard.check_recursion_guard()
    assert reason is not None and "worker worktree" in reason
    if sys.platform == "win32":  # a cross-drive junction must check the resolved drive's root too
        roots = recursion_guard._candidate_worktree_roots(Path("C:/work"), Path("D:/.oh-bros-wt/slot-1"))
        assert os.path.normcase(str(Path("D:/.oh-bros-wt"))) in {os.path.normcase(str(root)) for root in roots}


def test_guard_blocks_lexical_worktree_cwd_even_when_resolved_omits_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import recursion_guard

    lexical = tmp_path / ".oh-bros-wt" / "slot-1"
    lexical.mkdir(parents=True)
    resolved = tmp_path / "plain"
    resolved.mkdir()
    real_resolve = recursion_guard.Path.resolve

    def fake_resolve(self: Path, *args: object, **kwargs: object) -> Path:
        return resolved if self == lexical else real_resolve(self, *args, **kwargs)

    monkeypatch.setattr(recursion_guard.Path, "cwd", classmethod(lambda cls: lexical))
    monkeypatch.setattr(recursion_guard.Path, "resolve", fake_resolve)
    monkeypatch.setattr(recursion_guard, "_candidate_worktree_roots", lambda *a, **k: [])
    for name in (recursion_guard.DEPTH_ENV, recursion_guard.ALLOW_WORKTREE_HOST_ENV,
                 recursion_guard.WORKTREE_ROOT_ENV):
        monkeypatch.delenv(name, raising=False)

    reason = recursion_guard.check_recursion_guard()
    assert reason is not None and "worker worktree" in reason


def test_mcp_server_reexports_the_canonical_guard_functions() -> None:
    from oh_bros import mcp_server, recursion_guard

    assert mcp_server.check_recursion_guard is recursion_guard.check_recursion_guard
    assert mcp_server._check_recursion_guard is recursion_guard._check_recursion_guard
    assert mcp_server._cwd_inside_worker_worktree is recursion_guard._cwd_inside_worker_worktree
