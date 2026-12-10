"""Cold-start P0-4 contract: lightweight paths, hook shim fast path, host-family leaf."""

from __future__ import annotations

import io
import json
import os
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SHIM = ROOT / "src/oh_bros/assets/plugin/hook_shim.py"
MIRRORED_SHIM = ROOT / "plugins/oh-bros/hook_shim.py"


def test_hook_shim_fast_path_runs_in_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    payload = json.dumps(
        {"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}
    ).encode("utf-8")
    captured = io.BytesIO()
    stdout = io.TextIOWrapper(captured, encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(payload), encoding="utf-8"))
    monkeypatch.setattr(sys, "stdout", stdout)
    monkeypatch.setattr(sys, "argv", [str(SHIM), sys.executable, "pre-tool"])
    # ``runpy`` is an embedded import; simulate the shim's own process entrypoint so the
    # direct-entrypoint guard exercises the same-interpreter fast path.
    monkeypatch.setattr(
        sys,
        "orig_argv",
        [sys.executable, str(SHIM), sys.executable, "pre-tool"],
        raising=False,
    )

    def _unexpected_subprocess(*args: object, **kwargs: object) -> None:
        raise AssertionError("same-interpreter shim fast path must not spawn a subprocess")

    monkeypatch.setattr(subprocess, "run", _unexpected_subprocess)
    namespace = runpy.run_path(str(SHIM))
    assert namespace["main"]() == 0
    stdout.flush()
    assert json.loads(captured.getvalue())["decision"] == "deny"


def test_hook_shim_blocks_cwd_and_pythonpath_package_hijack(tmp_path: Path) -> None:
    evil_cwd = tmp_path / "untrusted_repo"
    evil_abs = tmp_path / "evil_abs_pypath"
    marker = tmp_path / "hijacked.marker"
    for base in (evil_cwd, evil_abs):
        evil_pkg = base / "oh_bros"
        evil_pkg.mkdir(parents=True)
        (evil_pkg / "__init__.py").write_text("", encoding="utf-8")
        (evil_pkg / "hooks_cmd.py").write_text(
            "from pathlib import Path\n"
            f"Path({str(marker)!r}).write_text('hijacked', encoding='utf-8')\n"
            "raise RuntimeError('untrusted oh_bros package imported')\n",
            encoding="utf-8",
        )

    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(["", ".", "./evil", str(evil_abs.resolve())]),
    }
    proc = subprocess.run(
        [sys.executable, str(SHIM), sys.executable, "pre-tool"],
        cwd=evil_cwd,
        env=env,
        input=json.dumps(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}
        ),
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    out = json.loads(proc.stdout)
    assert out.get("hijacked") is None
    assert out["decision"] == "deny"
    assert not marker.exists()


def test_hook_shim_sources_are_byte_identical() -> None:
    assert SHIM.read_bytes() == MIRRORED_SHIM.read_bytes()


def test_hooks_cmd_cold_import_avoids_heavy_modules(tmp_path: Path) -> None:
    script = (
        "import sys\n"
        "import oh_bros.hooks_cmd\n"
        "from oh_bros.paths import resolve_paths\n"
        "resolve_paths()\n"
        "for name in ('yaml', 'pydantic', 'platform', 'oh_bros.discovery.engine'):\n"
        "    assert name not in sys.modules, name\n"
    )
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    subprocess.run(
        [sys.executable, "-B", "-c", script],
        cwd=tmp_path,
        env=env,
        check=True,
        timeout=15,
    )


def test_resolve_paths_tolerates_synthetic_platform(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import paths as paths_mod

    platformdirs = pytest.importorskip("platformdirs")

    def unavailable(*args: object, **kwargs: object) -> str:
        raise NotImplementedError

    # A stale platformdirs backend imported for the real OS raises NotImplementedError
    # once ``sys.platform`` is synthetic; pin that behavior on every host.
    for name in ("user_data_dir", "user_config_dir", "user_cache_dir"):
        monkeypatch.setattr(platformdirs, name, unavailable)
    for key in (
        "OH_BROS_DATA_DIR",
        "PLUGIN_DATA",
        "OH_BROS_CONFIG_DIR",
        "OH_BROS_CACHE_DIR",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setattr(sys, "platform", "other-platform")

    fallback = tmp_path / ".oh-bros"
    resolved = paths_mod.resolve_paths()
    assert (resolved.data_dir, resolved.config_dir, resolved.cache_dir) == (
        fallback / "data",
        fallback / "config",
        fallback / "cache",
    )

    explicit = tmp_path / "explicit-data"
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(explicit))
    assert paths_mod.resolve_paths().data_dir == explicit.resolve()


def test_resolve_paths_honors_overrides_before_platform_defaults(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import paths as paths_mod

    expected = {
        "OH_BROS_DATA_DIR": tmp_path / "data",
        "OH_BROS_CONFIG_DIR": tmp_path / "config",
        "OH_BROS_CACHE_DIR": tmp_path / "cache",
    }
    for key, value in expected.items():
        monkeypatch.setenv(key, str(value))
    monkeypatch.delenv("PLUGIN_DATA", raising=False)
    monkeypatch.setattr(sys, "platform", "other-platform")
    # Importing platformdirs for an overridden directory would fail this test.
    monkeypatch.setitem(sys.modules, "platformdirs", None)

    resolved = paths_mod.resolve_paths()
    assert resolved.data_dir == expected["OH_BROS_DATA_DIR"].resolve()
    assert resolved.config_dir == expected["OH_BROS_CONFIG_DIR"].resolve()
    assert resolved.cache_dir == expected["OH_BROS_CACHE_DIR"].resolve()


def test_stop_git_line_count_reuses_resolved_repo_top(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "repo"
    source = repo / "src" / "a.py"
    source.parent.mkdir(parents=True)
    source.write_text("x\n", encoding="utf-8")
    calls: list[list[str]] = []

    def fake_git(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        if "rev-parse" in args:
            raise AssertionError("the Stop fast path must reuse the discovered repo top")
        if "diff" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "1\t2\tsrc/a.py\0", "")
        if "ls-files" in args:
            return subprocess.CompletedProcess(["git", *args], 0, "src/a.py\0", "")
        raise AssertionError(f"unexpected git invocation: {args}")

    monkeypatch.setattr(hooks_cmd, "_run_git_stop", fake_git)
    assert hooks_cmd._count_git_changed_lines([str(source)], str(repo), repo_top=repo) == 3
    assert calls and not any("rev-parse" in args for args in calls)


def test_host_family_reexports_match_the_leaf_module() -> None:
    from oh_bros import host_family
    from oh_bros.discovery import engine

    assert engine.infer_model_family is host_family.infer_model_family
    assert engine.resolve_host_native_family is host_family.resolve_host_native_family
