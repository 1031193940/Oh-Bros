"""Cold-start P0-4 contract: lightweight paths, hook shim fast path, host-family leaf."""

from __future__ import annotations

import io
import json
import os
import runpy
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SHIM = ROOT / "src/oh_bros/assets/plugin/hook_shim.py"


def test_hook_shim_fast_path_runs_in_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PYTHONPATH", raising=False)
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


def test_hook_shim_ignores_pythonpath_threading_shadow(tmp_path: Path) -> None:
    poison = tmp_path / "poison"
    poison.mkdir()
    marker = tmp_path / "poison-threading.marker"
    (poison / "threading.py").write_text(
        "from pathlib import Path\n"
        f"Path({str(marker)!r}).write_text('poisoned', encoding='utf-8')\n"
        "raise RuntimeError('poisoned threading imported')\n",
        encoding="utf-8",
    )
    proc = subprocess.run(
        [sys.executable, str(SHIM), sys.executable, "pre-tool"],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(poison)},
        input=json.dumps(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}
        ),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["decision"] == "deny"
    assert not marker.exists()


def test_hook_shim_embedded_runpy_preserves_host_sys_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    poison = tmp_path / "poison"
    poison.mkdir()
    marker = tmp_path / "embedded-poison.marker"
    (poison / "threading.py").write_text(
        "from pathlib import Path\n"
        f"Path({str(marker)!r}).write_text('poisoned', encoding='utf-8')\n"
        "raise RuntimeError('poisoned threading imported')\n",
        encoding="utf-8",
    )
    direct = subprocess.run(
        [sys.executable, str(SHIM), sys.executable, "pre-tool"],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(poison)},
        input=json.dumps(
            {"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}
        ),
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert direct.returncode == 0, direct.stderr
    assert json.loads(direct.stdout)["decision"] == "deny"
    assert not marker.exists()

    monkeypatch.setattr(sys, "argv", [str(SHIM), sys.executable, "pre-tool"])
    monkeypatch.setattr(
        sys, "orig_argv", [sys.executable, "-m", "pytest", str(ROOT)], raising=False
    )
    monkeypatch.setenv("PYTHONPATH", str(poison))
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(b"{}"), encoding="utf-8"))
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(io.BytesIO(), encoding="utf-8"))

    def _fake_run(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess(args, 0, stdout=b'{"decision": "ask"}\n')

    monkeypatch.setattr(subprocess, "run", _fake_run)
    before = list(sys.path)
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(str(SHIM), run_name="__main__")
    assert exit_info.value.code in (0, None)
    assert sys.path == before
    assert not marker.exists()


@pytest.mark.skipif(os.name == "nt", reason="POSIX venv interpreters are symlinks to a shared base")
def test_hook_shim_does_not_run_in_process_for_distinct_symlinked_venvs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    venv_a, venv_b = tmp_path / "venv-a" / "bin", tmp_path / "venv-b" / "bin"
    for bindir in (venv_a, venv_b):
        bindir.mkdir(parents=True)
        (bindir / "python").symlink_to(sys.executable)
    monkeypatch.setattr(sys, "executable", str(venv_a / "python"))
    command = [str(venv_b / "python"), "-m", "oh_bros.hooks_cmd", "pre-tool"]
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, str(SHIM), *command], raising=False)
    namespace = runpy.run_path(str(SHIM))

    def _unexpected_in_process(*args: object, **kwargs: object) -> None:
        raise AssertionError("distinct symlinked venvs must not share the in-process fast path")

    monkeypatch.setitem(namespace, "_run_in_process", _unexpected_in_process)
    assert namespace["_try_in_process"](command, "pre-tool", b"{}", 4) is None


def test_hook_shim_sanitized_sys_path_strips_shim_dir_cwd_and_pythonpath(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cwd = tmp_path / "repo"
    cwd.mkdir()
    shim_dir = SHIM.parent
    pythonpath_dir = tmp_path / "pythonpath-site"
    outside = tmp_path.parent / "outside-p0-hooks-site"
    monkeypatch.chdir(cwd)
    monkeypatch.setenv("PYTHONPATH", str(pythonpath_dir))
    namespace = runpy.run_path(str(SHIM))
    entries = [
        "", ".", "relative-site", str(cwd), str(cwd / "src"), str(shim_dir), str(pythonpath_dir), str(outside),
    ]
    monkeypatch.setattr(sys, "path", entries)
    assert namespace["_sanitized_sys_path"]() == [str(outside)]


def test_hook_shim_boot_filter_excludes_pythonpath_nested_under_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert "from __future__ import annotations" not in SHIM.read_text(encoding="utf-8")
    prefix, outside = tmp_path / "prefix", tmp_path / "outside"
    nested = prefix / "nested"
    nested.mkdir(parents=True)
    outside.mkdir()
    for attr in ("prefix", "base_prefix", "exec_prefix", "base_exec_prefix"):
        monkeypatch.setattr(sys, attr, str(prefix))
    monkeypatch.setenv("PYTHONPATH", str(nested))
    namespace = runpy.run_path(str(SHIM))
    # `nt.environ`/`posix.environ` is the startup snapshot the shim reads before `os` exists.
    monkeypatch.setitem(namespace["_os_builtin"].environ, "PYTHONPATH", str(nested))
    entries = ["", ".", "relative", str(nested), str(prefix), str(outside)]
    assert namespace["_boot_safe_sys_path"](entries) == [str(prefix)]


def test_hook_shim_boot_filter_reads_bytes_pythonpath_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # POSIX `posix.environ` exposes bytes keys AND values; the boot filter must still exclude them.
    prefix, outside = tmp_path / "prefix", tmp_path / "outside"
    nested = prefix / "nested"
    nested.mkdir(parents=True)
    outside.mkdir()
    for attr in ("prefix", "base_prefix", "exec_prefix", "base_exec_prefix"):
        monkeypatch.setattr(sys, attr, str(prefix))
    namespace = runpy.run_path(str(SHIM))
    environ = namespace["_os_builtin"].environ
    monkeypatch.delitem(environ, "PYTHONPATH", raising=False)
    monkeypatch.setitem(environ, b"PYTHONPATH", os.fsencode(str(nested)))
    entries = ["", ".", "relative", str(nested), str(prefix), str(outside)]
    assert namespace["_boot_safe_sys_path"](entries) == [str(prefix)]


def test_hook_shim_boot_relative_pythonpath_and_embedded_detection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = tmp_path / "prefix"
    nested = prefix / "nested"
    nested.mkdir(parents=True)
    for attr in ("prefix", "base_prefix", "exec_prefix", "base_exec_prefix"):
        monkeypatch.setattr(sys, attr, str(prefix))
    monkeypatch.chdir(tmp_path)
    namespace = runpy.run_path(str(SHIM))
    monkeypatch.setitem(namespace["_os_builtin"].environ, "PYTHONPATH", os.path.relpath(nested, tmp_path))
    # CPython absolutizes the relative PYTHONPATH entry in `sys.path`; the boot filter must match it.
    assert namespace["_boot_safe_sys_path"]([str(nested), str(prefix)]) == [str(prefix)]
    for argv, expected in (
        ([sys.executable, "--", str(SHIM)], False),
        ([sys.executable, "--unknown-flag", str(SHIM)], False),
        ([sys.executable, str(SHIM), "extra"], False),
        ([sys.executable, "-m", "pytest"], True),
        ([sys.executable, str(ROOT / "pytest")], True),
    ):
        monkeypatch.setattr(sys, "orig_argv", argv, raising=False)
        assert namespace["_is_embedded_in_host"]() is expected


@pytest.mark.skipif(os.name != "nt", reason="Windows drive/root-relative PYTHONPATH expansion")
def test_hook_shim_boot_expands_windows_root_and_drive_relative_pythonpath(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = runpy.run_path(str(SHIM))
    monkeypatch.setattr(sys, "platform", "win32")
    nt = namespace["_os_builtin"]
    # Native `GetFullPathNameW` covers `\pkg`, per-drive `D:rel` and UNC `\deps` in one call.
    fake_native = {r"\pkg": r"D:\pkg", "D:rel": r"D:\repo\sub\rel", "E:rel": r"E:\rel", r"\deps": r"\\srv\share\deps"}
    monkeypatch.setattr(nt, "_getfullpathname", fake_native.__getitem__, raising=False)
    monkeypatch.setitem(nt.environ, "PYTHONPATH", r"\pkg;D:rel;E:rel")
    entries = namespace["_pythonpath_entries"]()
    # Every Windows relative spelling must land exactly where CPython expanded it in `sys.path`.
    assert {"/pkg", "d:/pkg", "d:rel", "d:/repo/sub/rel", "e:rel", "e:/rel"} <= entries
    # A UNC share-relative `\deps` resolves against the share root, never the process drive.
    assert namespace["_boot_abs_norm"](r"\deps") == "//srv/share/deps"

    # Lexical fallback when the C helper is unavailable still resolves root-relative entries.
    monkeypatch.delattr(nt, "_getfullpathname")
    monkeypatch.setattr(nt, "getcwd", lambda: r"D:\repo\sub")
    assert namespace["_boot_abs_norm"](r"\pkg") == "d:/pkg"


def test_hook_shim_keeps_core_stdlib_when_pythonpath_duplicates_it(tmp_path: Path) -> None:
    # A PYTHONPATH naming the stdlib must not strip it: `import json` precedes any fallback JSON.
    stdlib = Path(sys.base_prefix) / (
        "Lib" if os.name == "nt" else f"lib/python{sys.version_info.major}.{sys.version_info.minor}"
    )
    proc = subprocess.run(
        [sys.executable, str(SHIM), sys.executable, "pre-tool"], cwd=tmp_path, timeout=10,
        env={**os.environ, "PYTHONPATH": str(stdlib)}, capture_output=True, text=True,
        input=json.dumps({"toolCall": {"name": "run_command", "args": {"CommandLine": "claude -p hi"}}}),
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["decision"] == "deny"


def test_hook_shim_core_stdlib_and_origin_matching_are_exact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = tmp_path / "prefix"
    for attr in ("prefix", "base_prefix"):
        monkeypatch.setattr(sys, attr, str(prefix))
    namespace = runpy.run_path(str(SHIM))
    version_dir = f"python{sys.version_info[0]}.{sys.version_info[1]}"
    is_core = namespace["_is_core_stdlib_path"]
    assert is_core(str(prefix / "lib" / version_dir))
    assert is_core(str(prefix / f"python{sys.version_info[0]}{sys.version_info[1]}.zip"))
    with monkeypatch.context() as windows:
        windows.setattr(sys, "platform", "win32")
        assert is_core(str(prefix / "lib"))
    assert not is_core(str(prefix / "lib" / "python-tools"))  # no arbitrary `python*` prefix match
    assert not is_core(str(prefix / "lib" / "python3.99"))
    # A differently-cased path inside the CWD must still be recognized as the CWD itself.
    origin = tmp_path / "Repo" / "pkg"
    origin.mkdir(parents=True)
    monkeypatch.setattr(namespace["os"], "getcwd", lambda: str(tmp_path / "repo"))
    monkeypatch.setattr(namespace["os"].path, "normcase", str.lower)  # Windows-style comparison
    monkeypatch.setattr(
        namespace["importlib"].util, "find_spec",
        lambda name: SimpleNamespace(origin=str(origin / "__init__.py")),
    )
    assert namespace["_oh_bros_origin_is_safe"]() is False


def test_hook_shim_direct_entrypoint_parses_only_the_script_argument(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = runpy.run_path(str(SHIM))
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, "-m", "pytest", str(SHIM)], raising=False)
    assert namespace["_is_direct_entrypoint"]() is False
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, "-c", "pass", str(SHIM)], raising=False)
    assert namespace["_is_direct_entrypoint"]() is False
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, "-B", str(SHIM), "extra"], raising=False)
    assert namespace["_is_direct_entrypoint"]() is True
    # Repeated/combined short options (`-bb`, `-sE`, `-OO`) are each ONE argv token.
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, "-bb", "-sE", "-OO", str(SHIM)], raising=False)
    assert namespace["_is_direct_entrypoint"]() is True
    # Attached values are 1 token; bare `-W`/`-X` consume the following value token.
    monkeypatch.setattr(
        sys, "orig_argv", [sys.executable, "-Werror", "-Xdev", str(SHIM)], raising=False,
    )
    assert namespace["_is_direct_entrypoint"]() is True
    monkeypatch.setattr(
        sys, "orig_argv", [sys.executable, "--check-hash-based-pycs=always", str(SHIM)], raising=False,
    )
    assert namespace["_is_direct_entrypoint"]() is True
    monkeypatch.setattr(
        sys, "orig_argv", [sys.executable, "--check-hash-based-pycs", "always", str(SHIM)], raising=False,
    )
    assert namespace["_is_direct_entrypoint"]() is True
    monkeypatch.setattr(sys, "orig_argv", [sys.executable, "--unknown-flag", str(SHIM)], raising=False)
    assert namespace["_is_direct_entrypoint"]() is False


@pytest.mark.parametrize(
    ("line_count", "diff_out", "ls_files_fails", "head_state", "expected"),
    [
        (1, None, False, "valid", 51),
        (6, "2\t0\ta.py\0", True, "valid", 51),
        (1, None, False, "corrupt", 51),
        (1, None, False, "unborn-broken", 51),
    ],
)
def test_stop_line_count_fails_closed_on_git_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    line_count: int, diff_out: str | None, ls_files_fails: bool, head_state: str, expected: int,
) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "repo"
    repo.mkdir()
    source = repo / "a.py"
    source.write_text("x = 1\n" * line_count, encoding="utf-8")

    def fake_git(cwd: Path, args: list[str], *, stdin_text: str | None = None) -> subprocess.CompletedProcess[str]:
        if "diff" in args:
            if diff_out is None:
                raise subprocess.TimeoutExpired(args, 1)
            return subprocess.CompletedProcess(args, 0, diff_out, "")
        if "symbolic-ref" in args:
            return subprocess.CompletedProcess(args, 0 if head_state == "unborn-broken" else 1, "", "")
        if "rev-parse" in args and head_state != "valid":
            return subprocess.CompletedProcess(args, 1, "", "")
        if "hash-object" in args:
            return subprocess.CompletedProcess(args, 1, "", "")  # genuine unborn, broken probe
        if ls_files_fails and "ls-files" in args:
            raise subprocess.TimeoutExpired(args, 1)
        return subprocess.CompletedProcess(args, 0, "", "")
    monkeypatch.setattr(hooks_cmd, "_run_git_stop", fake_git)
    result = hooks_cmd._count_git_changed_lines([str(source)], str(repo), repo_top=repo)
    assert result > hooks_cmd._STOP_FAST_PATH_LINE_LIMIT
    assert result == expected


def test_stop_line_count_streams_bounded_and_never_rescans_on_git_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from oh_bros import hooks_cmd

    huge = tmp_path / "huge.py"
    huge.write_text("x" * (hooks_cmd._LINE_COUNT_SCAN_CAP + 1024), encoding="utf-8")
    assert hooks_cmd._count_text_lines_in_file(huge, max_lines=51) == 51  # byte cap stops a no-newline file
    assert hooks_cmd._count_text_lines_in_file(huge) == 1
    many = tmp_path / "many.py"
    many.write_text("line\n" * 100, encoding="utf-8")
    assert hooks_cmd._count_text_lines_in_file(many, max_lines=51) == 51
    assert hooks_cmd._count_text_lines_in_file(many) == 100

    repo = tmp_path / "repo"
    repo.mkdir()
    source = repo / "a.py"
    source.write_text("x = 1\n" * 4, encoding="utf-8")

    def timeout(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(["git"], 1)

    monkeypatch.setattr(hooks_cmd, "_run_git_stop", timeout)
    monkeypatch.setattr(
        hooks_cmd, "_count_text_lines_in_file",
        lambda *a, **kw: pytest.fail("a Git error must fail closed without rescanning files"),
    )
    assert hooks_cmd._count_git_changed_lines([str(source)], str(repo), repo_top=repo) == 51


@pytest.mark.skipif(shutil.which("git") is None, reason="git is required")
def test_stop_line_count_counts_staged_and_untracked_on_unborn_head(tmp_path: Path) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "unborn-repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    staged = repo / "src" / "staged.py"
    untracked = repo / "src" / "untracked.py"
    staged.parent.mkdir()
    staged.write_text("a = 1\nb = 2\nc = 3\n", encoding="utf-8")
    untracked.write_text("x = 1\ny = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "src/staged.py"], cwd=repo, check=True, capture_output=True)
    assert subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=repo, capture_output=True).returncode != 0
    assert hooks_cmd._count_git_changed_lines([str(staged), str(untracked)], str(repo)) == 5


def test_stop_line_count_counts_staged_and_untracked_on_sha256_unborn_head(
    tmp_path: Path,
) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "sha256-unborn-repo"
    repo.mkdir()
    init = subprocess.run(
        ["git", "init", "--object-format=sha256"], cwd=repo, capture_output=True, text=True
    )
    if init.returncode != 0:
        pytest.skip("host git does not support --object-format=sha256")
    staged = repo / "src" / "staged.py"
    untracked = repo / "src" / "untracked.py"
    staged.parent.mkdir()
    staged.write_text("a = 1\nb = 2\nc = 3\n", encoding="utf-8")
    untracked.write_text("x = 1\ny = 2\n", encoding="utf-8")
    subprocess.run(["git", "add", "src/staged.py"], cwd=repo, check=True, capture_output=True)
    assert subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=repo, capture_output=True).returncode != 0
    assert hooks_cmd._count_git_changed_lines([str(staged), str(untracked)], str(repo)) == 5


def test_run_git_stop_posix_preserves_cr_and_non_utf8_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from oh_bros import hooks_cmd

    captured: dict[str, object] = {}
    stdout = b"name\r\n\xff.py\r\n"
    stderr = b"\xfe"

    def fake_run(argv: list[str], **kwargs: object) -> subprocess.CompletedProcess[bytes]:
        captured.update(kwargs)
        return subprocess.CompletedProcess(argv, 0, stdout, stderr)

    monkeypatch.setattr(hooks_cmd.sys, "platform", "linux")
    if sys.getfilesystemencodeerrors() != "surrogateescape":
        # The POSIX branch is exercised on Windows too; emulate POSIX `os.fsdecode` semantics there.
        monkeypatch.setattr(hooks_cmd.os, "fsdecode", lambda raw: raw.decode("utf-8", "surrogateescape"))
    monkeypatch.setattr(hooks_cmd.subprocess, "run", fake_run)
    result = hooks_cmd._run_git_stop(tmp_path, ["status"], stdin_text="line\r\n")

    assert captured["input"] == "line\r\n".encode("utf-8")
    assert "text" not in captured and "encoding" not in captured and "errors" not in captured
    assert result.stdout == stdout.decode("utf-8", "surrogateescape") and "\r\n" in result.stdout
    assert result.stderr == stderr.decode("utf-8", "surrogateescape")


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


@pytest.mark.skipif(shutil.which("git") is None, reason="git is required")
def test_stop_line_count_diffs_symlink_leaf_at_its_own_path(tmp_path: Path) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    tracked = repo / "src" / "long.py"
    target = repo / "src" / "unchanged.py"
    tracked.parent.mkdir()
    tracked.write_text("x = 1\n" * 60, encoding="utf-8")
    target.write_text("y = 1\n", encoding="utf-8")
    git = ["git", "-c", "user.name=Spec", "-c", "user.email=test@example.invalid"]
    subprocess.run([*git, "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run([*git, "commit", "-m", "seed"], cwd=repo, check=True, capture_output=True)
    tracked.unlink()
    try:
        tracked.symlink_to(target.name)  # link leaf, never followed for the pathspec
    except OSError as exc:
        pytest.skip(f"symlink creation unavailable: {exc}")

    assert hooks_cmd._count_git_changed_lines([str(tracked)], str(repo), repo_top=repo) > 50


@pytest.mark.skipif(os.name == "nt" or shutil.which("git") is None, reason="literal backslash is a POSIX filename char")
def test_stop_line_count_preserves_literal_backslash_posix_filename(tmp_path: Path) -> None:
    from oh_bros import hooks_cmd

    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    source = repo / "src" / r"a\b.py"  # one literal filename, not a directory separator
    source.parent.mkdir()
    source.write_text("x = 1\n", encoding="utf-8")
    options = ["-c", "user.name=Spec", "-c", "user.email=spec@example.invalid", "-c", "commit.gpgsign=false"]
    subprocess.run(["git", *options, "add", "."], cwd=repo, check=True, capture_output=True)
    subprocess.run(["git", *options, "commit", "-m", "seed"], cwd=repo, check=True, capture_output=True)
    source.write_text("x = 1\n" * 60, encoding="utf-8")

    assert hooks_cmd._count_git_changed_lines([str(source)], str(repo), repo_top=repo) > 50


def test_hook_shim_posix_keeps_backslashes_and_rejects_prefix_lib(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    namespace = runpy.run_path(str(SHIM))
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(sys, "prefix", "/opt/py")
    monkeypatch.setattr(sys, "base_prefix", "/opt/py")
    monkeypatch.setattr(sys, "exec_prefix", "/opt/exec")
    monkeypatch.setattr(sys, "base_exec_prefix", "/opt/exec")
    assert namespace["_boot_norm"](r"C:\pkg\mod.py") == r"C:\pkg\mod.py"  # legal POSIX filename char
    # Absolute normalization must preserve that literal `\` instead of rewriting it to `/`.
    absolute = namespace["_boot_abs_norm"](r"C:\pkg\mod.py")
    assert absolute.endswith(r"C:\pkg\mod.py") and "/pkg/" not in absolute
    is_core = namespace["_is_core_stdlib_path"]
    version_dir = f"python{sys.version_info[0]}.{sys.version_info[1]}"
    assert is_core(f"/opt/py/lib/{version_dir}") and is_core(f"/opt/py/lib/{version_dir}/lib-dynload")
    assert is_core(f"/opt/py/lib64/{version_dir}") and is_core(f"/opt/py/lib64/{version_dir}/lib-dynload")
    assert is_core(f"/opt/exec/lib64/{version_dir}/lib-dynload")  # exec_prefix roots count too
    assert not is_core("/opt/py/lib")  # POSIX has no Windows `Lib`/`DLLs` roots
    assert not is_core("/opt/py/dlls")


def test_hook_shim_boot_collapses_posix_dot_paths_and_excludes_venv_core_stdlib(monkeypatch: pytest.MonkeyPatch) -> None:
    ns = runpy.run_path(str(SHIM))
    for attr, val in (("platform", "linux"), ("prefix", "/opt/venv"), ("exec_prefix", "/opt/venv"), ("base_prefix", "/usr"), ("base_exec_prefix", "/usr")):
        monkeypatch.setattr(sys, attr, val)
    monkeypatch.setattr(ns["_os_builtin"], "getcwd", lambda: "/usr/src/app")
    vdir = f"python{sys.version_info[0]}.{sys.version_info[1]}"
    venv_lib, base_lib = f"/opt/venv/lib/{vdir}", f"/usr/lib/{vdir}"
    monkeypatch.setitem(ns["_os_builtin"].environ, "PYTHONPATH", f".:./src:../../../tmp/evil:{venv_lib}:{base_lib}")
    assert not ns["_is_core_stdlib_path"](venv_lib) and ns["_is_core_stdlib_path"](base_lib)
    entries = ["", ".", "./src", "../../../tmp/evil", "/usr/src/app", "/usr/src/app/.", "/usr/src/app//src", "/usr/src/app/../../../tmp/evil", venv_lib, base_lib]
    assert ns["_boot_safe_sys_path"](entries) == [base_lib]


def test_hook_shim_boot_empty_pythonpath_segment_blocks_cwd(monkeypatch: pytest.MonkeyPatch) -> None:
    ns = runpy.run_path(str(SHIM))
    for attr, val in (("platform", "linux"), ("prefix", "/usr"), ("base_prefix", "/usr"), ("exec_prefix", "/usr"), ("base_exec_prefix", "/usr")):
        monkeypatch.setattr(sys, attr, val)
    monkeypatch.setattr(ns["_os_builtin"], "getcwd", lambda: "/usr/src/app")
    environ = ns["_os_builtin"].environ
    monkeypatch.delitem(environ, b"PYTHONPATH", raising=False)
    monkeypatch.setitem(environ, "PYTHONPATH", ":other")
    assert "/usr/src/app" in ns["_pythonpath_entries"]()
    assert ns["_boot_safe_sys_path"](["/usr/src/app", "/usr/lib"]) == ["/usr/lib"]
    monkeypatch.setitem(environ, "PYTHONPATH", "other:")
    assert "/usr/src/app" in ns["_pythonpath_entries"]()
    monkeypatch.setitem(environ, "PYTHONPATH", "")
    assert "/usr/src/app" not in ns["_pythonpath_entries"]()


def test_host_family_reexports_match_the_leaf_module() -> None:
    from oh_bros import host_family
    from oh_bros.discovery import engine

    assert engine.infer_model_family is host_family.infer_model_family
    assert engine.resolve_host_native_family is host_family.resolve_host_native_family
