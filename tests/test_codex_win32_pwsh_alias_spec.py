"""Frozen RED spec for the WindowsApps ``pwsh.exe`` App Execution Alias bug.

Codex native sandboxes resolve ``pwsh.exe`` from the WindowsApps App Execution Alias,
which lacks restricted-token RX ACEs and trips ``SANDBOX_BROKEN``. Codex >= 0.177
honors ``CODEX_POWERSHELL_PATH``. WindowsApps must stay on ``PATH`` for
``python.exe`` / ``py.exe`` / ``pip.exe``. ``[features] prefer_mxc = true`` must not
force ``windows.sandbox="unelevated"`` on proxy-marker drift unless unelevated mode
is explicitly requested.
"""

from __future__ import annotations

import importlib
import os
import platform
import sys
from pathlib import Path

import pytest

from oh_bros.adapters.base import InvocationSpec
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED

_SEP = ";"
_UNELEVATED = 'windows.sandbox="unelevated"'
_ISOLATED = (
    "CODEX_HOME", "CODEX_POWERSHELL_PATH", "PATH", "ProgramFiles", "ProgramW6432",
    "SystemRoot", "WINDIR", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
    "OH_BROS_CODEX_FORCE_UNELEVATED",
)
_NATIVE = (
    (AccessMode.READ_ONLY, SANDBOX_NATIVE, "read-only"),
    (AccessMode.WRITE, SANDBOX_NATIVE, "workspace-write"),
)
_REPLACE_CASES = (
    "later-pwsh", "quoted-windowsapps", "mixed-path-key", "program-files",
    "program-w6432", "path-powershell", "system-root", "windir", "no-replacement",
)
_GUARD_CASES = (
    "non-windowsapps-first", "windowsapps-python-only", "explicit-env-upper",
    "explicit-env-lower", "explicit-override-upper", "explicit-override-lower",
    "linux", "darwin", "unconfined",
)


@pytest.fixture(autouse=True)
def isolate_host_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "codex-home"
    (home / ".sandbox").mkdir(parents=True)
    wanted = {name.upper() for name in _ISOLATED}
    for key in list(os.environ):
        if key.upper() in wanted:
            monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("CODEX_HOME", str(home))
    return home


def _force_platform(monkeypatch: pytest.MonkeyPatch, sys_platform: str, system_name: str) -> None:
    monkeypatch.setattr(sys, "platform", sys_platform)
    monkeypatch.setattr(platform, "system", lambda: system_name)
    module = importlib.import_module("oh_bros.adapters.codex")
    for attribute in ("IS_WINDOWS", "_IS_WINDOWS"):
        if isinstance(getattr(module, attribute, None), bool):
            monkeypatch.setattr(module, attribute, system_name == "Windows")


def _agent() -> AgentRecord:
    return AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai",
        family="openai", selected_binary=sys.executable, version="1.2.3",
        capabilities=["code_read", "code_write"], default_model="default",
    )


def _invoke(
    tmp_path: Path, *, resume: bool, access: AccessMode = AccessMode.READ_ONLY,
    sandbox_mode: str = SANDBOX_NATIVE, env_overrides: dict[str, str] | None = None,
    force_unelevated: bool = False,
) -> InvocationSpec:
    before = dict(os.environ)
    spec = CodexAdapter().build_invocation(
        agent=_agent(), brief=TaskBrief(goal="Inspect the fixture", access=access),
        prompt_text="Inspect the fixture", cwd=tmp_path, attempt_dir=tmp_path,
        model=None, effort=None, resume_session_id="session-1" if resume else None,
        fallback_write_sandbox=True, sandbox_mode=sandbox_mode,
        env_overrides=env_overrides, force_unelevated=force_unelevated,
    )
    assert dict(os.environ) == before, "build_invocation must not mutate host os.environ"
    return spec


def _touch(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")
    return path


def _join(*entries: str) -> str:
    return _SEP.join(entries)


def _entries(value: str) -> list[str]:
    items: list[str] = []
    current: list[str] = []
    in_quotes = False
    for char in value:
        if char == '"':
            in_quotes = not in_quotes
            continue
        if char == _SEP and not in_quotes:
            item = "".join(current).strip()
            if item:
                items.append(item)
            current = []
            continue
        current.append(char)
    item = "".join(current).strip()
    if item:
        items.append(item)
    return items


def _keys(env: dict[str, str], name: str) -> list[str]:
    return [key for key in env if key.upper() == name.upper()]


def _set_path(monkeypatch: pytest.MonkeyPatch, value: str, *, key: str = "PATH") -> None:
    for existing in list(os.environ):
        if existing.upper() == "PATH":
            monkeypatch.delenv(existing, raising=False)
    monkeypatch.setenv(key, value)


def _patch_codex_environ(
    monkeypatch: pytest.MonkeyPatch, updates: dict[str, str], *, drop_upper: tuple[str, ...] = (),
) -> None:
    """Install a plain dict so mixed-case keys survive Windows ``os.environ`` uppercasing."""
    fake = dict(os.environ)
    drop = {name.upper() for name in drop_upper}
    for existing in list(fake):
        if existing.upper() in drop:
            fake.pop(existing)
    fake.update(updates)
    monkeypatch.setattr(importlib.import_module("oh_bros.adapters.codex").os, "environ", fake)


def _config_values(argv: list[str]) -> list[str]:
    return [argv[index + 1] for index, token in enumerate(argv[:-1]) if token == "-c"]


def _assert_sandbox(spec: InvocationSpec, *, resume: bool, expected: str) -> None:
    assert isinstance(spec.argv, list)
    if resume:
        assert f'sandbox_mode="{expected}"' in _config_values(spec.argv)
    else:
        assert spec.argv[spec.argv.index("-s") + 1] == expected
    if expected != "danger-full-access":
        assert 'sandbox_mode="danger-full-access"' not in _config_values(spec.argv)


def _path_pair(env: dict[str, str]) -> tuple[str, str]:
    keys = _keys(env, "PATH")
    assert len(keys) == 1, f"PATH/Path keys must not be duplicated: {keys!r}"
    return keys[0], env[keys[0]]


def _assert_ps(spec: InvocationSpec, expected: Path | None) -> None:
    keys = _keys(spec.env, "CODEX_POWERSHELL_PATH")
    if expected is None:
        assert keys == []
        return
    assert keys == ["CODEX_POWERSHELL_PATH"], f"expected one canonical key, got {keys!r}"
    assert Path(spec.env["CODEX_POWERSHELL_PATH"]) == expected


def _assert_note(spec: InvocationSpec) -> None:
    matching = [note for note in spec.notes if "CODEX_POWERSHELL_PATH" in note and "WindowsApps" in note]
    assert matching, f"missing WindowsApps CODEX_POWERSHELL_PATH audit note: {spec.notes!r}"
    assert all("unelevated" not in note.casefold() for note in matching)


def _windowsapps(tmp_path: Path) -> Path:
    return tmp_path / "Users" / "sandbox" / "AppData" / "Local" / "Microsoft" / "WindowsApps"


def _prepare_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str,
) -> tuple[str, str, Path | None, bool]:
    _force_platform(monkeypatch, "win32", "Windows")
    windowsapps = _windowsapps(tmp_path)
    _touch(windowsapps / "pwsh.exe")
    _touch(windowsapps / "python.exe")
    _touch(windowsapps / "powershell.exe")
    later_dir = tmp_path / "tools" / "PowerShell" / "7"
    later_pwsh = _touch(later_dir / "pwsh.exe")
    path_ps_dir = tmp_path / "WindowsPowerShell" / "on-path"
    path_ps = _touch(path_ps_dir / "powershell.exe")
    path_key = "PATH"
    prepend = False
    expected: Path | None
    if case == "later-pwsh":
        original = _join(str(windowsapps), str(later_dir))
        expected, prepend = later_pwsh, True
    elif case == "quoted-windowsapps":
        original = _join(f'"{windowsapps}"', str(later_dir))
        expected, prepend = later_pwsh, True
    elif case == "mixed-path-key":
        original = _join(str(windowsapps), str(later_dir))
        expected, prepend, path_key = later_pwsh, True, "Path"
    elif case in {"program-files", "program-w6432"}:
        original = _join(str(windowsapps), str(tmp_path / "empty-bin"))
        root = tmp_path / ("Program Files" if case == "program-files" else "Program Files W6432")
        expected = _touch(root / "PowerShell" / "7" / "pwsh.exe")
        monkeypatch.setenv("ProgramFiles" if case == "program-files" else "ProgramW6432", str(root))
        prepend = True
    elif case == "path-powershell":
        original = _join(str(windowsapps), str(path_ps_dir))
        expected = path_ps
    elif case in {"system-root", "windir"}:
        original = _join(str(windowsapps))
        root = tmp_path / ("Windows" if case == "system-root" else "WinDirRoot")
        expected = _touch(root / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe")
        monkeypatch.setenv("SystemRoot" if case == "system-root" else "WINDIR", str(root))
    else:
        original = _join(str(windowsapps))
        expected = None
    _set_path(monkeypatch, original, key=path_key)
    if path_key == "Path":
        _patch_codex_environ(monkeypatch, {"Path": original}, drop_upper=("PATH",))
    return original, path_key, expected, prepend


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize(("access", "sandbox_mode", "expected_sandbox"), _NATIVE, ids=["read-only", "workspace-write"])
@pytest.mark.parametrize("case", _REPLACE_CASES)
def test_windows_native_windowsapps_pwsh_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool,
    access: AccessMode, sandbox_mode: str, expected_sandbox: str, case: str,
) -> None:
    original, path_key, expected, prepend = _prepare_replace(tmp_path, monkeypatch, case)
    spec = _invoke(tmp_path, resume=resume, access=access, sandbox_mode=sandbox_mode)
    _assert_ps(spec, expected)
    key, value = _path_pair(spec.env)
    if path_key == "Path":
        assert key == "Path"
    if expected is None:
        assert value == original
    elif prepend:
        assert Path(_entries(value)[0]) == expected.parent
        assert original in value
    else:
        assert value == original
    if expected is not None:
        _assert_note(spec)
    assert any("WindowsApps" in entry for entry in _entries(value))
    _assert_sandbox(spec, resume=resume, expected=expected_sandbox)


def _prepare_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, guard: str,
) -> tuple[str, dict[str, str] | None, AccessMode, str, str]:
    windowsapps = _windowsapps(tmp_path)
    later_dir = tmp_path / "tools" / "PowerShell" / "7"
    _touch(later_dir / "pwsh.exe")
    access, sandbox_mode, expected_sandbox = AccessMode.READ_ONLY, SANDBOX_NATIVE, "read-only"
    env_overrides = None
    if guard == "windowsapps-python-only":
        _touch(windowsapps / "python.exe")
        original = _join(str(windowsapps))
        _force_platform(monkeypatch, "win32", "Windows")
    elif guard == "non-windowsapps-first":
        _touch(windowsapps / "pwsh.exe")
        original = _join(str(later_dir), str(windowsapps))
        _force_platform(monkeypatch, "win32", "Windows")
    elif guard.startswith("explicit-"):
        _touch(windowsapps / "pwsh.exe")
        original = _join(str(windowsapps), str(later_dir))
        _force_platform(monkeypatch, "win32", "Windows")
        key = "CODEX_POWERSHELL_PATH" if guard.endswith("upper") else "codex_powershell_path"
        explicit = str(tmp_path / "custom" / "pwsh.exe")
        if "override" in guard:
            env_overrides = {key: explicit}
        else:
            monkeypatch.setenv(key, explicit)
    elif guard in {"linux", "darwin"}:
        _touch(windowsapps / "pwsh.exe")
        original = _join(str(windowsapps), str(later_dir))
        _force_platform(monkeypatch, guard, "Linux" if guard == "linux" else "Darwin")
    else:
        _touch(windowsapps / "pwsh.exe")
        original = _join(str(windowsapps), str(later_dir))
        _force_platform(monkeypatch, "win32", "Windows")
        access, sandbox_mode, expected_sandbox = AccessMode.WRITE, SANDBOX_WORKTREE_UNCONFINED, "danger-full-access"
    _set_path(monkeypatch, original)
    return original, env_overrides, access, sandbox_mode, expected_sandbox


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("guard", _GUARD_CASES)
def test_powershell_path_noop_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, guard: str,
) -> None:
    original, env_overrides, access, sandbox_mode, expected_sandbox = _prepare_guard(tmp_path, monkeypatch, guard)
    spec = _invoke(tmp_path, resume=resume, access=access, sandbox_mode=sandbox_mode, env_overrides=env_overrides)
    if guard.startswith("explicit-"):
        keys = _keys(spec.env, "CODEX_POWERSHELL_PATH")
        assert len(keys) == 1
        assert spec.env[keys[0]] == str(tmp_path / "custom" / "pwsh.exe")
    else:
        _assert_ps(spec, None)
    _, value = _path_pair(spec.env)
    assert value == original
    _assert_sandbox(spec, resume=resume, expected=expected_sandbox)


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("blank", ["", "   ", "\t"])
@pytest.mark.parametrize(
    ("source", "key"),
    [
        ("env", "CODEX_POWERSHELL_PATH"),
        ("env", "codex_powershell_path"),
        ("override", "CODEX_POWERSHELL_PATH"),
        ("override", "codex_powershell_path"),
    ],
)
def test_blank_codex_powershell_path_is_replaced_with_canonical_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, blank: str, source: str, key: str,
) -> None:
    original, _, expected, _ = _prepare_replace(tmp_path, monkeypatch, "later-pwsh")
    env_overrides = None
    if source == "override":
        env_overrides = {key: blank}
    else:
        monkeypatch.setenv(key, blank)
        if key != key.upper():
            _patch_codex_environ(monkeypatch, {key: blank}, drop_upper=("CODEX_POWERSHELL_PATH",))
    spec = _invoke(tmp_path, resume=resume, env_overrides=env_overrides)
    _assert_ps(spec, expected)
    _, value = _path_pair(spec.env)
    assert expected is not None
    assert Path(_entries(value)[0]) == expected.parent
    assert any("WindowsApps" in entry for entry in _entries(value))
    assert original in value
    _assert_sandbox(spec, resume=resume, expected="read-only")


def _prepare_mxc(
    tmp_path: Path, home: Path, monkeypatch: pytest.MonkeyPatch, *,
    prefer_mxc: bool | None = None, windows_sandbox: str = "elevated",
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    _set_path(monkeypatch, _join(str(tmp_path / "safe-bin")))
    body = f'[windows]\nsandbox = "{windows_sandbox}"\n'
    if prefer_mxc is not None:
        body += f"[features]\nprefer_mxc = {'true' if prefer_mxc else 'false'}\n"
    (home / "config.toml").write_text(body, encoding="utf-8")
    (home / ".sandbox" / "setup_marker.json").unlink(missing_ok=True)
    url = "http://127.0.0.1:17890"
    for proxy_key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.setenv(proxy_key, url)


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("mxc_mode", ["prefer_mxc", "windows-mxc"])
def test_prefer_mxc_skips_unelevated_override_on_proxy_marker_drift(
    tmp_path: Path, isolate_host_env: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, mxc_mode: str,
) -> None:
    if mxc_mode == "windows-mxc":
        _prepare_mxc(tmp_path, isolate_host_env, monkeypatch, windows_sandbox="mxc")
    else:
        _prepare_mxc(tmp_path, isolate_host_env, monkeypatch, prefer_mxc=True)
    spec = _invoke(tmp_path, resume=resume)
    assert isinstance(spec.argv, list)
    assert _UNELEVATED not in _config_values(spec.argv)
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("force_via", ["flag", "env"])
def test_prefer_mxc_still_honors_explicit_force_unelevated(
    tmp_path: Path, isolate_host_env: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, force_via: str,
) -> None:
    _prepare_mxc(tmp_path, isolate_host_env, monkeypatch, prefer_mxc=True)
    if force_via == "env":
        monkeypatch.setenv("OH_BROS_CODEX_FORCE_UNELEVATED", "1")
    spec = _invoke(tmp_path, resume=resume, force_unelevated=force_via == "flag")
    assert isinstance(spec.argv, list)
    assert _config_values(spec.argv).count(_UNELEVATED) == 1
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_prefer_mxc_false_still_forces_unelevated_on_proxy_marker_drift(
    tmp_path: Path, isolate_host_env: Path, monkeypatch: pytest.MonkeyPatch, resume: bool,
) -> None:
    _prepare_mxc(tmp_path, isolate_host_env, monkeypatch, prefer_mxc=False)
    spec = _invoke(tmp_path, resume=resume)
    assert isinstance(spec.argv, list)
    assert _config_values(spec.argv).count(_UNELEVATED) == 1
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("has_absolute", [True, False], ids=["absolute-later", "no-absolute"])
def test_relative_path_entry_is_skipped_for_powershell_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, has_absolute: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    monkeypatch.chdir(tmp_path)
    windowsapps = _windowsapps(tmp_path)
    _touch(windowsapps / "pwsh.exe")
    _touch(tmp_path / "tools" / "pwsh.exe")
    later_dir = tmp_path / "abs-tools" / "PowerShell" / "7"
    later_pwsh = _touch(later_dir / "pwsh.exe") if has_absolute else None
    path_parts = ["tools", str(windowsapps)]
    if has_absolute:
        path_parts.append(str(later_dir))
    original = _join(*path_parts)
    _set_path(monkeypatch, original)
    spec = _invoke(tmp_path, resume=resume)
    _, value = _path_pair(spec.env)
    if later_pwsh is None:
        _assert_ps(spec, None)
        assert value == original
    else:
        _assert_ps(spec, later_pwsh)
        assert Path(_entries(value)[0]) == later_pwsh.parent
        assert original in value
        _assert_note(spec)
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("alias_role", ["first-pwsh", "replacement"])
def test_realpath_windowsapps_candidate_is_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool, alias_role: str,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    windowsapps = _windowsapps(tmp_path)
    _touch(windowsapps / "pwsh.exe")
    alias_dir = tmp_path / "alias-bin"
    _touch(alias_dir / "pwsh.exe")
    later_dir = tmp_path / "tools" / "PowerShell" / "7"
    later_pwsh = _touch(later_dir / "pwsh.exe")
    original = (
        _join(str(alias_dir), str(later_dir))
        if alias_role == "first-pwsh"
        else _join(str(windowsapps), str(alias_dir), str(later_dir))
    )
    _set_path(monkeypatch, original)
    real_realpath = os.path.realpath

    def _realpath(path: str | os.PathLike[str]) -> str:
        resolved = Path(path)
        if resolved == alias_dir or alias_dir in resolved.parents:
            return str(windowsapps / resolved.relative_to(alias_dir))
        return real_realpath(path)

    monkeypatch.setattr(importlib.import_module("oh_bros.adapters.codex").os.path, "realpath", _realpath)
    spec = _invoke(tmp_path, resume=resume)
    _assert_ps(spec, later_pwsh)
    _, value = _path_pair(spec.env)
    assert Path(_entries(value)[0]) == later_pwsh.parent
    assert original in value
    _assert_note(spec)
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_program_files_override_cannot_hijack_powershell_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    windowsapps = _windowsapps(tmp_path)
    _touch(windowsapps / "pwsh.exe")
    trusted = tmp_path / "TrustedProgramFiles"
    trusted_pwsh = _touch(trusted / "PowerShell" / "7" / "pwsh.exe")
    alt_root = tmp_path / "AltProgramFiles"
    _touch(alt_root / "PowerShell" / "7" / "pwsh.exe")
    original = _join(str(windowsapps))
    _set_path(monkeypatch, original)
    monkeypatch.setenv("ProgramFiles", str(trusted))
    spec = _invoke(tmp_path, resume=resume, env_overrides={"ProgramFiles": str(alt_root)})
    _assert_ps(spec, trusted_pwsh)
    _, value = _path_pair(spec.env)
    assert Path(_entries(value)[0]) == trusted_pwsh.parent
    assert str(alt_root) not in value
    assert str(alt_root) not in spec.env.get("CODEX_POWERSHELL_PATH", "")
    assert original in value
    _assert_note(spec)
    _assert_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_quoted_path_entry_with_semicolon_is_parsed_and_requoted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, resume: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    windowsapps = _windowsapps(tmp_path)
    _touch(windowsapps / "pwsh.exe")
    semi_dir = tmp_path / "tools" / "A;B"
    semi_pwsh = _touch(semi_dir / "pwsh.exe")
    original = _join(str(windowsapps), f'"{semi_dir}"')
    _set_path(monkeypatch, original)
    spec = _invoke(tmp_path, resume=resume)
    _assert_ps(spec, semi_pwsh)
    _, value = _path_pair(spec.env)
    assert value.startswith(f'"{semi_dir}"')
    assert Path(_entries(value)[0]) == semi_dir
    assert original in value
    _assert_note(spec)
    _assert_sandbox(spec, resume=resume, expected="read-only")
