"""Frozen RED spec for headless Windows Codex sandbox hardening.

These tests lock the contracts that keep ``codex exec`` headless runs from hanging in
Codex's elevated Windows firewall setup path, and that keep Desktop notify hooks out
of headless invocations:

- On Windows, native-sandbox Codex invocations force ``windows.sandbox="unelevated"``
  only when ``config.toml`` opts into the elevated sandbox and the effective loopback
  proxy ports disagree with ``.sandbox/setup_marker.json`` (including a missing or
  malformed marker).
- The forced Windows sandbox never changes the task sandbox: read-only stays
  ``read-only``, native write stays ``workspace-write``, and unconfined write stays
  ``danger-full-access`` without the Windows override.
- ``-c notify=[]`` is present on both fresh and resumed invocations on every platform.
- The Codex probe timeout is large enough for a cold Windows startup.
- The firewall-setup signatures are detected without the policy module self-matching.

Only baseline symbols are imported at module import time so collection stays clean
while the new behavior fails deterministically RED until the production fix lands.
"""

from __future__ import annotations

import importlib
import json
import platform
import sys
from pathlib import Path

import pytest

from oh_bros.adapters.base import InvocationSpec
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.contracts import AccessMode, AgentRecord, TaskBrief
from oh_bros.discovery.engine import _PROBE_TIMEOUTS
from oh_bros.execution import sandbox_policy
from oh_bros.execution.sandbox_policy import (
    SANDBOX_NATIVE,
    SANDBOX_WORKTREE_UNCONFINED,
    detect_sandbox_error_signature,
)

_PROXY_KEYS = (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
)
_WINDOWS_UNELEVATED = 'windows.sandbox="unelevated"'
_FIREWALL_SETUP_TAG = "codex_windows_firewall_setup_required"


@pytest.fixture()
def codex_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate Codex state and remove host proxy variables that could influence the case."""
    home = tmp_path / "codex-home"
    (home / ".sandbox").mkdir(parents=True)
    monkeypatch.setenv("CODEX_HOME", str(home))
    for key in _PROXY_KEYS:
        monkeypatch.delenv(key, raising=False)
    return home


def _force_platform(monkeypatch: pytest.MonkeyPatch, sys_platform: str, system_name: str) -> None:
    """Patch every platform signal used by this codebase, without switching pathlib flavours."""
    monkeypatch.setattr(sys, "platform", sys_platform)
    monkeypatch.setattr(platform, "system", lambda: system_name)
    codex_module = importlib.import_module("oh_bros.adapters.codex")
    for attribute in ("IS_WINDOWS", "_IS_WINDOWS"):
        if isinstance(getattr(codex_module, attribute, None), bool):
            monkeypatch.setattr(codex_module, attribute, system_name == "Windows")


def _agent() -> AgentRecord:
    return AgentRecord(
        agent_id="codex",
        adapter="codex",
        display_name="Codex",
        vendor="openai",
        family="openai",
        selected_binary=sys.executable,
        version="1.2.3",
        capabilities=["code_read", "code_write"],
        default_model="default",
    )


def _invoke(
    tmp_path: Path,
    *,
    resume: bool,
    access: AccessMode = AccessMode.READ_ONLY,
    sandbox_mode: str = SANDBOX_NATIVE,
) -> InvocationSpec:
    return CodexAdapter().build_invocation(
        agent=_agent(),
        brief=TaskBrief(goal="Inspect the fixture", access=access),
        prompt_text="Inspect the fixture",
        cwd=tmp_path,
        attempt_dir=tmp_path,
        model=None,
        effort=None,
        resume_session_id="session-1" if resume else None,
        fallback_write_sandbox=True,
        sandbox_mode=sandbox_mode,
    )


def _config_values(argv: list[str]) -> list[str]:
    return [argv[index + 1] for index, token in enumerate(argv[:-1]) if token == "-c"]


def _write_config(codex_home: Path, windows_sandbox: str | None) -> None:
    body = "" if windows_sandbox is None else f'[windows]\nsandbox = "{windows_sandbox}"\n'
    (codex_home / "config.toml").write_text(body, encoding="utf-8")


def _write_marker(codex_home: Path, payload: object | str | None) -> None:
    marker = codex_home / ".sandbox" / "setup_marker.json"
    if payload is None:
        marker.unlink(missing_ok=True)
    elif isinstance(payload, str):
        marker.write_text(payload, encoding="utf-8")
    else:
        marker.write_text(json.dumps(payload), encoding="utf-8")


def _set_loopback_proxy(monkeypatch: pytest.MonkeyPatch, port: int) -> None:
    url = f"http://127.0.0.1:{port}"
    for key in _PROXY_KEYS:
        monkeypatch.setenv(key, url)


def _assert_audit_note(spec: InvocationSpec) -> None:
    assert any(
        "unelevated" in note.casefold() and "windows" in note.casefold()
        for note in spec.notes
    ), f"missing headless Windows sandbox audit note: {spec.notes!r}"


def _assert_task_sandbox(spec: InvocationSpec, *, resume: bool, expected: str) -> None:
    assert isinstance(spec.argv, list)
    if resume:
        assert f'sandbox_mode="{expected}"' in _config_values(spec.argv)
    else:
        assert spec.argv[spec.argv.index("-s") + 1] == expected
    assert 'sandbox_mode="danger-full-access"' not in _config_values(spec.argv)


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize(
    ("access", "sandbox_mode", "expected_sandbox"),
    [
        (AccessMode.READ_ONLY, SANDBOX_NATIVE, "read-only"),
        (AccessMode.WRITE, SANDBOX_NATIVE, "workspace-write"),
    ],
    ids=["read-only", "workspace-write"],
)
@pytest.mark.parametrize("marker_state", ["missing", "malformed", "drift"])
def test_windows_headless_codex_forces_unelevated_on_proxy_marker_drift(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
    access: AccessMode,
    sandbox_mode: str,
    expected_sandbox: str,
    marker_state: str,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    _write_config(codex_home, "elevated")
    if marker_state == "missing":
        _write_marker(codex_home, None)
        _set_loopback_proxy(monkeypatch, 17890)
    elif marker_state == "malformed":
        _write_marker(codex_home, "{not valid json")
        _set_loopback_proxy(monkeypatch, 17890)
    else:
        _write_marker(codex_home, {"proxy_ports": [17890]})
        _set_loopback_proxy(monkeypatch, 17891)

    spec = _invoke(tmp_path, resume=resume, access=access, sandbox_mode=sandbox_mode)

    assert isinstance(spec.argv, list)
    assert _config_values(spec.argv).count(_WINDOWS_UNELEVATED) == 1
    _assert_audit_note(spec)
    _assert_task_sandbox(spec, resume=resume, expected=expected_sandbox)


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("marker_state", ["both-empty", "same-port"])
def test_windows_matching_proxy_ports_do_not_force_unelevated(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
    marker_state: str,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    _write_config(codex_home, "elevated")
    if marker_state == "both-empty":
        _write_marker(codex_home, {"proxy_ports": []})
    else:
        _write_marker(codex_home, {"proxy_ports": [17890]})
        _set_loopback_proxy(monkeypatch, 17890)

    spec = _invoke(tmp_path, resume=resume, access=AccessMode.READ_ONLY)

    assert isinstance(spec.argv, list)
    assert _WINDOWS_UNELEVATED not in _config_values(spec.argv)
    _assert_task_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
@pytest.mark.parametrize("windows_sandbox", [None, "unelevated"], ids=["unset", "unelevated"])
def test_windows_non_elevated_config_does_not_force_unelevated(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
    windows_sandbox: str | None,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    _write_config(codex_home, windows_sandbox)
    _write_marker(codex_home, None)
    _set_loopback_proxy(monkeypatch, 17890)

    spec = _invoke(tmp_path, resume=resume, access=AccessMode.READ_ONLY)

    assert isinstance(spec.argv, list)
    assert _WINDOWS_UNELEVATED not in _config_values(spec.argv)
    _assert_task_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_windows_danger_full_access_does_not_force_unelevated(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    _write_config(codex_home, "elevated")
    _write_marker(codex_home, None)
    _set_loopback_proxy(monkeypatch, 17890)

    spec = _invoke(
        tmp_path,
        resume=resume,
        access=AccessMode.WRITE,
        sandbox_mode=SANDBOX_WORKTREE_UNCONFINED,
    )

    assert isinstance(spec.argv, list)
    assert _WINDOWS_UNELEVATED not in _config_values(spec.argv)
    if resume:
        assert 'sandbox_mode="danger-full-access"' in _config_values(spec.argv)
    else:
        assert spec.argv[spec.argv.index("-s") + 1] == "danger-full-access"


@pytest.mark.parametrize(("sys_platform", "system_name"), [("linux", "Linux"), ("darwin", "Darwin")])
@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_non_windows_does_not_force_unelevated(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    sys_platform: str,
    system_name: str,
    resume: bool,
) -> None:
    _force_platform(monkeypatch, sys_platform, system_name)
    _write_config(codex_home, "elevated")
    _write_marker(codex_home, None)
    _set_loopback_proxy(monkeypatch, 17890)

    spec = _invoke(tmp_path, resume=resume, access=AccessMode.READ_ONLY)

    assert isinstance(spec.argv, list)
    assert _WINDOWS_UNELEVATED not in _config_values(spec.argv)
    _assert_task_sandbox(spec, resume=resume, expected="read-only")


@pytest.mark.parametrize(("sys_platform", "system_name"), [("win32", "Windows"), ("linux", "Linux"), ("darwin", "Darwin")])
@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_notify_is_disabled_on_fresh_and_resumed_codex_exec(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    sys_platform: str,
    system_name: str,
    resume: bool,
) -> None:
    _force_platform(monkeypatch, sys_platform, system_name)
    _write_config(codex_home, None)

    spec = _invoke(tmp_path, resume=resume)

    assert isinstance(spec.argv, list)
    values = _config_values(spec.argv)
    assert values.count("notify=[]") == 1
    assert (spec.argv[1:3] == ["exec", "resume"]) is resume


def test_codex_probe_timeout_covers_cold_headless_startup() -> None:
    assert _PROBE_TIMEOUTS["codex"] >= 45.0


@pytest.mark.parametrize(
    "text",
    [
        "offline firewall settings changed",
        "sandbox setup required",
        "sandbox setup required: offline firewall settings changed (stored_ports=[], desired_ports=[17890])",
        "Codex sandbox: OFFLINE FIREWALL SETTINGS CHANGED",
    ],
)
def test_detect_firewall_setup_signature(text: str) -> None:
    assert detect_sandbox_error_signature(text) == _FIREWALL_SETUP_TAG


def test_firewall_setup_signature_does_not_self_match_policy_source() -> None:
    source = Path(sandbox_policy.__file__).read_text(encoding="utf-8")
    assert detect_sandbox_error_signature(source) is None
    assert detect_sandbox_error_signature(_FIREWALL_SETUP_TAG) is None
