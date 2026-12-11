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

These regression tests exercise the production discovery and runner paths directly,
including probe tool-output accounting for recovered sandbox failures.
"""

from __future__ import annotations

import importlib
import io
import json
import platform
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import runner
from oh_bros.adapters.base import InvocationSpec, NormalizedEvent
from oh_bros.adapters.codex import (
    CodexAdapter,
    _codex_home,
    _loopback_proxy_ports,
    _windows_sandbox_drift_reason,
)
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    BreakerState,
    FailureKind,
    TaskBrief,
    TaskState,
)
from oh_bros.discovery import engine as discovery
from oh_bros.discovery.engine import DiscoveryEngine, _PROBE_TIMEOUTS
from oh_bros.execution import sandbox_policy
from oh_bros.execution.sandbox_policy import (
    SANDBOX_NATIVE,
    SANDBOX_WORKTREE_UNCONFINED,
    detect_sandbox_error_signature,
)
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.circuit_breaker import CircuitBreakerManager, mode_breaker_key
from oh_bros.storage.sqlite_ledger import Ledger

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


@pytest.fixture()
def local_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    for variable, directory in {
        "OH_BROS_DATA_DIR": "data",
        "OH_BROS_CONFIG_DIR": "config",
        "OH_BROS_CACHE_DIR": "cache",
        "OH_BROS_WORKTREE_ROOT": "worktrees",
        "DSH_HOME": "dsh",
    }.items():
        monkeypatch.setenv(variable, str(tmp_path / directory))
    monkeypatch.delenv("OH_BROS_DEPTH", raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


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
    env_overrides: dict[str, str] | None = None,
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
        env_overrides=env_overrides,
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


@pytest.mark.parametrize(
    "text",
    [
        "windows sandbox failed: sandbox setup required",
        "CreateProcessAsUserW failed; offline firewall settings changed",
    ],
)
def test_composite_firewall_setup_signature_precedes_generic_sandbox_failure(text: str) -> None:
    assert detect_sandbox_error_signature(text) == _FIREWALL_SETUP_TAG


@pytest.mark.parametrize("key", ["CODEX_HOME", "codex_home", "Codex_Home"])
def test_codex_home_env_key_is_case_insensitive(tmp_path: Path, key: str) -> None:
    home = tmp_path / "custom-codex-home"
    assert _codex_home({key: str(home)}) == home


@pytest.mark.parametrize(
    ("key", "url", "expected"),
    [
        ("Http_Proxy", "//127.0.0.1:17890", {17890}),
        ("http_proxy", "http://127.0.0.1", {80}),
        ("HTTPS_PROXY", "https://127.0.0.1", {443}),
        ("ALL_PROXY", "[::1]:17890", {17890}),
        ("all_proxy", "http://localhost:17890", {17890}),
    ],
)
def test_loopback_proxy_ports_case_relative_and_scheme_defaults(
    key: str, url: str, expected: set[int],
) -> None:
    assert _loopback_proxy_ports({key: url}) == expected


@pytest.mark.parametrize(
    ("payload", "desired", "expected"),
    [
        ({"proxy_ports": [17890, 17890]}, {17890}, None),
        ({"proxy_ports": [17890, 17891]}, {17890, 17891}, None),
        ({"proxy_ports": [0]}, {17890}, "setup_marker.json proxy_ports is missing or malformed"),
        ({"proxy_ports": [65536]}, {17890}, "setup_marker.json proxy_ports is missing or malformed"),
        ({"proxy_ports": [True]}, {17890}, "setup_marker.json proxy_ports is missing or malformed"),
    ],
)
def test_drift_reason_validates_and_deduplicates_marker_ports(
    codex_home: Path, payload: object, desired: set[int], expected: str | None,
) -> None:
    _write_marker(codex_home, payload)
    assert _windows_sandbox_drift_reason(codex_home, desired) == expected


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_build_invocation_uses_case_insensitive_env_override_names(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    monkeypatch.delenv("CODEX_HOME", raising=False)
    _write_config(codex_home, "elevated")
    _write_marker(codex_home, {"proxy_ports": [17890]})

    spec = _invoke(
        tmp_path,
        resume=resume,
        env_overrides={"codex_home": str(codex_home), "Http_Proxy": "http://127.0.0.1:17890"},
    )

    assert isinstance(spec.argv, list)
    assert _WINDOWS_UNELEVATED not in _config_values(spec.argv)


@pytest.mark.parametrize("resume", [False, True], ids=["fresh", "resume"])
def test_build_invocation_reads_lowercase_codex_home(
    tmp_path: Path,
    codex_home: Path,
    monkeypatch: pytest.MonkeyPatch,
    resume: bool,
) -> None:
    _force_platform(monkeypatch, "win32", "Windows")
    monkeypatch.delenv("CODEX_HOME", raising=False)
    _write_config(codex_home, "elevated")
    _write_marker(codex_home, {"proxy_ports": [17891]})

    spec = _invoke(
        tmp_path,
        resume=resume,
        env_overrides={"codex_home": str(codex_home), "Http_Proxy": "http://127.0.0.1:17890"},
    )

    assert isinstance(spec.argv, list)
    assert _config_values(spec.argv).count(_WINDOWS_UNELEVATED) == 1
    _assert_audit_note(spec)


class _ProbeWorker:
    def __init__(self, events: list[dict], *, stderr: str = "") -> None:
        self.popen = SimpleNamespace(
            stdout=io.BytesIO("".join(json.dumps(event) + "\n" for event in events).encode("utf-8")),
            stderr=io.BytesIO(stderr.encode("utf-8")),
            returncode=0,
        )

    def poll(self) -> int:
        return self.popen.returncode

    def terminate_tree(self) -> None:
        self.popen.returncode = 137

    def close(self) -> None:
        pass


def _run_exec_probe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    events: list[dict],
    nonce: str,
    stderr: str = "",
):
    monkeypatch.setattr(discovery, "spawn_managed_process", lambda *args, **kwargs: _ProbeWorker(events, stderr=stderr))
    engine = DiscoveryEngine(Ledger(tmp_path / "ledger.db"))
    return engine._exec_probe(
        argv=["codex", "exec"],
        cwd=tmp_path,
        stdin_bytes=b"",
        timeout_s=5.0,
        env={},
        adapter=CodexAdapter(),
        mode="read_only",
        sandbox_mode=SANDBOX_NATIVE,
        nonce=nonce,
        shell_probe=True,
        read_probe=False,
    )


def _shell_item(call_id: str, output: str, exit_code: int) -> dict:
    return {
        "type": "item.completed",
        "item": {
            "type": "command_execution",
            "id": call_id,
            "aggregated_output": output,
            "exit_code": exit_code,
        },
    }


_SPAWN_FAILURE = "CreateProcessAsUserW failed: 5"
_NONCE = "OH_BROS_NONCE_0123456789"


def test_exec_probe_tolerates_recovered_shell_with_stderr_spawn_mirror(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[
            _shell_item("item_1", _SPAWN_FAILURE, 1),
            _shell_item("item_2", _NONCE, 0),
            {"type": "item.completed", "item": {"type": "mcp_tool_call", "id": "item_3", "output": "mcp ok"}},
        ],
        nonce=_NONCE,
        stderr=f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n",
    )

    assert (result.passed, result.shell_passed, result.llm_passed, result.reason) == (True, True, True, "ok")


def test_exec_probe_tolerates_rust_debug_escaped_stderr_spawn_mirror(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    rust_mirror = (
        'ERROR codex_core::tools::router: error=exec_command failed: CreateProcess { message: '
        '"Rejected(\\"Failed to create unified exec process: CreateProcessAsUserW failed: 5 '
        '(Access is denied.) | cwd=D:\\\\Oh-Bros\\\\cache\\\\p | '
        'cmd=C:\\\\Users\\\\u\\\\pwsh.exe\\")" }\n'
    )
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", _NONCE, 0)],
        nonce=_NONCE,
        stderr=rust_mirror,
    )

    assert (result.passed, result.shell_passed, result.llm_passed, result.reason) == (True, True, True, "ok")


def test_exec_probe_rejects_distinct_unexplained_stderr_sandbox_failure(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", _NONCE, 0)],
        nonce=_NONCE,
        stderr=(
            f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n"
            "ERROR codex_core::tools::router: windows sandbox failed: profile locked\n"
        ),
    )

    assert result.passed is False
    assert result.shell_passed is False
    assert result.reason == "sandbox_broken: windows_sandbox_spawn_error"


def test_exec_probe_rejects_second_signature_on_explained_stderr_line(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", _NONCE, 0)],
        nonce=_NONCE,
        stderr=f"{_SPAWN_FAILURE}; grantWrite(foo) failed\n",
    )

    assert result.passed is False
    assert result.shell_passed is False
    assert result.reason == "sandbox_broken: win32_acl_grant_write"


def test_exec_probe_keeps_mcp_tool_output_without_exit_code(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[
            _shell_item("item_1", _NONCE, 0),
            {"type": "item.completed", "item": {
                "type": "mcp_tool_call", "id": "item_2", "output": "code-mode host is disabled",
            }},
        ],
        nonce=_NONCE,
    )

    assert result.passed is False
    assert result.shell_passed is False
    assert result.reason == "sandbox_broken: codex_code_mode_disabled"


def test_exec_probe_keeps_empty_failed_shell_after_recovery(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _run_exec_probe(
        tmp_path, monkeypatch,
        events=[
            _shell_item("item_1", _SPAWN_FAILURE, 1),
            _shell_item("item_2", _NONCE, 0),
            _shell_item("item_3", "", 1),
        ],
        nonce=_NONCE,
        stderr=f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n",
    )

    assert result.passed is False
    assert result.shell_passed is False
    assert result.reason == "sandbox_broken: windows_sandbox_spawn_error"


@pytest.mark.parametrize(
    ("events", "stderr", "expected_reason", "expected_llm_passed"),
    [
        ([_shell_item("item_1", "shell failed to start", 1)], "sandbox setup required\n",
         f"sandbox_broken: {_FIREWALL_SETUP_TAG}", True),
        ([_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", _NONCE, 0)],
         "sandbox setup required\n", f"sandbox_broken: {_FIREWALL_SETUP_TAG}", True),
        ([_shell_item("item_1", _NONCE, 0), _shell_item("item_2", _SPAWN_FAILURE, 1)], "",
         "sandbox_broken: windows_sandbox_spawn_error", True),
        ([{"type": "error", "message": f"windows sandbox failed: {_SPAWN_FAILURE}"},
          _shell_item("item_1", _NONCE, 0)], "", "sandbox_broken: windows_sandbox_spawn_error", True),
        ([_shell_item("item_1", _NONCE, 0)], "authentication failed: please run codex login\n",
         "auth_expired:", False),
    ],
    ids=["unrecovered", "unexplained-stderr", "failed-after-recovery", "structured-error", "stderr-auth"],
)
def test_exec_probe_keeps_unrecovered_sandbox_and_auth_failures(
    tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
    events: list[dict], stderr: str, expected_reason: str, expected_llm_passed: bool,
) -> None:
    result = _run_exec_probe(tmp_path, monkeypatch, events=events, nonce=_NONCE, stderr=stderr)

    assert result.passed is False
    assert result.llm_passed is expected_llm_passed
    if expected_reason.endswith(":"):
        assert result.reason.startswith(expected_reason)
    else:
        assert result.shell_passed is False
        assert result.reason == expected_reason


def _event(kind: str, **fields: object) -> NormalizedEvent:
    return NormalizedEvent(kind=kind, **fields)


def _shell_events(call_id: str, text: str, exit_code: int | None) -> list[NormalizedEvent]:
    return [
        _event("tool_start", call_id=call_id, tool_name="command_execution"),
        _event("tool_end", call_id=call_id, text=text, exit_code=exit_code),
    ]


def test_unrecovered_native_tool_outputs_drops_only_recovered_shell_failures() -> None:
    ok = _shell_events("ok", "ok", 0)
    recovered = [*_shell_events("item_1", _SPAWN_FAILURE, 1), *ok]
    mcp_failed = [
        *recovered,
        _event("tool_start", call_id="mcp", tool_name="mcp_tool_call"),
        _event("tool_end", call_id="mcp", text="mcp failed", exit_code=1),
    ]

    def drop(
        events: list[NormalizedEvent], outputs: list[str], *, exit_code: int = 0,
        event_errors: list[str] | None = None, sandbox_mode: str = SANDBOX_NATIVE,
    ) -> list[str]:
        return runner._unrecovered_native_tool_outputs(
            events, outputs, sandbox_mode=sandbox_mode, exit_code=exit_code,
            event_errors=event_errors or [],
        )

    none_exit_recovered = [*_shell_events("item_1", _SPAWN_FAILURE, None), *ok]

    assert drop(recovered, [_SPAWN_FAILURE]) == []
    assert drop(none_exit_recovered, [_SPAWN_FAILURE]) == []
    assert drop(recovered, [_SPAWN_FAILURE], sandbox_mode=SANDBOX_WORKTREE_UNCONFINED) == [_SPAWN_FAILURE]
    assert drop(recovered[:2], [_SPAWN_FAILURE]) == [_SPAWN_FAILURE]
    assert drop([*ok, *_shell_events("item_2", _SPAWN_FAILURE, 1)], [_SPAWN_FAILURE]) == [_SPAWN_FAILURE]
    assert drop(
        [*recovered, *_shell_events("item_3", _SPAWN_FAILURE, 1)],
        [_SPAWN_FAILURE, _SPAWN_FAILURE],
    ) == [_SPAWN_FAILURE]
    assert drop(mcp_failed, [_SPAWN_FAILURE, "mcp failed"]) == ["mcp failed"]
    assert drop(recovered, [_SPAWN_FAILURE], exit_code=1) == [_SPAWN_FAILURE]
    assert drop(recovered, [_SPAWN_FAILURE], event_errors=["stream error"]) == [_SPAWN_FAILURE]


def _prepare_runner_task(
    paths: OhBrosPaths, project: Path, monkeypatch: pytest.MonkeyPatch,
) -> tuple[AgentRecord, Ledger, str]:
    project.mkdir(exist_ok=True)
    save_yaml_file(project / ".oh-bros.yaml", {"version": 1, "hydration": {"mode": "none"}})
    monkeypatch.setattr(runner, "detect_git_repo", lambda *args: (False, None, None))
    agent = _agent()
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(agent)
    row, created = ledger.prepare_task(
        run_id="codex-recovery", request_id="recovery", project_root=str(project),
        brief=TaskBrief(goal="Edit", access=AccessMode.WRITE, write_scope=["result.txt"]),
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    assert created
    return agent, ledger, row["task_id"]


@pytest.mark.parametrize(
    ("events", "stderr", "expected_kind", "expected_state", "expected_breaker"),
    [
        ([_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", "ok", 0)], "",
         FailureKind.NONE, TaskState.SUCCEEDED, BreakerState.CLOSED),
        ([_shell_item("item_1", _SPAWN_FAILURE, 1), _shell_item("item_2", "ok", 0)],
         f"ERROR codex_core::tools::router: {_SPAWN_FAILURE}\n",
         FailureKind.NONE, TaskState.SUCCEEDED, BreakerState.CLOSED),
        ([_shell_item("item_1", _SPAWN_FAILURE, 1)],
         "", FailureKind.SANDBOX_BROKEN, TaskState.FAILED, BreakerState.OPEN),
        ([_shell_item("item_1", "ok", 0), _shell_item("item_2", _SPAWN_FAILURE, 1)],
         "", FailureKind.SANDBOX_BROKEN, TaskState.FAILED, BreakerState.OPEN),
    ],
    ids=["recovered", "recovered-mirrored-stderr", "never-recovered", "failed-after-recovery"],
)
def test_runner_native_codex_ignores_only_recovered_shell_spawn_failures(
    local_paths: OhBrosPaths, tmp_path: Path, codex_home: Path, monkeypatch: pytest.MonkeyPatch,
    events: list[dict], stderr: str, expected_kind: FailureKind, expected_state: TaskState,
    expected_breaker: BreakerState,
) -> None:
    agent, ledger, task_id = _prepare_runner_task(local_paths, tmp_path / "project", monkeypatch)
    monkeypatch.setattr(
        runner, "spawn_managed_process", lambda *args, **kwargs: _ProbeWorker(events, stderr=stderr),
    )

    result = runner.execute_task(task_id, paths=local_paths)

    assert result.observed.sandbox_mode_used == SANDBOX_NATIVE
    assert result.observed.failure_kind == expected_kind
    assert result.state == expected_state
    key = mode_breaker_key(agent.agent_id, agent.version or "", "write", SANDBOX_NATIVE)
    assert CircuitBreakerManager(ledger).evaluate(key).state == expected_breaker
