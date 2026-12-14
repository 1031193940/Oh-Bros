"""Behavioral invariants: adapter capabilities drive direct read-only, resume, and alias security."""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from oh_bros import runner
from oh_bros.adapters import registry
from oh_bros.adapters.base import AdapterCapabilities
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.registry import (
    _BUILTIN_ADAPTERS,
    adapter_declares_direct_read_only,
    adapter_declares_resume,
    get_adapter,
)
from oh_bros.contracts import AccessMode, AgentRecord, FailureKind, TaskBrief, TaskState
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.storage.sqlite_ledger import Ledger


def _paths(tmp_path: Path) -> OhBrosPaths:
    return OhBrosPaths(
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        cache_dir=tmp_path / "cache",
        db_path=tmp_path / "data" / "oh-bros.sqlite",
        runs_dir=tmp_path / "data" / "runs",
        default_worktree_root=tmp_path / "wt",
        global_plugin_dir=tmp_path / "plugins" / "oh-bros",
    )


def _agent(agent_id: str, *, adapter: str | None, capabilities: list[str] | None = None) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor="test",
        family="custom",
        adapter=adapter,
        selected_binary="unused",
        capabilities=capabilities or ["code_read", "code_write"],
    )


def _write_custom_agents(paths: OhBrosPaths, agents: dict[str, dict[str, object]]) -> None:
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    save_yaml_file(paths.config_dir / "custom_agents.yaml", {"agents": agents})


def test_every_builtin_adapter_declares_capabilities_and_matches_runner(tmp_path: Path) -> None:
    assert _BUILTIN_ADAPTERS, "registry must expose built-in adapters"
    paths = _paths(tmp_path)
    for kind, factory in _BUILTIN_ADAPTERS.items():
        adapter = factory()
        caps = adapter.capabilities
        assert isinstance(caps, AdapterCapabilities), kind
        assert type(caps.direct_read_only) is bool, kind
        assert type(caps.resume) is bool, kind
        assert adapter_declares_direct_read_only(adapter) is caps.direct_read_only, kind
        supported, reason = runner._adapter_supports_direct_read_only(_agent(kind, adapter=kind), paths)
        assert supported is caps.direct_read_only, kind
        if caps.direct_read_only:
            assert reason == f"builtin_readonly_sandbox:{kind}"
        agent = _agent(kind, adapter=kind, capabilities=["code_read", "resume"])
        assert runner._adapter_supports_resume(adapter, agent, "sess-1") is caps.resume, kind
        assert adapter_declares_resume(adapter) is caps.resume, kind


class _FutureDirectAdapter:
    agent_id = "future-direct"
    capabilities = AdapterCapabilities(direct_read_only=True, resume=True)

    def build_invocation(self, **_kwargs: Any) -> Any:
        raise NotImplementedError

    def parse_event_line(self, _line: str) -> None:
        return None

    def extract_final_text(self, **_kwargs: Any) -> str:
        return ""


class _FutureSnapshotAdapter:
    agent_id = "future-snapshot"
    capabilities = AdapterCapabilities(direct_read_only=False, resume=False)

    def build_invocation(self, **_kwargs: Any) -> Any:
        raise NotImplementedError

    def parse_event_line(self, _line: str) -> None:
        return None

    def extract_final_text(self, **_kwargs: Any) -> str:
        return ""


def test_future_adapter_registration_drives_runner_without_runner_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = _paths(tmp_path)
    monkeypatch.setitem(registry._BUILTIN_ADAPTERS, "future-direct", _FutureDirectAdapter)
    monkeypatch.setitem(registry._BUILTIN_ADAPTERS, "future-snapshot", _FutureSnapshotAdapter)

    direct_agent = _agent("future-direct", adapter="future-direct", capabilities=["code_read"])
    snap_agent = _agent("future-snapshot", adapter="future-snapshot", capabilities=["code_read", "resume"])
    supported, reason = runner._adapter_supports_direct_read_only(direct_agent, paths)
    assert supported is True
    assert reason == "builtin_readonly_sandbox:future-direct"
    supported, reason = runner._adapter_supports_direct_read_only(snap_agent, paths)
    assert supported is False
    assert reason == "unsupported_adapter:future-snapshot"

    direct = get_adapter("future-direct", paths=paths)
    snapshot = get_adapter("future-snapshot", paths=paths)
    assert runner._adapter_supports_resume(direct, direct_agent, "sess-future") is True
    assert runner._adapter_supports_resume(snapshot, snap_agent, "sess-future") is False


@pytest.mark.parametrize(
    "raw_ro_args",
    [None, [], "", "--ro", [""], ["   "], [None], [123], ["--ro", ""]],
)
def test_generic_cli_degenerate_read_only_args_fail_closed(tmp_path: Path, raw_ro_args: object) -> None:
    paths = _paths(tmp_path)
    _write_custom_agents(paths, {"bad-ro": {"command": "unused", "read_only_args": raw_ro_args}})
    adapter = get_adapter("bad-ro", paths=paths)
    assert isinstance(adapter, GenericCLIAdapter)
    assert adapter.capabilities.direct_read_only is False
    supported, reason = runner._adapter_supports_direct_read_only(_agent("bad-ro", adapter=None), paths)
    assert supported is False
    assert reason == "generic_cli_without_read_only_args"


@pytest.mark.parametrize("raw_ro_args", [["--read-only"], ("--read-only",)])
def test_generic_cli_valid_read_only_args_support_direct(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raw_ro_args: object,
) -> None:
    paths = _paths(tmp_path)
    adapter = GenericCLIAdapter("ro-cli", {"command": "unused", "read_only_args": raw_ro_args})
    assert adapter.capabilities.direct_read_only is True
    monkeypatch.setattr(runner, "get_adapter", lambda agent_id, paths=None: adapter)
    supported, reason = runner._adapter_supports_direct_read_only(_agent("ro-cli", adapter=None), paths)
    assert supported is True
    assert reason == "generic_cli_explicit_read_only_args"


@pytest.mark.parametrize(
    "stub",
    [
        SimpleNamespace(),
        SimpleNamespace(capabilities="yes"),
        SimpleNamespace(capabilities=SimpleNamespace(direct_read_only=True)),
        SimpleNamespace(supports_direct_read_only="false"),
    ],
)
def test_stub_and_truthy_non_bool_capabilities_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stub: object,
) -> None:
    paths = _paths(tmp_path)
    assert adapter_declares_direct_read_only(stub) is False
    monkeypatch.setattr(runner, "get_adapter", lambda agent_id, paths=None: stub)
    supported, reason = runner._adapter_supports_direct_read_only(_agent("toy", adapter="toy"), paths)
    assert supported is False
    assert reason == "unsupported_adapter:toy"


def test_two_arg_runner_get_adapter_monkeypatch_seam(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths = _paths(tmp_path)
    monkeypatch.setattr(
        runner,
        "get_adapter",
        lambda agent_id, paths=None: SimpleNamespace(
            agent_id=agent_id,
            capabilities=AdapterCapabilities(direct_read_only=True, resume=True),
        ),
    )
    supported, reason = runner._adapter_supports_direct_read_only(_agent("codex", adapter="codex"), paths)
    assert supported is True
    assert reason == "builtin_readonly_sandbox:codex"


def test_omp_and_generic_cli_refuse_resume_even_when_agent_lists_resume() -> None:
    omp = get_adapter("omp")
    generic = GenericCLIAdapter("echo-bro", {"command": "unused", "read_only_args": ["--read-only"]})
    omp_agent = _agent("omp", adapter="omp", capabilities=["code_read", "resume"])
    generic_agent = _agent("echo-bro", adapter=None, capabilities=["code_read", "resume"])
    assert runner._adapter_supports_resume(omp, omp_agent, "sess-omp") is False
    assert runner._adapter_supports_resume(generic, generic_agent, "sess-generic") is False
    assert runner._adapter_supports_resume(omp, omp_agent, "") is False
    assert runner._cli_spec_emits_resume_args(omp, SimpleNamespace(argv=["omp", "sess-omp"]), "sess-omp") is False
    assert runner._cli_spec_emits_resume_args(
        generic, SimpleNamespace(argv=["echo-bro", "sess-generic"]), "sess-generic",
    ) is False


@pytest.mark.parametrize("builtin_kind", sorted(_BUILTIN_ADAPTERS))
def test_custom_alias_inherits_builtin_direct_read_only(tmp_path: Path, builtin_kind: str) -> None:
    paths = _paths(tmp_path)
    alias = f"alias-{builtin_kind}"
    _write_custom_agents(paths, {alias: {"adapter": builtin_kind, "command": "unused"}})
    adapter = get_adapter(alias, paths=paths, adapter_kind=None)
    assert adapter.agent_id == builtin_kind
    assert adapter_declares_direct_read_only(adapter) is True
    supported, reason = runner._adapter_supports_direct_read_only(_agent(alias, adapter=None), paths)
    assert supported is True
    assert reason == f"custom_builtin_readonly_sandbox:{builtin_kind}"


def test_unknown_adapter_direct_read_only_is_fail_closed(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    supported, reason = runner._adapter_supports_direct_read_only(_agent("no-such-agent", adapter=None), paths)
    assert supported is False
    assert reason == "unsupported_adapter:no-such-agent"


def test_missing_capability_attribute_is_fail_closed() -> None:
    assert adapter_declares_direct_read_only(SimpleNamespace(agent_id="toy")) is False


def test_custom_agents_yaml_roundtrip_for_alias(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    paths = resolve_paths()
    _write_custom_agents(paths, {"glm-omp": {"adapter": "omp", "command": "omp"}})
    loaded = yaml.safe_load((paths.config_dir / "custom_agents.yaml").read_text(encoding="utf-8"))
    assert loaded["agents"]["glm-omp"]["adapter"] == "omp"
    supported, reason = runner._adapter_supports_direct_read_only(_agent("glm-omp", adapter="omp"), paths)
    assert supported is True
    assert reason == "builtin_readonly_sandbox:omp"


_ALIAS_CASES = (
    ("my-omp", "omp", Path(".omp") / "mcp.json"),
    ("my-kimi", "kimi-code", Path(".kimi-code") / "mcp.json"),
    ("my-cursor", "cursor-agent", Path(".cursor") / "mcp.json"),
)


def _bind_cli_shim(monkeypatch: pytest.MonkeyPatch, binary: Path, script: Path) -> list[list[str]]:
    binary.write_bytes(b"shim")
    spawned: list[list[str]] = []
    real_spawn = runner.spawn_managed_process

    def wrapped(argv: Any, **kwargs: Any) -> Any:
        tokens = [str(tok) for tok in (argv if isinstance(argv, (list, tuple)) else [argv])]
        spawned.append(tokens)
        if tokens and Path(tokens[0]).resolve() == binary.resolve():
            tokens = [sys.executable, str(script), *tokens[1:]]
        return real_spawn(tokens, **kwargs)

    monkeypatch.setattr(runner, "spawn_managed_process", wrapped)
    return spawned


def _prepare_alias_task(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    alias: str,
    builtin: str,
    brief: TaskBrief,
    run_id: str,
    request_id: str,
    project: Path,
    script_body: str,
) -> tuple[Ledger, str, Path, list[list[str]]]:
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    paths = resolve_paths()
    ensure_dirs(paths)
    _write_custom_agents(paths, {alias: {"adapter": builtin, "command": "unused"}})
    script = tmp_path / f"{alias}_shim.py"
    script.write_text(script_body, encoding="utf-8")
    binary = tmp_path / f"{alias}.bin"
    spawned = _bind_cli_shim(monkeypatch, binary, script)
    ledger = Ledger(paths.db_path)
    ledger.save_agent_record(
        AgentRecord(
            agent_id=alias,
            display_name=alias,
            vendor="test",
            family="custom",
            adapter=None,
            selected_binary=str(binary),
            health="L2",
            auth_state="verified",
            capabilities=["code_read", "code_write", "resume"],
            default_model="grok-4.7" if builtin == "cursor-agent" else None,
        )
    )
    task_row, _ = ledger.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(project),
        brief=brief,
        agent_id=alias,
        family="custom",
        model="grok-4.7" if builtin == "cursor-agent" else None,
        effort=None,
    )
    return ledger, str(task_row["task_id"]), paths.runs_dir / run_id, spawned


@pytest.mark.parametrize(("alias", "builtin", "config_rel"), _ALIAS_CASES)
def test_custom_alias_none_adapter_reason_and_project_config_preflight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, alias: str, builtin: str, config_rel: Path,
) -> None:
    project = tmp_path / f"{alias}_proj"
    project.mkdir()
    (project / "hello.txt").write_text("alias-ok\n", encoding="utf-8")
    config_path = project / config_rel
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text("{}", encoding="utf-8")
    _ledger, task_id, _run_dir, spawned = _prepare_alias_task(
        tmp_path,
        monkeypatch,
        alias=alias,
        builtin=builtin,
        brief=TaskBrief(goal="Inspect alias project config", access=AccessMode.READ_ONLY, timeout_s=30.0),
        run_id=f"run-{alias}-preflight",
        request_id=f"req-{alias}-preflight",
        project=project,
        script_body="print('should-not-spawn')\n",
    )
    paths = resolve_paths()
    supported, reason = runner._adapter_supports_direct_read_only(_agent(alias, adapter=None), paths)
    assert supported is True
    assert reason == f"custom_builtin_readonly_sandbox:{builtin}"
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert spawned == []


@pytest.mark.parametrize(("alias", "builtin", "_config_rel"), _ALIAS_CASES)
def test_custom_alias_foreign_and_write_provenance_resume_rejected_before_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, alias: str, builtin: str, _config_rel: Path,
) -> None:
    project = tmp_path / f"{alias}_resume"
    project.mkdir()
    (project / "hello.txt").write_text("resume-guard\n", encoding="utf-8")
    ledger, foreign_id, _run_dir, spawned = _prepare_alias_task(
        tmp_path,
        monkeypatch,
        alias=alias,
        builtin=builtin,
        brief=TaskBrief(
            goal="Resume a foreign session",
            access=AccessMode.READ_ONLY,
            timeout_s=30.0,
            session_mode="resume",
            resume_session_id="foreign-sid",
        ),
        run_id=f"run-{alias}-foreign",
        request_id=f"req-{alias}-foreign",
        project=project,
        script_body="print('should-not-spawn')\n",
    )
    foreign = runner.execute_task(foreign_id, paths=resolve_paths())
    assert foreign.state == TaskState.FAILED
    assert foreign.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert spawned == []

    write_row, _ = ledger.prepare_task(
        run_id=f"run-{alias}-write-src",
        request_id=f"req-{alias}-write-src",
        project_root=str(project),
        brief=TaskBrief(goal="Prior write session", access=AccessMode.WRITE, write_scope=["hello.txt"]),
        agent_id=alias,
        family="custom",
        model=None,
        effort=None,
    )
    conn = ledger._connect()
    try:
        conn.execute(
            "UPDATE tasks SET session_id = ?, access = ? WHERE task_id = ?",
            ("sess-write", AccessMode.WRITE.value, write_row["task_id"]),
        )
        conn.commit()
    finally:
        conn.close()
    resume_row, _ = ledger.prepare_task(
        run_id=f"run-{alias}-write-src",
        request_id=f"req-{alias}-write-resume",
        project_root=str(project),
        brief=TaskBrief(
            goal="Resume a write session read-only",
            access=AccessMode.READ_ONLY,
            timeout_s=30.0,
            session_mode="resume",
            resume_session_id="sess-write",
        ),
        agent_id=alias,
        family="custom",
        model=None,
        effort=None,
    )
    conn = ledger._connect()
    try:
        conn.execute(
            "UPDATE tasks SET session_id = ? WHERE task_id = ?",
            ("sess-write", resume_row["task_id"]),
        )
        conn.commit()
    finally:
        conn.close()
    spawned.clear()
    blocked = runner.execute_task(str(resume_row["task_id"]), paths=resolve_paths())
    assert blocked.state == TaskState.FAILED
    assert blocked.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert spawned == []


def test_my_kimi_alias_delivers_plain_stdout_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    project = tmp_path / "my_kimi_stdout"
    project.mkdir()
    (project / "hello.txt").write_text("kimi-stdout\n", encoding="utf-8")
    report = (
        "## Status\\ndone\\n\\n## Summary\\nmy-kimi stdout delivered\\n\\n"
        "## Findings\\n- none\\n\\n## Open Questions\\n- none"
    )
    _ledger, task_id, _run_dir, spawned = _prepare_alias_task(
        tmp_path,
        monkeypatch,
        alias="my-kimi",
        builtin="kimi-code",
        brief=TaskBrief(goal="Read hello.txt via my-kimi", access=AccessMode.READ_ONLY, timeout_s=45.0),
        run_id="run-my-kimi-stdout",
        request_id="req-my-kimi-stdout",
        project=project,
        script_body=f"print({report!r})\n",
    )
    result = runner.execute_task(task_id, paths=resolve_paths())
    assert spawned, "CLI fallback should spawn the kimi alias shim"
    assert result.state == TaskState.SUCCEEDED
    assert "my-kimi stdout delivered" in result.claimed.summary
    assert Path(result.observed.cwd).resolve() == project.resolve()
