"""Structural invariants: direct read-only capability is declared by adapters, not runner name lists."""

from __future__ import annotations

import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from oh_bros import runner
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.registry import (
    _BUILTIN_ADAPTERS,
    adapter_declares_direct_read_only,
    get_adapter,
)
from oh_bros.contracts import AgentRecord
from oh_bros.paths import OhBrosPaths, resolve_paths, save_yaml_file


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


def _agent(agent_id: str, *, adapter: str | None) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor="test",
        family="custom",
        adapter=adapter,
        selected_binary="unused",
    )


def _write_custom_agents(paths: OhBrosPaths, agents: dict[str, dict[str, object]]) -> None:
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    save_yaml_file(paths.config_dir / "custom_agents.yaml", {"agents": agents})


def test_every_builtin_adapter_declares_direct_read_only() -> None:
    assert _BUILTIN_ADAPTERS, "registry must expose built-in adapters"
    for kind, factory in _BUILTIN_ADAPTERS.items():
        adapter = factory()
        assert adapter_declares_direct_read_only(adapter) is True, kind
        assert adapter.supports_direct_read_only is True, kind


def test_runner_direct_read_only_matches_builtin_adapter_capability(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    for kind in _BUILTIN_ADAPTERS:
        supported, reason = runner._adapter_supports_direct_read_only(
            _agent(kind, adapter=kind), paths,
        )
        assert supported is True, kind
        assert reason == f"builtin_readonly_sandbox:{kind}"


def test_omp_and_kimi_support_direct_read_only(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    for kind in ("omp", "kimi-code"):
        supported, reason = runner._adapter_supports_direct_read_only(
            _agent(kind, adapter=kind), paths,
        )
        assert supported is True
        assert reason == f"builtin_readonly_sandbox:{kind}"


@pytest.mark.parametrize("builtin_kind", sorted(_BUILTIN_ADAPTERS))
def test_custom_alias_inherits_builtin_direct_read_only(tmp_path: Path, builtin_kind: str) -> None:
    paths = _paths(tmp_path)
    alias = f"alias-{builtin_kind}"
    _write_custom_agents(paths, {alias: {"adapter": builtin_kind, "command": "unused"}})
    adapter = get_adapter(alias, paths=paths, adapter_kind=None)
    assert adapter.agent_id == builtin_kind
    assert adapter_declares_direct_read_only(adapter) is True
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent(alias, adapter=None), paths,
    )
    assert supported is True
    assert reason == f"custom_builtin_readonly_sandbox:{builtin_kind}"


def test_generic_cli_without_read_only_args_stays_fail_closed(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _write_custom_agents(
        paths,
        {"bare-cli": {"command": "unused", "args": ["--print"]}},
    )
    adapter = get_adapter("bare-cli", paths=paths)
    assert isinstance(adapter, GenericCLIAdapter)
    assert adapter.supports_direct_read_only is False
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent("bare-cli", adapter=None), paths,
    )
    assert supported is False
    assert reason == "generic_cli_without_read_only_args"


def test_generic_cli_empty_read_only_args_stays_fail_closed(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _write_custom_agents(
        paths,
        {"empty-ro": {"command": "unused", "read_only_args": []}},
    )
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent("empty-ro", adapter=None), paths,
    )
    assert supported is False
    assert reason == "generic_cli_without_read_only_args"


def test_generic_cli_explicit_read_only_args_supports_direct(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    _write_custom_agents(
        paths,
        {"ro-cli": {"command": "unused", "read_only_args": ["--sandbox", "read-only"]}},
    )
    adapter = get_adapter("ro-cli", paths=paths)
    assert isinstance(adapter, GenericCLIAdapter)
    assert adapter.supports_direct_read_only is True
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent("ro-cli", adapter=None), paths,
    )
    assert supported is True
    assert reason == "generic_cli_explicit_read_only_args"


def test_unknown_adapter_direct_read_only_is_fail_closed(tmp_path: Path) -> None:
    paths = _paths(tmp_path)
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent("no-such-agent", adapter=None), paths,
    )
    assert supported is False
    assert reason == "unsupported_adapter:no-such-agent"


def test_missing_capability_attribute_is_fail_closed() -> None:
    assert adapter_declares_direct_read_only(SimpleNamespace(agent_id="toy")) is False  # type: ignore[arg-type]


def test_runner_direct_read_only_source_has_no_hardcoded_adapter_names() -> None:
    source = inspect.getsource(runner._adapter_supports_direct_read_only)
    assert "get_adapter" in source
    assert "adapter_declares_direct_read_only" in source
    for kind in _BUILTIN_ADAPTERS:
        assert f'"{kind}"' not in source
        assert f"'{kind}'" not in source
    assert '("claude-code"' not in source


def test_runner_passes_generic_cli_stdout_into_extract_final_text() -> None:
    source = inspect.getsource(runner._run_claimed_attempt)
    assert "isinstance(adapter, GenericCLIAdapter)" in source
    assert 'stdout_text if adapter_kind == "kimi-code" or isinstance(adapter, GenericCLIAdapter)' in source


def test_custom_alias_preflight_uses_resolved_builtin_kind() -> None:
    source = inspect.getsource(runner._run_claimed_attempt)
    assert "preflight_kind" in source
    assert "omp_project_config_preflight(ws.work_dir, paths=paths, agent_id=preflight_kind)" in source
    assert "kimi_project_config_preflight(ws.work_dir, paths=paths, agent_id=preflight_kind)" in source
    assert "cursor_agent_project_config_preflight(ws.work_dir, paths=paths, agent_id=preflight_kind)" in source


def test_custom_agents_yaml_roundtrip_for_alias(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    paths = resolve_paths()
    _write_custom_agents(paths, {"glm-omp": {"adapter": "omp", "command": "omp"}})
    loaded = yaml.safe_load((paths.config_dir / "custom_agents.yaml").read_text(encoding="utf-8"))
    assert loaded["agents"]["glm-omp"]["adapter"] == "omp"
    supported, reason = runner._adapter_supports_direct_read_only(
        _agent("glm-omp", adapter="omp"), paths,
    )
    assert supported is True
    assert reason == "builtin_readonly_sandbox:omp"
