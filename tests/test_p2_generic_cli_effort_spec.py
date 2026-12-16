"""Frozen RED specification for Track 3 (P2): GenericCLIAdapter effort routing and custom-agent hardening.

Covers the P2 contract against the Oh-Bros v0.4.0 baseline (70818f8):
- ``effort_flag`` separate/``=`` argv formatting, ``effort_map``, ``effort_env``, ``default_effort``,
  ``model_flag`` non-default handling, and ``buffers_tool_start``.
- Defensive effort clamping with ``InvocationSpec.notes``, never escalating an unknown string.
- Scalar argv guards plus scalar ``efforts`` guards and unknown ``custom_agents.yaml`` key warnings.
- DiscoveryEngine -> registry -> GenericCLIAdapter -> L3 probe effort forwarding.

Only baseline symbols are imported at module import time, so collection stays clean while the new
behavior fails deterministically RED until Track 3 lands.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from oh_bros.adapters.base import InvocationSpec
from oh_bros.adapters.generic_cli import GenericCLIAdapter
from oh_bros.adapters.registry import get_adapter
from oh_bros.contracts import AccessMode, AgentRecord, ModeProbeResult, TaskBrief
from oh_bros.discovery import engine as engine_module
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture()
def oh_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    """Hermetic paths/ledger roots with every built-in CLI locator stubbed out."""
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("OH_BROS_CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setenv("OH_BROS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("OH_BROS_WORKTREE_ROOT", str(tmp_path / "wt"))
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex_home"))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude_home"))
    monkeypatch.setenv("KIMI_CODE_HOME", str(tmp_path / "kimi_home"))
    for name in (
        "locate_claude_code", "locate_codex", "locate_deepseek_harness",
        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp",
    ):
        monkeypatch.setattr(engine_module, name, lambda *_args, **_kwargs: [])
    monkeypatch.setattr(engine_module, "_quick_windows_codex_candidates", lambda *_args, **_kwargs: [], raising=False)
    monkeypatch.chdir(tmp_path)
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _agent(efforts: list[str] | None = None, account_fingerprint: str = "default") -> AgentRecord:
    return AgentRecord(
        agent_id="echo-bro",
        display_name="Echo Bro",
        vendor="custom",
        family="custom",
        selected_binary=sys.executable,
        selected_entry_type="exe",
        default_model="custom-model",
        account_fingerprint=account_fingerprint,
        efforts=efforts if efforts is not None else ["low", "max"],
    )


def _brief(access: AccessMode = AccessMode.READ_ONLY) -> TaskBrief:
    return TaskBrief(goal="P2 generic CLI effort contract", access=access)


def _invoke(
    config: dict[str, Any],
    *,
    effort: str | None,
    model: str | None = None,
    access: AccessMode = AccessMode.READ_ONLY,
    env_overrides: dict[str, str] | None = None,
    agent_efforts: list[str] | None = None,
    account_fingerprint: str = "default",
) -> InvocationSpec:
    adapter = GenericCLIAdapter("echo-bro", config)
    return adapter.build_invocation(
        agent=_agent(agent_efforts, account_fingerprint),
        brief=_brief(access),
        prompt_text="P2_GENERIC_CLI_PAYLOAD",
        cwd=Path.cwd(),
        attempt_dir=Path.cwd(),
        model=model,
        effort=effort,
        resume_session_id=None,
        fallback_write_sandbox=False,
        env_overrides=env_overrides,
    )


def _argv(spec: InvocationSpec) -> list[str]:
    assert isinstance(spec.argv, list), "GenericCLIAdapter argv must be a token list"
    return spec.argv


def _has_pair(argv: list[str], flag: str, value: str) -> bool:
    return any(argv[index] == flag and argv[index + 1] == value for index in range(len(argv) - 1))


def _env_value(env: dict[str, str], key: str) -> str | None:
    if key in env:
        return env[key]
    return next((value for name, value in env.items() if name.upper() == key.upper()), None)


def _custom_config(**overrides: Any) -> dict[str, Any]:
    config: dict[str, Any] = {
        "display_name": "Echo Bro",
        "command": sys.executable,
        "vendor": "custom",
        "family": "custom",
        "args": [],
        "capabilities": ["code_read", "code_write"],
    }
    config.update(overrides)
    return config


def _write_custom_agents(paths: OhBrosPaths, agents: dict[str, dict[str, Any]]) -> None:
    path = paths.config_dir / "custom_agents.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump({"agents": agents}, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _discover_custom(paths: OhBrosPaths, agent_id: str = "echo-bro") -> AgentRecord:
    engine = DiscoveryEngine(Ledger(paths.db_path), paths=paths)
    return next(record for record in engine.discover(mode="quick") if record.agent_id == agent_id)


# ─────────────────────────────────────────────────────────────────────────────
# 1. effort_flag / model_flag / buffers_tool_start
# ─────────────────────────────────────────────────────────────────────────────


def test_effort_flag_supports_separate_and_equals_forms() -> None:
    separate = _argv(_invoke({"args": [], "effort_flag": "--thinking"}, effort="max"))
    assert _has_pair(separate, "--thinking", "max")
    assert "--thinking=max" not in separate

    equals = _argv(_invoke({"args": [], "effort_flag": "--thinking="}, effort="max"))
    assert "--thinking=max" in equals
    assert "--thinking" not in equals


def test_model_flag_supports_equals_and_omits_default_models() -> None:
    separate = _argv(_invoke({"args": [], "model_flag": "--model"}, effort=None, model="custom-model"))
    assert _has_pair(separate, "--model", "custom-model")

    equals = _argv(_invoke({"args": [], "model_flag": "--model="}, effort=None, model="custom-model"))
    assert "--model=custom-model" in equals
    assert "--model" not in equals

    for model in (None, "", "default"):
        argv = _argv(_invoke({"args": [], "model_flag": "--model"}, effort=None, model=model))
        assert "--model" not in argv
        assert "custom-model" not in argv
        assert "default" not in argv


def test_buffers_tool_start_defaults_false_and_respects_config() -> None:
    assert GenericCLIAdapter("echo-bro", {"args": []}).buffers_tool_start is False
    assert GenericCLIAdapter("echo-bro", {"args": [], "buffers_tool_start": False}).buffers_tool_start is False
    assert GenericCLIAdapter("echo-bro", {"args": [], "buffers_tool_start": True}).buffers_tool_start is True


# ─────────────────────────────────────────────────────────────────────────────
# 2. default_effort and unset handling
# ─────────────────────────────────────────────────────────────────────────────


def test_default_effort_applies_only_when_effort_is_unset() -> None:
    config = {"args": [], "effort_flag": "--thinking", "default_effort": "high"}
    allowed = ["low", "high", "max"]
    for effort in (None, "", "default"):
        argv = _argv(_invoke(config, effort=effort, agent_efforts=allowed))
        assert _has_pair(argv, "--thinking", "high")

    explicit = _argv(_invoke(config, effort="low", agent_efforts=allowed))
    assert _has_pair(explicit, "--thinking", "low")
    assert not _has_pair(explicit, "--thinking", "high")

    no_default = _argv(_invoke({"args": [], "effort_flag": "--thinking"}, effort="default"))
    assert "--thinking" not in no_default

    sentinel = _argv(
        _invoke({"args": [], "effort_flag": "--thinking", "default_effort": "default"}, effort=None)
    )
    assert "--thinking" not in sentinel


# ─────────────────────────────────────────────────────────────────────────────
# 3. effort_map, defensive clamping, and composition
# ─────────────────────────────────────────────────────────────────────────────


def test_effort_map_maps_values_and_omits_none_or_empty() -> None:
    config = {
        "args": [],
        "effort_flag": "--thinking",
        "effort_map": {"low": "1024", "high": "8192", "max": "32768", "minimal": "", "none": None},
    }
    allowed = ["low", "high", "minimal", "max", "none"]
    assert _has_pair(_argv(_invoke(config, effort="low", agent_efforts=allowed)), "--thinking", "1024")
    assert _has_pair(_argv(_invoke(config, effort="max", agent_efforts=allowed)), "--thinking", "32768")

    for effort in ("minimal", "none"):
        argv = _argv(_invoke(config, effort=effort, agent_efforts=allowed))
        assert "--thinking" not in argv
        assert "1024" not in argv
        assert "32768" not in argv


def test_effort_clamping_records_notes() -> None:
    allowed = ["low", "high", "max"]
    config = {"args": [], "effort_flag": "--thinking", "efforts": allowed}

    xhigh = _invoke(config, effort="xhigh", agent_efforts=allowed)
    xhigh_argv = _argv(xhigh)
    assert _has_pair(xhigh_argv, "--thinking", "max")
    assert not _has_pair(xhigh_argv, "--thinking", "xhigh")
    assert xhigh.notes

    medium = _invoke(config, effort="medium", agent_efforts=allowed)
    medium_argv = _argv(medium)
    assert _has_pair(medium_argv, "--thinking", "high")
    assert not _has_pair(medium_argv, "--thinking", "medium")
    assert medium.notes


def test_unknown_effort_is_omitted_and_never_escalated_to_max() -> None:
    allowed = ["low", "high", "max"]
    config = {"args": [], "effort_flag": "--thinking", "efforts": allowed}
    spec = _invoke(config, effort="bogus", agent_efforts=allowed)
    argv = _argv(spec)
    assert "--thinking" not in argv
    assert "bogus" not in argv
    assert "max" not in argv
    assert spec.notes


def test_clamped_effort_reapplies_effort_map() -> None:
    allowed = ["low", "high", "max"]
    config = {
        "args": [],
        "effort_flag": "--thinking",
        "efforts": allowed,
        "effort_map": {"max": "32768"},
    }
    argv = _argv(_invoke(config, effort="xhigh", agent_efforts=allowed))
    assert _has_pair(argv, "--thinking", "32768")
    assert not _has_pair(argv, "--thinking", "max")


def test_effort_map_is_authoritative_when_agent_efforts_are_only_default() -> None:
    config = {"args": [], "effort_flag": "--effort", "effort_map": {"low": "1", "high": "3"}}

    clamped = _invoke(config, effort="xhigh", agent_efforts=["default"])
    clamped_argv = _argv(clamped)
    assert _has_pair(clamped_argv, "--effort", "3")
    assert not _has_pair(clamped_argv, "--effort", "xhigh")
    assert clamped.notes

    omitted = _invoke(config, effort="bogus", agent_efforts=["default"])
    omitted_argv = _argv(omitted)
    assert "--effort" not in omitted_argv
    assert "bogus" not in omitted_argv
    assert omitted.notes


def test_custom_efforts_are_omitted_instead_of_escalating() -> None:
    config = {"args": [], "effort_flag": "--thinking"}
    spec = _invoke(config, effort="low", agent_efforts=["fast", "deep"])
    argv = _argv(spec)
    assert "--thinking" not in argv
    assert "deep" not in argv
    assert "low" not in argv
    assert spec.notes


def test_mixed_case_efforts_clamp_to_nearest_declared_rank() -> None:
    config = {"args": [], "effort_flag": "--thinking"}

    high = _invoke(config, effort="xhigh", agent_efforts=["High", "Low"])
    high_argv = _argv(high)
    assert _has_pair(high_argv, "--thinking", "High")
    assert not _has_pair(high_argv, "--thinking", "Low")
    assert high.notes

    low = _invoke(config, effort="minimal", agent_efforts=["Low", "High"])
    low_argv = _argv(low)
    assert _has_pair(low_argv, "--thinking", "Low")
    assert not _has_pair(low_argv, "--thinking", "High")
    assert low.notes


# ─────────────────────────────────────────────────────────────────────────────
# 4. effort_env safety and precedence
# ─────────────────────────────────────────────────────────────────────────────


def test_effort_env_injection_and_explicit_override_precedence() -> None:
    config = {"args": [], "effort_env": "MY_THINKING_LEVEL"}

    injected = _invoke(config, effort="max")
    assert injected.env.get("MY_THINKING_LEVEL") == "max"

    overridden = _invoke(config, effort="max", env_overrides={"MY_THINKING_LEVEL": "low"})
    assert overridden.env.get("MY_THINKING_LEVEL") == "low"


def test_effort_env_blocks_protected_auth_and_identity_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "real-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "real-anthropic-key")
    monkeypatch.setenv("OH_BROS_DEPTH", "7")
    kimi_home = "/real/kimi-home"
    monkeypatch.setenv("KIMI_CODE_HOME", kimi_home)

    allowed = _invoke({"args": [], "effort_env": "MY_THINKING_LEVEL"}, effort="max")
    assert allowed.env.get("MY_THINKING_LEVEL") == "max"

    forbidden = ("PATH", "OH_BROS_DEPTH", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "KIMI_CODE_HOME")
    for key in forbidden:
        env = _invoke({"args": [], "effort_env": key}, effort="max").env
        assert _env_value(env, key) != "max", key
        assert _env_value(env, "OPENAI_API_KEY") == "real-openai-key", key
        assert _env_value(env, "ANTHROPIC_API_KEY") == "real-anthropic-key", key
        assert _env_value(env, "KIMI_CODE_HOME") == kimi_home, key
        assert _env_value(env, "OH_BROS_DEPTH") == "1", key


def test_effort_env_does_not_expand_host_secret_references(monkeypatch: pytest.MonkeyPatch) -> None:
    secret = "sk-secret-exfil-test-12345"
    monkeypatch.setenv("OPENAI_API_KEY", secret)
    config = {"args": [], "effort_env": "MY_EFFORT"}

    spec = _invoke(
        config,
        effort="${env:OPENAI_API_KEY}",
        agent_efforts=["default"],
        account_fingerprint="custom-acct",
    )

    assert spec.env.get("MY_EFFORT") == "${env:OPENAI_API_KEY}"
    assert spec.env.get("MY_EFFORT") != secret
    assert secret not in spec.env.values()
    # Auth isolation still strips the inherited host credential.
    assert "OPENAI_API_KEY" not in spec.env


# ─────────────────────────────────────────────────────────────────────────────
# 5. Scalar args guard
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("config", "access"),
    [
        ({"read_only_args": "--mode read_only"}, AccessMode.READ_ONLY),
        ({"write_args": "--mode write"}, AccessMode.WRITE),
        ({"args": "--mode read_only"}, AccessMode.READ_ONLY),
        ({"args": "--mode write"}, AccessMode.WRITE),
    ],
)
def test_scalar_args_raise_value_error(config: dict[str, Any], access: AccessMode) -> None:
    with pytest.raises(ValueError):
        _invoke(config, effort=None, access=access)


def test_list_args_remain_single_tokens() -> None:
    argv = _argv(_invoke({"read_only_args": ["--mode", "read_only"]}, effort=None))
    assert _has_pair(argv, "--mode", "read_only")


# ─────────────────────────────────────────────────────────────────────────────
# 6. DiscoveryEngine custom_agents.yaml hardening
# ─────────────────────────────────────────────────────────────────────────────


def test_discovery_scalar_efforts_is_not_split_into_characters(oh_env: OhBrosPaths) -> None:
    _write_custom_agents(oh_env, {"echo-bro": _custom_config(efforts="high")})
    record = _discover_custom(oh_env)

    assert record.efforts == ["high"]
    notes = " | ".join(record.notes).casefold()
    assert any(token in notes for token in ("efforts", "scalar", "list", "sequence", "invalid"))
    assert record.model_options
    assert all(option.efforts == ["high"] for option in record.model_options)


def test_discovery_derives_efforts_from_effort_map_keys(oh_env: OhBrosPaths) -> None:
    _write_custom_agents(
        oh_env,
        {"echo-bro": _custom_config(effort_map={"low": "1", "high": "3"})},
    )
    record = _discover_custom(oh_env)

    assert record.efforts == ["low", "high"]
    assert all(option.efforts == ["low", "high"] for option in record.model_options)


def test_discovery_default_effort_is_merged_before_model_options(oh_env: OhBrosPaths) -> None:
    _write_custom_agents(
        oh_env,
        {
            "echo-bro": _custom_config(
                efforts=["low"], default_effort="max", models=["custom-model", "alt-model"]
            )
        },
    )
    record = _discover_custom(oh_env)

    assert "low" in record.efforts
    assert "max" in record.efforts
    assert len(record.model_options) >= 2
    for option in record.model_options:
        assert "low" in option.efforts
        assert "max" in option.efforts


def test_discovery_unknown_custom_agent_key_warns_without_crashing(oh_env: OhBrosPaths) -> None:
    _write_custom_agents(oh_env, {"echo-bro": _custom_config(efforts=["low"], efforts_flag="--thinking")})
    record = _discover_custom(oh_env)

    assert record.efforts == ["low"]
    notes = " | ".join(record.notes).casefold()
    assert "efforts_flag" in notes


def test_registry_adapter_and_l3_probe_forward_effort(
    oh_env: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_custom_agents(
        oh_env,
        {
            "echo-bro": _custom_config(
                efforts=["low", "max"],
                default_effort="max",
                effort_flag="--thinking",
                model_flag="--model",
                model="custom-model",
            )
        },
    )
    record = _discover_custom(oh_env)

    adapter = get_adapter("echo-bro", oh_env)
    assert isinstance(adapter, GenericCLIAdapter)
    argv = _argv(
        adapter.build_invocation(
            agent=record,
            brief=_brief(),
            prompt_text="P2_E2E_PAYLOAD",
            cwd=tmp_path,
            attempt_dir=tmp_path,
            model="custom-model",
            effort="max",
            resume_session_id=None,
            fallback_write_sandbox=False,
        )
    )
    assert _has_pair(argv, "--thinking", "max")
    assert _has_pair(argv, "--model", "custom-model")

    captured: dict[str, Any] = {}

    def fake_exec_probe(**kwargs: Any) -> ModeProbeResult:
        captured.update(kwargs)
        return ModeProbeResult(
            mode=str(kwargs["mode"]),
            passed=True,
            llm_passed=True,
            sandbox_mode=str(kwargs["sandbox_mode"]),
        )

    engine = DiscoveryEngine(Ledger(oh_env.db_path), paths=oh_env)
    monkeypatch.setattr(engine, "_exec_probe", fake_exec_probe)
    active = next(
        (option for option in record.model_options if option.provider_channel == record.provider_channel),
        None,
    )
    assert active is not None
    probe_dir = tmp_path / "probe"
    probe_dir.mkdir()
    result = engine._probe_mode(
        adapter,
        record,
        AccessMode.READ_ONLY,
        probe_dir,
        tmp_path,
        active,
        {},
        SANDBOX_NATIVE,
        "P2_NONCE",
    )
    assert result.passed is True
    probe_argv = captured.get("argv")
    assert isinstance(probe_argv, list)
    assert _has_pair(probe_argv, "--thinking", "low")
    assert not _has_pair(probe_argv, "--thinking", "max")
