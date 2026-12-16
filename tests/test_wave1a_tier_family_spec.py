"""Frozen cross-family specification tests for Wave 1A task T1A-2.

Covers `docs/dev/v0.3-contracts.md` T1A-2 AC2-1..AC2-4 plus the Codex base-url proxy
detection clause. Every test is hermetic: temporary Oh-Bros roots, stubbed binary
locators, no live CLIs and no network access. Brand-new production symbols (for example
``resolve_host_native_family``) are imported lazily inside the tests so that
``--collect-only`` succeeds on the Wave 0 baseline.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    CredentialStatus,
    ExecutorKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery import engine as engine_module
from oh_bros.discovery.engine import DiscoveryEngine
from oh_bros.paths import OhBrosPaths, ensure_dirs, resolve_paths
from oh_bros.quality.blind_review import build_blind_review_pack
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger


# ─────────────────────────────────────────────────────────────────────────────
# Hermetic fixtures & helpers
# ─────────────────────────────────────────────────────────────────────────────


@pytest.fixture()
def spec_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> OhBrosPaths:
    """Hermetic Oh-Bros roots with every built-in CLI locator returning nothing."""
    for name in (
        "locate_claude_code", "locate_codex", "locate_deepseek_harness",
        "locate_kimi_code", "locate_cursor_agent", "locate_antigravity", "locate_omp",
    ):
        monkeypatch.setattr(engine_module, name, lambda *_args, **_kwargs: [])
    if hasattr(engine_module, "_quick_windows_codex_candidates"):
        monkeypatch.setattr(engine_module, "_quick_windows_codex_candidates", lambda *_args, **_kwargs: [])
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex_home"))
    monkeypatch.setenv("DSH_HOME", str(tmp_path / "dsh_home"))
    paths = resolve_paths()
    ensure_dirs(paths)
    return paths


def _write_yaml(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _option(slug: str, family: str, tier: ModelTier) -> ModelOption:
    return ModelOption(
        slug=slug,
        provider="mock",
        provider_channel="mock:default",
        family=family,
        tier=tier,
        tier_src="rule",
        credential=CredentialStatus.PRESENT,
        efforts=["low", "medium", "high"],
    )


def _agent(
    family: str,
    options: list[ModelOption],
    *,
    agent_id: str = "mock-agent",
    capabilities: tuple[str, ...] = ("code_read", "code_write", "ui_verify"),
) -> AgentRecord:
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        vendor="mock",
        family=family,
        executor=ExecutorKind.CLI,
        capabilities=list(capabilities),
        selected_binary=sys.executable,
        selected_entry_type="exe",
        version="1.0.0",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        provider_channel=options[0].provider_channel,
        default_model=options[0].slug,
        model_options=options,
        efforts=["low", "medium", "high"],
    )


def _discover(paths: OhBrosPaths) -> list[AgentRecord]:
    return DiscoveryEngine(Ledger(paths.db_path), paths=paths).discover(mode="quick")


def _native_records(records: list[AgentRecord]) -> list[AgentRecord]:
    return [record for record in records if record.agent_id.startswith("native:")]


def _unknown_family_agent() -> AgentRecord:
    return _agent(
        "unknown",
        [
            _option("unknown-flagship", "unknown", ModelTier.FLAGSHIP),
            _option("unknown-workhorse", "unknown", ModelTier.WORKHORSE),
            _option("unknown-fast", "unknown", ModelTier.FAST),
        ],
    )


# ─────────────────────────────────────────────────────────────────────────────
# AC2-1: classify_model_tier precedence & priors tier rules
# ─────────────────────────────────────────────────────────────────────────────


def test_ac2_1_flagship_rules() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    for slug in (
        "gpt-5.4",
        "o3",
        "deepseek-r1",
        "claude-opus-5.5",
        "gpt-6.2-astra",
        "deepseek-reasoner",
        "gemini-2.5-pro",
        "gpt-5.4-max",
        "o1",
        "o4",
    ):
        assert classify_model_tier(slug) == (ModelTier.FLAGSHIP, "rule"), slug


def test_ac2_1_fast_rules_precede_flagship_and_workhorse() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    # Every slug below also matches a FLAGSHIP or WORKHORSE token; FAST must win.
    for slug in (
        "gemini-2.5-pro-lite",
        "o3-pro-mini",
        "claude-sonnet-4-mini",
        "gpt-4o-mini",
        "deepseek-v3-flash",
        "claude-haiku-12",
    ):
        assert classify_model_tier(slug) == (ModelTier.FAST, "rule"), slug


def test_ac2_1_workhorse_rules() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    for slug in (
        "claude-sonnet-4",
        "gpt-9.1-sol",
        "gpt-4o",
        "deepseek-v3",
        "claude-3-5-standard",
        "chat-model",
    ):
        assert classify_model_tier(slug) == (ModelTier.WORKHORSE, "rule"), slug


def test_ac2_1_rule_beats_metadata_and_invalid_default_tier_is_guarded() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    # AC2-1: a matching rule wins over a valid metadata default.
    assert classify_model_tier("deepseek-flash", default_tier="flagship") == (ModelTier.FAST, "rule")
    # AC2-1: an invalid default_tier must never raise ValueError; it falls through to inferred.
    assert classify_model_tier("acme-quantum-coder-7", default_tier="bogus") == (
        ModelTier.WORKHORSE,
        "inferred",
    )
    # A valid metadata default still applies when no rule matches.
    assert classify_model_tier("acme-quantum-coder-7", default_tier="flagship") == (
        ModelTier.FLAGSHIP,
        "metadata",
    )
    # explicit > rule
    assert classify_model_tier(
        "deepseek-flash", preferences={"model_tiers": {"deepseek-flash": "flagship"}}
    ) == (ModelTier.FLAGSHIP, "explicit")


def test_ac2_1_flagship_rules_are_word_bounded() -> None:
    from oh_bros.discovery.engine import classify_model_tier

    for slug in ("zero1-custom", "demo4-custom"):
        assert classify_model_tier(slug) == (ModelTier.WORKHORSE, "inferred"), slug


def test_ac2_1_priors_tier_rules_cover_contract_tokens() -> None:
    from oh_bros.discovery.engine import load_priors

    rules = load_priors().get("tier_rules") or {}
    expected = {
        "fast": ("flash", "haiku", "mini", "lite", "nano", "terra", "luna"),
        "flagship": ("opus", "astra", "reasoner", "gpt-5.4", "o3", "deepseek-r1", "pro", "max"),
        "workhorse": ("sonnet", "sol", "standard", "chat", "gpt-4o", "deepseek-v3"),
    }
    for tier, tokens in expected.items():
        rule = rules.get(tier)
        assert isinstance(rule, str) and rule, tier
        for token in tokens:
            assert re.search(rule, token, re.IGNORECASE), (tier, token, rule)
    assert not re.search(rules["flagship"], "zero1-custom", re.IGNORECASE)
    assert not re.search(rules["flagship"], "demo4-custom", re.IGNORECASE)


# ─────────────────────────────────────────────────────────────────────────────
# AC2-2: one shared infer_model_family + proxy-aware family mapping
# ─────────────────────────────────────────────────────────────────────────────


def test_ac2_2_infer_model_family_is_the_same_object_in_both_modules() -> None:
    from oh_bros.adapters import deepseek_harness
    from oh_bros.discovery import engine

    assert engine.infer_model_family is deepseek_harness.infer_model_family


def test_ac2_2_infer_model_family_mapping_and_fallback() -> None:
    from oh_bros.adapters import deepseek_harness
    from oh_bros.discovery import engine

    expected = {
        "gpt-6.2-astra": "openai",
        "zero1-custom": "unknown",
        "demo4-custom": "unknown",
        "deepseek-codex": "deepseek",
        "claude-opus-5.5": "anthropic",
        "gemini-2.5-pro": "google",
        "o3-custom": "openai",
        "astra-proxy": "openai",
        "sol-proxy": "openai",
        "terra-proxy": "openai",
        "luna-proxy": "openai",
    }
    for model_name, family in expected.items():
        assert engine.infer_model_family(model_name) == family, model_name
        assert deepseek_harness.infer_model_family(model_name) == family, model_name
    assert engine.infer_model_family("acme-quantum-coder-7", fallback="custom") == "custom"


def _write_codex_catalog(tmp_path: Path) -> Path:
    codex_home = tmp_path / "codex_home"
    codex_home.mkdir(parents=True, exist_ok=True)
    (codex_home / "config.toml").write_text('model = "acme-quantum-coder-7"\n', encoding="utf-8")
    (codex_home / "models_cache.json").write_text(
        json.dumps({"models": [{"slug": "acme-quantum-coder-7"}, {"slug": "gpt-5.4"}]}),
        encoding="utf-8",
    )
    return codex_home


@pytest.mark.parametrize("env_key", ["OPENAI_BASE_URL", "CODEX_BASE_URL"])
def test_ac2_2_codex_custom_non_openai_host_falls_back_to_unknown(
    spec_paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env_key: str
) -> None:
    monkeypatch.setenv("CODEX_HOME", str(_write_codex_catalog(tmp_path)))
    monkeypatch.setenv(env_key, "https://proxy.example.com/v1")

    codex = next(record for record in _discover(spec_paths) if record.agent_id == "codex")
    families = {option.slug: option.family for option in codex.model_options}
    # An unrecognized slug behind a custom proxy must never masquerade as OpenAI.
    assert families["acme-quantum-coder-7"] == "unknown"
    # Intrinsically identifiable models keep their true family.
    assert families["gpt-5.4"] == "openai"


@pytest.mark.parametrize("env_key", ["OPENAI_BASE_URL", "CODEX_BASE_URL"])
def test_ac2_2_codex_official_openai_host_keeps_openai_fallback(
    spec_paths: OhBrosPaths, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env_key: str
) -> None:
    monkeypatch.setenv("CODEX_HOME", str(_write_codex_catalog(tmp_path)))
    monkeypatch.setenv(env_key, "https://api.openai.com/v1")

    codex = next(record for record in _discover(spec_paths) if record.agent_id == "codex")
    families = {option.slug: option.family for option in codex.model_options}
    assert families["acme-quantum-coder-7"] == "openai"


# ─────────────────────────────────────────────────────────────────────────────
# AC2-3: host-native family written by the hook, applied to discovery/review
# ─────────────────────────────────────────────────────────────────────────────


def test_ac2_3_pre_invocation_writes_host_model_and_discovery_applies_family(
    spec_paths: OhBrosPaths,
) -> None:
    from oh_bros.discovery.engine import resolve_host_native_family
    from oh_bros.hooks_cmd import handle_pre_invocation

    host_model = spec_paths.data_dir / "host_model.json"
    assert not host_model.exists()

    handle_pre_invocation({"modelName": "claude-opus-5.5", "conversationId": "c1"})

    assert host_model.is_file()
    payload = json.loads(host_model.read_text(encoding="utf-8"))
    assert isinstance(payload, dict) and payload
    assert resolve_host_native_family(spec_paths)[0] == "anthropic"

    natives = _native_records(_discover(spec_paths))
    assert {record.agent_id for record in natives} == {
        "native:research",
        "native:browser",
        "native:self",
    }
    for record in natives:
        assert record.family == "anthropic", record.agent_id
        assert record.model_options, record.agent_id
        assert all(option.family == "anthropic" for option in record.model_options), record.agent_id


def test_ac2_3_pre_invocation_ignores_auto_model_name(spec_paths: OhBrosPaths) -> None:
    from oh_bros.hooks_cmd import handle_pre_invocation

    host_model = spec_paths.data_dir / "host_model.json"
    handle_pre_invocation({"modelName": "auto", "conversationId": "c-auto"})
    assert not host_model.exists()

    handle_pre_invocation({"modelName": "claude-opus-5.5", "conversationId": "c-auto"})
    before = host_model.read_text(encoding="utf-8")
    handle_pre_invocation({"modelName": "auto", "conversationId": "c-auto"})
    assert host_model.read_text(encoding="utf-8") == before


def test_ac2_3_workspace_diff_blind_review_uses_dynamic_host_family(
    spec_paths: OhBrosPaths, tmp_path: Path
) -> None:
    from oh_bros.hooks_cmd import handle_pre_invocation

    handle_pre_invocation({"modelName": "claude-opus-5.5", "conversationId": "c1"})

    project = tmp_path / "review_project"
    project.mkdir()
    (project / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    ledger = Ledger(spec_paths.db_path)
    ledger.prepare_task(
        run_id="r-host-family",
        request_id="review-1",
        project_root=str(project),
        brief=TaskBrief(goal="Review the live workspace", role=TaskRole.VERIFY_REVIEW),
        agent_id="native:self",
        family="anthropic",
        model=None,
        effort=None,
    )

    pack = build_blind_review_pack(
        "r-host-family", target="workspace_diff", ledger=ledger, paths=spec_paths
    )
    assert "anthropic" in pack.implementer_families
    assert "google" not in pack.implementer_families


def test_ac2_3_host_native_family_precedence_and_default(
    spec_paths: OhBrosPaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    from oh_bros.discovery.engine import resolve_host_native_family
    from oh_bros.hooks_cmd import handle_pre_invocation

    # 1. Default when nothing is configured.
    assert resolve_host_native_family(spec_paths) == ("google", "default")

    # 2. host_model.json written by the hook.
    handle_pre_invocation({"modelName": "claude-opus-5.5", "conversationId": "c-priority"})
    assert resolve_host_native_family(spec_paths)[0] == "anthropic"

    # 3. OH_BROS_HOST_MODEL beats host_model.json.
    monkeypatch.setenv("OH_BROS_HOST_MODEL", "deepseek")
    assert resolve_host_native_family(spec_paths)[0] == "deepseek"

    # 4. machine.yaml host_model_family beats the environment and the hook file.
    _write_yaml(spec_paths.config_dir / "machine.yaml", {"host_model_family": "google"})
    assert resolve_host_native_family(spec_paths)[0] == "google"
    assert all(record.family == "google" for record in _native_records(_discover(spec_paths)))


# ─────────────────────────────────────────────────────────────────────────────
# AC2-4: strict unknown-family exclusion for DESIGN/EXPLORE and every role
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("role", [TaskRole.DESIGN, TaskRole.EXPLORE])
def test_ac2_4_design_and_explore_reject_unknown_family_when_google_excluded(
    spec_paths: OhBrosPaths, role: TaskRole
) -> None:
    router = Router(Ledger(spec_paths.db_path), paths=spec_paths)
    agent = _unknown_family_agent()

    brief = TaskBrief(
        role=role,
        risk=RiskLevel.LOW,
        goal="exclude google",
        access=AccessMode.READ_ONLY,
        exclude_families=["google"],
    )
    decision = router.route(brief, [agent])
    assert decision.selected_agent is None
    assert any("unknown" in reason.casefold() for reason in decision.filtered_out.values())

    # Control: without exclusions the same unknown-family catalog stays routable.
    control = router.route(
        TaskBrief(role=role, risk=RiskLevel.LOW, goal="no exclusions"), [agent]
    )
    assert control.selected_agent is not None
    assert control.selected_family == "unknown"


@pytest.mark.parametrize("role", list(TaskRole))
@pytest.mark.parametrize("exclude_families", [["google"], ["anthropic"]])
def test_ac2_4_every_role_rejects_unknown_family_for_any_nonempty_exclusion(
    spec_paths: OhBrosPaths, role: TaskRole, exclude_families: list[str]
) -> None:
    router = Router(Ledger(spec_paths.db_path), paths=spec_paths)
    brief = TaskBrief(
        role=role,
        risk=RiskLevel.LOW,
        goal="strict unknown exclusion",
        access=AccessMode.READ_ONLY,
        exclude_families=exclude_families,
    )
    decision = router.route(brief, [_unknown_family_agent()])
    assert decision.selected_agent is None
    assert any("unknown" in reason.casefold() for reason in decision.filtered_out.values())
