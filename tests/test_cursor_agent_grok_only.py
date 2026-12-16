"""Grok Build (cursor-agent) only ever runs xAI Grok models: discovery filter, default choice, adapter guard."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from oh_bros import runner
from oh_bros.adapters import cursor_agent
from oh_bros.adapters.codex import CodexAdapter
from oh_bros.adapters.cursor_agent import (
    CursorAgentAdapter,
    CursorModelPolicyError,
    CursorSandboxPolicyError,
    is_grok_model,
)
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    CredentialStatus,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    TaskBrief,
    TaskRole,
    TaskState,
)
from oh_bros.discovery import credentials, engine
from oh_bros.execution import sandbox_policy
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE
from oh_bros.host_family import infer_model_family
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.routing.circuit_breaker import channel_breaker_key
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger
from test_wave2b_runner_review_spec import _prepare, _project
from test_windows_sandbox_policy import _agent

GROK = "grok-4.7"
CLAUDE = "claude-opus-5-thinking-high"
NO_GROK_NOTE = "No Grok models available for Grok Build"
MIXED_CATALOG = "\n".join([
    "auto",
    "xai/auto",
    "composer-2[provider=grok]",
    "grokqwen-1",
    f"{CLAUDE} (current)",
    "composer-2 (default)",
    "gpt-5.4[reasoning=high,context=1m]",
    "gemini-3-pro",
    "grok-4.1-fast",
    GROK,
    "grok-code-fast",
    "kimi-k2.5",
])


@pytest.fixture(autouse=True)
def isolated_homes(tmp_path, monkeypatch):
    for key, directory in (
        ("HOME", "home"), ("USERPROFILE", "home"), ("LOCALAPPDATA", "local"), ("APPDATA", "roaming"),
        ("XDG_CONFIG_HOME", "xdg"), ("CODEX_HOME", "codex"), ("CLAUDE_CONFIG_DIR", "claude"),
    ):
        monkeypatch.setenv(key, str(tmp_path / directory))


@pytest.fixture
def discovery(monkeypatch):
    for name in (
        "locate_claude_code", "locate_codex", "_quick_windows_codex_candidates", "locate_deepseek_harness",
        "locate_kimi_code", "locate_omp", "locate_cursor_agent", "locate_antigravity",
    ):
        monkeypatch.setattr(engine, name, lambda *_: [])
    paths = resolve_paths()
    ensure_dirs(paths)
    return engine.DiscoveryEngine(Ledger(paths.db_path), paths)


@pytest.fixture
def installed_cursor(discovery, tmp_path, monkeypatch):
    binary = tmp_path / "cursor-agent.exe"
    binary.touch()
    candidate = BinaryCandidate(path=str(binary), source="known", entry_type="exe", version="1.2.3")
    monkeypatch.setattr(engine, "locate_cursor_agent", lambda _: [candidate])
    auth = credentials.cursor_auth_file()
    auth.parent.mkdir(parents=True, exist_ok=True)
    auth.write_bytes(b"test credential")

    def discover(mode):
        return next(record for record in discovery.discover(mode=mode) if record.agent_id == "cursor-agent")

    return binary, auth, discover


@pytest.fixture
def cursor_login(tmp_path):
    """A bound Grok Build account: its own credential file and cli-config.json directory."""
    directory = tmp_path / "cursor"
    directory.mkdir()
    credential = directory / "auth.json"
    credential.write_bytes(b'{"token": "present"}')
    return directory, [str(credential)]


@pytest.fixture
def router():
    paths = resolve_paths()
    ensure_dirs(paths)
    return Router(Ledger(paths.db_path), paths)


def explore(**overrides):
    return TaskBrief(**(
        dict(goal="explore", role=TaskRole.EXPLORE, risk="low", access=AccessMode.READ_ONLY) | overrides
    ))


def fake_models(monkeypatch, binary: Path, catalog: str) -> list:
    calls = []

    def run(argv, **kwargs):
        calls.append(argv)
        assert argv == [str(binary), "models"]
        return subprocess.CompletedProcess(argv, 0, catalog, "")

    monkeypatch.setattr(engine.subprocess, "run", run)
    return calls


def inspect_bound(cursor_login, candidate, **kwargs):
    config, credential_paths = cursor_login
    return engine._inspect_cursor_agent_models(
        candidate, ["default"], {"CURSOR_CONFIG_DIR": str(config)}, bound=True,
        credential_paths=credential_paths, **kwargs,
    )


def cached_record(slugs: list[tuple[str, str]], default: str) -> AgentRecord:
    return AgentRecord(
        agent_id="cursor-agent", adapter="cursor-agent", display_name="Grok Build", vendor="cursor", family="cursor",
        selected_binary="cursor-agent.exe", default_model=default, models_source="cursor-agent models",
        model_options=[
            ModelOption(
                slug=slug, provider="cursor", family=infer_model_family(slug, fallback="cursor"), catalog_src=source,
            )
            for slug, source in slugs
        ],
    )


def grok_record(**overrides) -> AgentRecord:
    fields = dict(
        agent_id="cursor-agent", adapter="cursor-agent", display_name="Grok Build", vendor="cursor", family="xai",
        selected_binary="cursor-agent.exe", version="1.2.3", health=HealthLevel.L2,
        capabilities=["code_read", "code_write"], auth_state=AuthState.VERIFIED, default_model=GROK,
        efforts=["default"],
        model_options=[ModelOption(
            slug=GROK, provider="cursor", provider_channel="cursor:default", family="xai",
            tier=ModelTier.FLAGSHIP, efforts=["default"], credential=CredentialStatus.VERIFIED,
        )],
    )
    return AgentRecord(**(fields | overrides))


def build(tmp_path: Path, agent: AgentRecord, **overrides):
    args = dict(
        agent=agent, brief=TaskBrief(goal="Inspect workspace"), prompt_text="inspect", cwd=tmp_path / "ws",
        attempt_dir=tmp_path / "attempt", model=None, effort=None, resume_session_id=None,
        fallback_write_sandbox=False,
    )
    access = overrides.pop("access", None)
    if access is not None:
        args["brief"] = TaskBrief(goal="Inspect workspace", access=access)
    return CursorAgentAdapter().build_invocation(**(args | overrides))


def set_platform(monkeypatch, platform):
    monkeypatch.setattr(sandbox_policy, "sys", SimpleNamespace(platform=platform))
    monkeypatch.setattr(cursor_agent, "IS_WINDOWS", platform == "win32")


# ── Family filter and default selection ──────────────────────────────────────


@pytest.mark.parametrize(("slug", "expected"), [
    (GROK, True), ("GROK-4.1-FAST", True), ("grok-code-fast", True), ("xai/grok-4", False), (" grok-4 ", True),
    ("grok", True), ("grok.4", True), ("grok-4.7-high-fast", True), ("cursor-grok-4.5-low", True),
    ("grok-4.7[reasoning=high,context=1m]", True), ("grok-claude", False),
    ("xai/auto", False), ("xai/default", False), ("auto[provider=xai]", False),
    ("composer-2[provider=grok]", False), ("composer-grok-2", False), ("grokqwen-1", False),
    ("auto", False), ("default", False), ("", False), (None, False), (CLAUDE, False), ("gpt-5.4", False),
    ("composer-2", False), ("gemini-3-pro", False), ("kimi-k2.5", False), ("cursor-small", False),
])
def test_is_grok_model_accepts_only_explicit_grok_slugs(slug, expected):
    assert is_grok_model(slug) is expected


@pytest.mark.parametrize(("slugs", "configured", "expected"), [
    ([GROK, "grok-4.1", "grok-3"], None, GROK),
    (["grok-4", GROK], None, GROK),
    ([GROK, "grok-4"], None, GROK),
    ([GROK, "grok-4.10"], None, "grok-4.10"),
    (["grok-4.9", "grok-4.10"], None, "grok-4.10"),
    (["grok-4", "grok-4.0.1"], None, "grok-4.0.1"),
    (["grok-4.10.0.1", "grok-4.10"], None, "grok-4.10.0.1"),
    (["grok-4-fast-max", "grok-4-low"], None, "grok-4-low"),
    (["grok-4-low", "grok-4-medium", "grok-4-high", "grok-4-xhigh", "grok-4-max"], None, "grok-4-max"),
    (["grok-4-z", "grok-4-a"], None, "grok-4-a"),
    (["grok-4", "GROK-4"], None, "GROK-4"),
    ([GROK, "composer-grok-9"], "xai/auto", GROK),
    (["grok-4", "grok-4.1"], None, "grok-4.1"),
    (["grok-4.1", "grok-4.7-fast"], None, "grok-4.7-fast"),
    (["grok-4.7-fast", GROK], None, GROK),
    (["grok-4", "grok-4-high", "grok-4-xhigh"], None, "grok-4-xhigh"),
    (["grok-4", "grok-4-xhigh[context=1m]"], None, "grok-4-xhigh[context=1m]"),
    (["grok-code-fast", "grok-4.1-fast"], None, "grok-4.1-fast"),
    ([GROK, "grok-4.7[context=1m]"], None, GROK),
    ([CLAUDE, "gpt-5.4", "composer-2", "gemini-3-pro", "auto", "default", ""], None, None),
    ([], None, None),
    ([], GROK, GROK),
    ([GROK], CLAUDE, GROK),
    ([GROK], "auto", GROK),
    ([GROK], "default", GROK),
    ([GROK], "", GROK),
    ([GROK], "   ", GROK),
    ([GROK], "grok-4.1", "grok-4.1"),
])
def test_select_grok_default_truth_table(slugs, configured, expected):
    assert engine.select_grok_default(slugs, configured) == expected


def test_live_catalog_keeps_only_grok_models(tmp_path, monkeypatch, cursor_login):
    binary = tmp_path / "cursor-agent.exe"
    binary.touch()
    candidate = BinaryCandidate(path=str(binary), source="known", entry_type="exe", accessible=True)
    calls = fake_models(monkeypatch, binary, MIXED_CATALOG)
    options, provider, source, default, credential = inspect_bound(
        cursor_login, candidate, cached=None, fetch_live=True,
    )
    assert calls == [[str(binary), "models"]]
    assert [(o.slug, o.family) for o in options] == [
        ("grok-4.1-fast", "xai"), (GROK, "xai"), ("grok-code-fast", "xai"),
    ]
    assert all(infer_model_family(o.slug) == "xai" for o in options)
    # The CLI's own current/default model (Claude) is never adopted as the Grok Build default.
    assert (provider, source, default, credential) == ("cursor", "cursor-agent models", GROK, CredentialStatus.PRESENT)


@pytest.mark.parametrize(("default", "expected"), [
    (CLAUDE, GROK), ("composer-2", GROK), ("auto", GROK), ("grok-4.1-fast", "grok-4.1-fast"),
])
def test_cached_catalog_keeps_only_grok_models(tmp_path, monkeypatch, cursor_login, default, expected):
    monkeypatch.setattr(engine.subprocess, "run", lambda *a, **k: pytest.fail("a cached catalog must not run the CLI"))
    cached = cached_record([
        ("auto", "discovered"), (CLAUDE, "discovered"), ("composer-2", "discovered"), (GROK, "discovered"),
        ("grok-4.1-fast", "discovered"), ("claude-user-slug", "user"), ("auto[provider=xai]", "discovered"),
    ], default=default)
    options, provider, source, slug, credential = inspect_bound(cursor_login, None, cached=cached, fetch_live=False)
    assert [(o.slug, o.family, o.catalog_src) for o in options] == [
        (GROK, "xai", "discovered"), ("grok-4.1-fast", "xai", "discovered"),
    ]
    assert (provider, source, slug, credential) == ("cursor", "cursor-agent models", expected, CredentialStatus.PRESENT)


def test_stale_non_grok_cache_leaves_no_grok_option(tmp_path, monkeypatch, cursor_login):
    monkeypatch.setattr(engine.subprocess, "run", lambda *a, **k: pytest.fail("a cached catalog must not run the CLI"))
    cached = cached_record(
        [("auto", "discovered"), ("composer-2", "discovered"), (CLAUDE, "discovered"), ("default", "discovered")],
        default="composer-2",
    )
    options, provider, source, default, credential = inspect_bound(cursor_login, None, cached=cached, fetch_live=False)
    assert (options, provider, source, default) == ([], "cursor", "cursor-agent models", None)
    assert credential == CredentialStatus.PRESENT


@pytest.mark.parametrize(("config_key", "configured", "expected"), [
    ("model", "grok-4.1", "grok-4.1"),
    ("selectedModel", "grok-4.7-private", "grok-4.7-private"),
    ("model", CLAUDE, GROK),
    ("model", "auto", GROK),
])
def test_configured_default_is_used_only_when_grok(
    tmp_path, monkeypatch, cursor_login, config_key, configured, expected,
):
    binary = tmp_path / "cursor-agent.exe"
    binary.touch()
    candidate = BinaryCandidate(path=str(binary), source="known", entry_type="exe", accessible=True)
    fake_models(monkeypatch, binary, MIXED_CATALOG)
    config, _ = cursor_login
    (config / "cli-config.json").write_text(json.dumps({config_key: {"modelId": configured}}), encoding="utf-8")
    options, _, _, default, _ = inspect_bound(cursor_login, candidate, cached=None, fetch_live=True)
    assert default == expected
    assert expected in [o.slug for o in options]
    assert {o.family for o in options} == {"xai"}


def test_zero_grok_catalog_leaves_grok_build_unroutable(discovery, installed_cursor, monkeypatch, router):
    binary, _, discover = installed_cursor
    calls = fake_models(monkeypatch, binary, f"auto\n{CLAUDE} (default)\ncomposer-2\ngpt-5.4\n")
    records = [discover(mode) for mode in ("full", "quick")]
    assert calls == [[str(binary), "models"]]
    for record in records:
        assert (record.model_options, record.models, record.models_by_tier) == ([], [], {})
        assert record.default_model == "default"
        assert record.auth_state == AuthState.VERIFIED
        assert NO_GROK_NOTE in record.notes
        decision = router.route(explore(), [record])
        assert (decision.selected_agent, decision.selected_model) == (None, None)
        assert decision.degraded_reason.startswith("No eligible agent for 'explore'.")
    decision = router.route(explore(), [records[1], _agent("codex")])
    assert decision.selected_agent.agent_id == "codex"


def test_missing_login_without_grok_models_stays_required(discovery, installed_cursor, monkeypatch, router):
    _, auth, discover = installed_cursor
    auth.unlink()
    monkeypatch.setattr(engine.subprocess, "run", lambda *a, **k: pytest.fail("no login: `models` must not run"))
    for record in (discover("full"), discover("quick")):
        assert record.model_options == []
        assert record.auth_state == AuthState.REQUIRED
        assert any("cursor-agent login" in note for note in record.notes)
        assert NO_GROK_NOTE in record.notes
        assert router.route(explore(), [record]).selected_agent is None


def test_empty_grok_probe_leaves_no_breakers_and_rediscovery_routes(discovery, installed_cursor, monkeypatch, router):
    binary, _, discover = installed_cursor
    fake_models(monkeypatch, binary, f"auto\n{CLAUDE}")
    monkeypatch.setattr(discovery, "_exec_probe", lambda **kwargs: pytest.fail("empty catalog spawned a probe"))
    empty = discover("probe")
    assert discovery.ledger.list_breakers() == []
    assert empty.mode_probes == {}
    fake_models(monkeypatch, binary, GROK)
    recovered = discover("full")
    assert router.route(explore(agent="cursor-agent"), [recovered]).selected_model == GROK


@pytest.mark.parametrize("agent_id", ["cursor-agent", "cursor-team"])
def test_missing_login_blocks_configured_grok_pin(discovery, installed_cursor, monkeypatch, router, agent_id):
    _, auth, _ = installed_cursor
    auth.unlink()
    monkeypatch.setattr(engine.subprocess, "run", lambda *a, **k: pytest.fail("no login: models must not run"))
    if agent_id == "cursor-agent":
        save_yaml_file(discovery.paths.config_dir / "preferences.yaml", {"model_catalog": {
            agent_id: {"cursor": [GROK]},
        }})
    else:
        save_yaml_file(discovery.paths.config_dir / "custom_agents.yaml", {"agents": {
            agent_id: {"adapter": "cursor-agent", "models": [GROK]},
        }})
    for mode in ("full", "quick"):
        record = next(rec for rec in discovery.discover(mode=mode) if rec.agent_id == agent_id)
        decision = router.route(explore(agent=agent_id, model=GROK), [record])
        assert (decision.selected_agent, decision.selected_model) == (None, None)
        assert [(o.slug, o.credential) for o in record.model_options] == [(GROK, CredentialStatus.MISSING)]
        assert record.auth_state == AuthState.REQUIRED


def test_empty_catalog_requires_all_bound_credentials(discovery, installed_cursor, cursor_login):
    directory, paths = cursor_login
    save_yaml_file(discovery.paths.config_dir / "custom_agents.yaml", {"agents": {
        "cursor-team": {"adapter": "cursor-agent", "credential_paths": [*paths, str(directory / "missing.json")]},
    }})
    record = next(rec for rec in discovery.discover(mode="quick") if rec.agent_id == "cursor-team")
    assert record.model_options == []
    assert record.auth_state == AuthState.REQUIRED
    assert any("cursor-agent login" in note for note in record.notes)


def test_empty_catalog_honours_channel_auth_breaker(discovery, installed_cursor):
    _, _, discover = installed_cursor
    initial = discover("quick")
    key = channel_breaker_key(initial.provider_channel)
    discovery.breakers.record_failure(
        key=key, failure_kind=FailureKind.AUTH_EXPIRED, reason="expired", cred_fingerprint=initial.credential_fingerprint,
    )
    record = discover("quick")
    assert record.model_options == []
    assert record.auth_state == AuthState.REQUIRED
    assert record.breaker.key == key
    assert record.breaker.failure_kind == FailureKind.AUTH_EXPIRED


@pytest.mark.parametrize("config, expected", [
    ({"models": ["claude-opus-4-8"]}, []),
    ({"model": "claude-opus-4-8"}, []),
    ({"default_model": "claude-opus-4-8", "models": ["composer-grok-2", GROK]}, [GROK]),
])
def test_custom_cursor_drops_non_grok_models(discovery, installed_cursor, router, config, expected):
    save_yaml_file(discovery.paths.config_dir / "custom_agents.yaml", {"agents": {
        "cursor-team": {"adapter": "cursor-agent", **config},
    }})
    record = next(rec for rec in discovery.discover(mode="quick") if rec.agent_id == "cursor-team")
    assert record.models == expected
    assert record.default_model == (GROK if expected else "default")
    assert any("claude-opus-4-8" in note for note in record.notes)
    assert router.route(explore(agent="cursor-team", model="claude-opus-4-8"), [record]).selected_agent is None
    if expected:
        assert any("composer-grok-2" in note for note in record.notes)
        assert router.route(explore(agent="cursor-team", model=GROK), [record]).selected_model == GROK
    else:
        assert NO_GROK_NOTE in record.notes


def test_user_model_catalog_drops_non_grok_and_keeps_grok(discovery, installed_cursor, tmp_path, monkeypatch):
    binary, _, discover = installed_cursor
    save_yaml_file(discovery.paths.config_dir / "preferences.yaml", {"model_catalog": {"cursor-agent": {"cursor": [
        CLAUDE, "grok-4.7-private", "xai/default",
    ]}}})
    fake_models(monkeypatch, binary, MIXED_CATALOG)
    expected = {
        "grok-4.1-fast": "discovered", GROK: "discovered", "grok-code-fast": "discovered",
        "grok-4.7-private": "user",
    }
    records = [discover(mode) for mode in ("full", "quick")]
    assert [{o.slug: o.catalog_src for o in record.model_options} for record in records] == [expected, expected]
    assert all(record.default_model == GROK for record in records)
    for record in records:
        assert all(any(slug in note for note in record.notes) for slug in (CLAUDE, "xai/default"))
    routing = Router(Ledger(discovery.paths.db_path), discovery.paths)
    decision = routing.route(explore(model=CLAUDE), [records[0]])
    assert (decision.selected_agent, decision.selected_model) == (None, None)
    with pytest.raises(CursorModelPolicyError, match=re.escape(f"'{CLAUDE}' is not a Grok model")):
        build(tmp_path, records[0], model=CLAUDE)
    decision = routing.route(explore(model="grok-4.7-private"), [records[0]])
    assert decision.selected_model == "grok-4.7-private"
    argv = build(tmp_path, records[0], model=decision.selected_model).argv
    assert argv[argv.index("--model") + 1] == "grok-4.7-private"


# ── Router: pins and an empty Grok catalog ────────────────────────────────────


@pytest.mark.parametrize("agent_id", ["cursor-agent", "cursor-team"])
def test_router_filters_stale_mixed_cursor_options(router, agent_id):
    record = grok_record(agent_id=agent_id)
    bogus = "composer-2[provider=grok]"
    record.model_options.insert(0, record.model_options[0].model_copy(update={"slug": bogus}))
    assert [o.slug for o in router._options(record, {})] == [GROK]
    assert router.route(explore(agent=agent_id, model=bogus), [record]).selected_agent is None


@pytest.mark.parametrize("pinned_agent", ["cursor-agent", "auto"])
def test_router_rejects_a_non_grok_pin_in_strict_mode(router, pinned_agent):
    decision = router.route(explore(agent=pinned_agent, model=CLAUDE), [grok_record()])
    requested = pinned_agent if pinned_agent != "auto" else CLAUDE
    unavailable = "no matching model or provider channel in the catalog"
    assert (decision.selected_agent, decision.selected_model) == (None, None)
    assert decision.degraded_reason.startswith(f"Requested pin '{requested}' unavailable ({unavailable}).")
    assert decision.filtered_out == {requested: unavailable}


def test_router_prefer_pin_never_falls_back_to_the_non_grok_model(router):
    decision = router.route(explore(agent="cursor-agent", model=CLAUDE, pin_mode="prefer"), [grok_record()])
    assert (decision.selected_agent.agent_id, decision.selected_model) == ("cursor-agent", GROK)
    assert decision.degraded_reason.startswith("Requested pin 'cursor-agent' unavailable")


def test_router_leaves_grok_build_unroutable_without_grok_options(router):
    empty = grok_record(default_model="default", model_options=[])
    assert router._options(empty, {}) == []
    assert router.route(explore(), [empty]).selected_agent is None
    decision = router.route(explore(model="default"), [empty])
    assert (decision.selected_agent, decision.selected_model) == (None, None)
    assert router.route(explore(), [empty, _agent("codex")]).selected_agent.agent_id == "codex"


# ── Adapter guard ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(("model", "default_model", "offending"), [
    (CLAUDE, GROK, CLAUDE),
    ("composer-2", GROK, "composer-2"),
    ("xai/auto", GROK, "xai/auto"),
    (None, "auto[provider=xai]", "auto[provider=xai]"),
    ("gpt-5.4[reasoning=high,context=1m]", GROK, "gpt-5.4[reasoning=high,context=1m]"),
    ("gemini-3-pro", None, "gemini-3-pro"),
    (None, CLAUDE, CLAUDE),
    ("default", CLAUDE, CLAUDE),
    ("auto", "composer-2", "composer-2"),
    (None, "auto", "auto"),
    ("auto", "default", "default"),
    (None, None, "default"),
    ("", "", "default"),
])
def test_adapter_fails_closed_without_a_grok_model(tmp_path, model, default_model, offending):
    with pytest.raises(CursorModelPolicyError, match=re.escape(f"'{offending}' is not a Grok model")) as error:
        build(tmp_path, grok_record(default_model=default_model), model=model, attempt_dir=tmp_path / "attempt")
    assert str(error.value).startswith("Grok Build only supports Grok models;")
    assert error.value.remediation
    assert isinstance(error.value, CursorSandboxPolicyError)
    assert not (tmp_path / "attempt").exists(), "the guard must fire before any invocation side effect"


@pytest.mark.parametrize(("model", "default_model", "expected"), [
    (None, GROK, GROK), ("default", GROK, GROK), ("DEFAULT", GROK, GROK), ("auto", GROK, GROK), ("", GROK, GROK),
    (GROK, CLAUDE, GROK),
    (f"  {GROK}  ", None, GROK),
    ("grok-4.1-fast", None, "grok-4.1-fast"),
    ("grok-4.7[reasoning=high,context=1m]", None, "grok-4.7[reasoning=high,context=1m]"),
    (None, "grok-code-fast", "grok-code-fast"),
    (None, " grok-4.1 ", "grok-4.1"),
])
@pytest.mark.parametrize("access", [AccessMode.READ_ONLY, AccessMode.WRITE])
def test_adapter_always_passes_an_explicit_grok_model(tmp_path, monkeypatch, access, model, default_model, expected):
    set_platform(monkeypatch, "linux")
    argv = build(tmp_path, grok_record(default_model=default_model), model=model, access=access).argv
    assert isinstance(argv, list)
    assert argv.count("--model") == 1
    assert argv[argv.index("--model") + 1] == expected
    assert ("--force" in argv) is (access == AccessMode.WRITE)
    assert "--approve-mcps" not in argv


def test_windows_native_write_keeps_reporting_the_sandbox_opt_in_first(tmp_path, monkeypatch):
    set_platform(monkeypatch, "win32")
    with pytest.raises(CursorSandboxPolicyError, match="cursor-agent has no OS sandbox on Windows") as error:
        build(tmp_path, grok_record(default_model=CLAUDE), access=AccessMode.WRITE, sandbox_mode=SANDBOX_NATIVE)
    assert not isinstance(error.value, CursorModelPolicyError)


def test_effort_note_compares_against_the_resolved_model(tmp_path):
    spec = build(tmp_path, grok_record(default_model="grok-4-high"), effort="high")
    assert spec.argv[spec.argv.index("--model") + 1] == "grok-4-high"
    assert spec.notes == []
    spec = build(tmp_path, grok_record(default_model="grok-4-high"), effort="low")
    assert len(spec.notes) == 1 and "standalone effort 'low'" in spec.notes[0]


def test_probe_reports_the_model_policy_without_spawning(tmp_path, monkeypatch):
    set_platform(monkeypatch, "linux")
    paths = resolve_paths()
    ensure_dirs(paths)
    discovery_engine = engine.DiscoveryEngine(Ledger(paths.db_path), paths=paths)
    monkeypatch.setattr(discovery_engine, "_exec_probe", lambda **kwargs: pytest.fail("a non-Grok model was spawned"))
    record = grok_record(default_model=CLAUDE, model_options=[])
    discovery_engine._run_l3_probes(record, cwd=tmp_path)
    read_only = record.mode_probes["read_only"]
    assert read_only.passed is False
    assert str(read_only.reason).startswith(f"Grok Build only supports Grok models; '{CLAUDE}' is not a Grok model.")
    assert record.mode_probes["write"].passed is False
    assert discovery_engine.ledger.list_breakers() == []


def test_runner_blocks_a_non_grok_default_before_spawn(tmp_path, monkeypatch):
    paths, _, task_id = _prepare(_project(tmp_path), explore(), "grok-only", agent=_agent("cursor-agent"))
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *args, **kwargs: pytest.fail("non-Grok model spawned"))
    result = runner.execute_task(task_id, paths=paths)
    assert result.state == TaskState.FAILED
    assert result.observed.failure_kind == FailureKind.PERMISSION_BLOCKED
    assert result.observed.failure_detail.startswith(
        "Grok Build only supports Grok models; 'default' is not a Grok model."
    )


# ── Other harnesses are unchanged ────────────────────────────────────────────


def test_other_harnesses_keep_their_models_and_implicit_default(discovery, tmp_path, monkeypatch, router):
    binary = tmp_path / "claude.exe"
    binary.touch()
    candidate = BinaryCandidate(path=str(binary), source="known", entry_type="exe", version="1.2.3")
    monkeypatch.setattr(engine, "locate_claude_code", lambda _: [candidate])
    for key in credentials._MODEL_ENV_KEYS | {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"}:
        monkeypatch.delenv(key, raising=False)
    record = next(item for item in discovery.discover(mode="quick") if item.agent_id == "claude-code")
    assert [(o.slug, o.family) for o in record.model_options] == [
        ("opus", "anthropic"), ("sonnet", "anthropic"), ("haiku", "anthropic"),
    ]
    assert record.default_model == "opus"
    options, provider, source, default = engine._inspect_local_models("codex", ["low", "high"], {}, allow_default_paths=False)
    assert [(o.slug, o.provider, o.credential) for o in options] == [("default", "openai", CredentialStatus.UNKNOWN)]
    assert (provider, source, default) == ("openai", "unknown", "default")

    codex = AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai", family="openai",
        selected_binary="codex.exe", version="1.2.3", health=HealthLevel.L2, capabilities=["code_read"],
        auth_state=AuthState.VERIFIED, default_model="default",
    )
    assert [o.slug for o in router._options(codex, {})] == ["default"]
    reused = codex.model_copy(update={"agent_id": "cursor-team", "adapter": "cursor-agent"})
    assert router._options(reused, {}) == []


def test_other_adapter_still_accepts_non_grok_models(tmp_path):
    codex = AgentRecord(
        agent_id="codex", adapter="codex", display_name="Codex", vendor="openai", family="openai",
        selected_binary="codex.exe", default_model="gpt-5.4",
    )
    spec = CodexAdapter().build_invocation(
        agent=codex, brief=TaskBrief(goal="Inspect", access=AccessMode.READ_ONLY), prompt_text="inspect", cwd=tmp_path,
        attempt_dir=tmp_path / "attempt", model="gpt-5.4", effort=None, resume_session_id=None,
        fallback_write_sandbox=False,
    )
    argv = spec.argv
    assert isinstance(argv, list) and argv[argv.index("-m") + 1] == "gpt-5.4"
