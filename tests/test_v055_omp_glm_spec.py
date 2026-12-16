"""v0.5.5 Slice 3: first-class ``omp`` (oh-my-pi) CLI, GLM/Grok/Qwen discovery, and governance gates.

Every test is hermetic: the suite ``conftest`` fixture clears host ``omp`` roots, and the tests
below pin ``PI_CODING_AGENT_DIR`` (or explicitly delete it) so no host install or credentials leak
into discovery. No live CLI or network call is made.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from oh_bros import hooks_cmd, runner
from oh_bros.adapters.base import ADAPTER_AUTH_ENV_KEYS, NormalizedEvent
from oh_bros.adapters.omp import OmpAdapter, build_omp_env, prepare_omp_env
from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    BinaryCandidate,
    CredentialStatus,
    ExecutorKind,
    FailureKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    TaskBrief,
)
from oh_bros.discovery import engine as engine_module
from oh_bros.discovery.credentials import capture_credential_fingerprint, resolve_omp_agent_dir
from oh_bros.discovery.engine import (
    DiscoveryEngine,
    _inspect_omp_models,
    classify_model_tier,
    infer_model_family,
    load_priors,
)
from oh_bros.discovery.locators import locate_omp
from oh_bros.execution.sandbox_policy import SANDBOX_NATIVE, SANDBOX_WORKTREE_UNCONFINED
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality.blind_review import sanitize_blind_review_text
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.ui import service as svc

OMP_SECRET = "SENTINEL_OMP_DB_SECRET_2f6c1a"
OMP_SALT = "SENTINEL_OMP_DB_SALT_9d4e7b"


# ─────────────────────────────────────────────────────────────────────────────
# Fixtures & helpers
# ─────────────────────────────────────────────────────────────────────────────


@pytest.fixture()
def oh_env(tmp_path: Path) -> object:
    paths = resolve_paths()  # conftest points every root at tmp_path
    ensure_dirs(paths)
    return paths


def _option(slug: str, efforts: list[str] | None = None) -> ModelOption:
    return ModelOption(
        slug=slug,
        provider="zhipu-coding-plan",
        provider_channel="zhipu-coding-plan:default",
        family="zhipu",
        tier=ModelTier.FLAGSHIP,
        tier_src="explicit",
        efforts=efforts if efforts is not None else ["low", "high", "max"],
        credential=CredentialStatus.VERIFIED,
    )


def _omp_agent(
    *, selected_binary: str | None = None, candidates: list[BinaryCandidate] | None = None,
) -> AgentRecord:
    return AgentRecord(
        agent_id="omp",
        adapter="omp",
        display_name="Oh My Pi",
        vendor="omp",
        family="zhipu",
        executor=ExecutorKind.CLI,
        capabilities=["code_read", "code_write", "shell"],
        selected_binary=selected_binary or sys.executable,
        selected_entry_type="exe",
        version="1.2.3",
        health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED,
        default_model="glm-5.4",
        model_options=[_option("glm-5.4")],
        efforts=["low", "high", "max"],
        candidates=candidates or [],
    )


def _brief(access: AccessMode = AccessMode.READ_ONLY, **kwargs: object) -> TaskBrief:
    return TaskBrief(goal="Run omp", access=access, **kwargs)


def _invoke(
    *,
    access: AccessMode = AccessMode.READ_ONLY,
    sandbox_mode: str = SANDBOX_NATIVE,
    model: str | None = None,
    effort: str | None = None,
    resume_session_id: str | None = None,
    resume_access: AccessMode | None = None,
    disable_shell_tools: bool = False,
    prompt: str = "omp prompt 雪",
) -> object:
    return OmpAdapter().build_invocation(
        agent=_omp_agent(),
        brief=_brief(access),
        prompt_text=prompt,
        cwd=Path.cwd(),
        attempt_dir=Path.cwd(),
        model=model,
        effort=effort,
        resume_session_id=resume_session_id,
        fallback_write_sandbox=False,
        sandbox_mode=sandbox_mode,
        disable_shell_tools=disable_shell_tools,
        resume_access=resume_access,
    )


def _make_omp_home(tmp_path: Path) -> Path:
    agent_dir = tmp_path / "omp_agent"
    agent_dir.mkdir(parents=True)
    with closing(sqlite3.connect(agent_dir / "agent.db")) as db, db:
        db.execute(
            "CREATE TABLE auth_credentials (provider TEXT, data TEXT, salt TEXT, disabled_cause TEXT)"
        )
        db.executemany(
            "INSERT INTO auth_credentials(provider, data, salt, disabled_cause) VALUES (?, ?, ?, ?)",
            [
                ("zhipu-coding-plan", OMP_SECRET, OMP_SALT, None),
                ("xai", OMP_SECRET, OMP_SALT, None),
                ("disabled-provider", OMP_SECRET, OMP_SALT, "quota_exhausted"),
            ],
        )
    with closing(sqlite3.connect(agent_dir / "models.db")) as db, db:
        db.execute("CREATE TABLE model_cache (provider_id TEXT, models TEXT)")
        db.executemany(
            "INSERT INTO model_cache(provider_id, models) VALUES (?, ?)",
            [
                ("zhipu-coding-plan", json.dumps([
                    {"id": "glm-5.4", "thinking": ["low", "high", "max"]},
                    {"id": "glm-5.3-flash", "thinking": ["low", "high"]},
                ])),
                ("xai", json.dumps([{"id": "grok-4.7", "thinking": ["low", "high", "max"]}])),
                ("disabled-provider", json.dumps([{"id": "glm-5.3"}])),
                ("unauth-provider", json.dumps([{"id": "glm-5-turbo"}])),
            ],
        )
    (agent_dir / "config.yml").write_text(
        yaml.safe_dump({"modelRoles": {"default": "zhipu-coding-plan/glm-5.3"}}), encoding="utf-8",
    )
    (agent_dir / "models.yml").write_text(yaml.safe_dump({"models": {}}), encoding="utf-8")
    return agent_dir


def _exe(directory: Path, name: str | None = None) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (name or ("omp.exe" if os.name == "nt" else "omp"))
    path.write_bytes(b"MZ")
    if os.name != "nt":
        path.chmod(0o755)
    return path


def _tool_decision(command: str) -> str:
    payload = {"toolCall": {"name": "run_command", "args": {"CommandLine": command}}}
    return str(hooks_cmd.handle_pre_tool(payload)["decision"])


# ─────────────────────────────────────────────────────────────────────────────
# 1. OmpAdapter invocation
# ─────────────────────────────────────────────────────────────────────────────


def test_conftest_isolates_host_omp_roots(tmp_path: Path) -> None:
    assert Path(os.environ["PI_CODING_AGENT_DIR"]).is_relative_to(tmp_path)
    assert Path(os.environ["PI_NATIVES_DIR"]).is_relative_to(tmp_path)
    for key in ("PI_INSTALL_DIR", "PI_CONFIG_DIR", "OMP_DIR"):
        assert key not in os.environ, key


def test_omp_read_only_and_write_tool_sets_never_disable_tools() -> None:
    readonly = _invoke(access=AccessMode.READ_ONLY)
    assert "--tools=read,grep,glob,lsp" in readonly.argv
    assert "--no-tools" not in readonly.argv

    native = _invoke(access=AccessMode.WRITE)
    assert "--tools=read,edit,write,grep,glob,lsp" in native.argv
    assert "--no-tools" not in native.argv

    unconfined = _invoke(access=AccessMode.WRITE, sandbox_mode=SANDBOX_WORKTREE_UNCONFINED)
    assert "--tools=read,edit,write,grep,glob,bash,lsp" in unconfined.argv
    assert "--no-tools" not in unconfined.argv

    shell_disabled = _invoke(
        access=AccessMode.WRITE, sandbox_mode=SANDBOX_WORKTREE_UNCONFINED, disable_shell_tools=True,
    )
    assert "--tools=read,edit,write,grep,glob,lsp" in shell_disabled.argv
    assert "--tools=read,edit,write,grep,glob,bash,lsp" not in shell_disabled.argv


def test_omp_write_resume_may_not_downgrade_to_read_only() -> None:
    with pytest.raises(ValueError, match="resume"):
        _invoke(access=AccessMode.READ_ONLY, resume_session_id="sess-1", resume_access=AccessMode.WRITE)


def test_omp_model_and_thinking_clamping() -> None:
    modeled = _invoke(model="zhipu-coding-plan/glm-5.3")
    assert "--model=zhipu-coding-plan/glm-5.3" in modeled.argv
    assert "--model=zhipu-coding-plan/glm-5.3" not in _invoke(model="default").argv

    # GLM options expose ["low", "high", "max"]: xhigh maps down to max, medium up to high.
    assert "--thinking=max" in _invoke(effort="xhigh").argv
    assert "--thinking=high" in _invoke(effort="medium").argv
    assert "--thinking=low" in _invoke(effort="low").argv


def test_omp_env_absolute_config_is_stripped_and_pty_disabled(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    agent_dir = tmp_path / "chosen_config"
    monkeypatch.delenv("PI_CODING_AGENT_DIR", raising=False)
    monkeypatch.delenv("OMP_DIR", raising=False)
    monkeypatch.setenv("PI_CONFIG_DIR", str(agent_dir))

    spec = _invoke(prompt="prompt with 雪 and emoji 🚀")
    assert spec.env["PI_NO_PTY"] == "1"
    assert "PI_CONFIG_DIR" not in spec.env
    assert spec.env["PI_CODING_AGENT_DIR"] == str(agent_dir / "agent")
    assert spec.env["OH_BROS_DEPTH"] == "1"
    assert spec.stdin_bytes == "prompt with 雪 and emoji 🚀".encode("utf-8")
    assert spec.stdin_bytes.decode("utf-8") == "prompt with 雪 and emoji 🚀"


def test_prepare_omp_env_handles_lowercase_identity_and_expands_home(tmp_path: Path) -> None:
    expanded = prepare_omp_env({"pi_config_dir": "~/work_omp", "PI_NO_PTY": "0"})
    assert expanded["PI_CODING_AGENT_DIR"] == str(Path.home() / "work_omp" / "agent")
    assert expanded["PI_NO_PTY"] == "1"
    assert not any(key.upper() == "PI_CONFIG_DIR" for key in expanded)
    absolute = prepare_omp_env({"pi_config_dir": str(tmp_path / "cfg")})
    assert absolute["PI_CODING_AGENT_DIR"] == str(tmp_path / "cfg" / "agent")
    assert not any(key.upper() == "PI_CONFIG_DIR" for key in absolute)


def test_build_omp_env_identity_override_strips_host_identity(tmp_path: Path) -> None:
    host = {
        "PI_CODING_AGENT_DIR": str(tmp_path / "host_agent"),
        "OMP_DIR": str(tmp_path / "host_omp"),
        "PATH": os.environ.get("PATH", ""),
    }
    from_config = build_omp_env(host, {"pi_config_dir": str(tmp_path / "chosen")})
    assert from_config["PI_CODING_AGENT_DIR"] == str(tmp_path / "chosen" / "agent")
    assert "OMP_DIR" not in from_config
    assert not any(key.upper() == "PI_CONFIG_DIR" for key in from_config)
    from_omp_dir = build_omp_env(host, {"OMP_DIR": str(tmp_path / "chosen_omp")})
    assert from_omp_dir["OMP_DIR"] == str(tmp_path / "chosen_omp")
    assert "PI_CODING_AGENT_DIR" not in from_omp_dir


def test_run_quick_version_omp_strips_competing_host_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: list[object] = []

    class _Result:
        returncode, stdout, stderr = 0, "omp 1.2.3", ""

    def fake_run(argv: list[str], **kwargs: object) -> _Result:
        captured.append(kwargs["env"])
        return _Result()
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path / "host_identity"))
    monkeypatch.setattr(engine_module.subprocess, "run", fake_run)
    candidate = BinaryCandidate(path=str(_exe(tmp_path / "bin")), source="known", entry_type="exe")
    bound = tmp_path / "bound_config"
    assert engine_module._run_quick_version("omp", candidate, {"PI_CONFIG_DIR": str(bound)}) == "1.2.3"
    env = captured[0]
    assert isinstance(env, dict)
    assert env["PI_CODING_AGENT_DIR"] == str(bound / "agent")
    assert not any(key.upper() == "PI_CONFIG_DIR" for key in env)
    assert env["PI_NO_PTY"] == "1"


# ─────────────────────────────────────────────────────────────────────────────
# 2. OmpAdapter event parsing
# ─────────────────────────────────────────────────────────────────────────────


def test_omp_parse_event_line_shapes() -> None:
    adapter = OmpAdapter()

    session = adapter.parse_event_line(json.dumps({"type": "session", "id": "sess-42"}))
    assert isinstance(session, NormalizedEvent)
    assert (session.kind, session.session_id) == ("session_started", "sess-42")

    start = adapter.parse_event_line(json.dumps({
        "type": "tool_execution_start", "toolCallId": "call-1", "toolName": "read",
    }))
    assert isinstance(start, NormalizedEvent)
    assert (start.kind, start.call_id, start.tool_name) == ("tool_start", "call-1", "read")

    ok = adapter.parse_event_line(json.dumps({
        "type": "tool_execution_end", "toolCallId": "call-1", "toolName": "read",
        "isError": False, "result": {"content": [{"type": "text", "text": "file body"}]},
    }))
    assert isinstance(ok, NormalizedEvent)
    assert (ok.kind, ok.call_id, ok.tool_name, ok.text, ok.exit_code) == (
        "tool_end", "call-1", "read", "file body", 0,
    )

    failed = adapter.parse_event_line(json.dumps({
        "type": "tool_execution_end", "toolCallId": "call-2", "toolName": "write",
        "isError": True, "result": {"content": "denied"},
    }))
    assert isinstance(failed, NormalizedEvent)
    assert (failed.kind, failed.exit_code, failed.text) == ("tool_end", 1, "denied")

    message = adapter.parse_event_line(json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "final answer"}],
            "usage": {"input": 17, "output": 9, "cost": {"total": 0.0123}},
        },
    }))
    assert isinstance(message, NormalizedEvent)
    assert (message.kind, message.text) == ("message", "final answer")
    assert (message.input_tokens, message.output_tokens) == (17, 9)
    assert message.cost_usd == pytest.approx(0.0123)

    agent_end = adapter.parse_event_line(json.dumps({"type": "agent_end"}))
    assert isinstance(agent_end, NormalizedEvent)
    assert agent_end.kind == "final"

    error = adapter.parse_event_line(json.dumps({"type": "error", "message": "quota exhausted"}))
    assert isinstance(error, NormalizedEvent)
    assert (error.kind, error.text) == ("error", "quota exhausted")

    assert adapter.parse_event_line("not json at all") is None
    assert adapter.parse_event_line("[1, 2, 3]") is None


@pytest.mark.parametrize("bad_value", [{"nested": 1}, 7, [1, 2]])
def test_omp_parse_event_line_ignores_non_string_tool_identity(bad_value: object) -> None:
    adapter = OmpAdapter()
    for kind in ("tool_execution_start", "tool_execution_end"):
        event = adapter.parse_event_line(json.dumps({
            "type": kind, "toolCallId": bad_value, "toolName": bad_value,
            "result": {"content": [{"type": "text", "text": "body"}]},
        }))
        assert isinstance(event, NormalizedEvent)
        assert (event.call_id, event.tool_name) == (None, None)


@pytest.mark.parametrize("total", [float("nan"), float("inf"), float("-inf")])
def test_omp_parse_event_line_rejects_non_finite_cost(total: float) -> None:
    event = OmpAdapter().parse_event_line(json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "content": [{"type": "text", "text": "done"}],
            "usage": {"cost": {"total": total}},
        },
    }))
    assert isinstance(event, NormalizedEvent)
    assert event.cost_usd is None


def test_omp_extract_final_text_prefers_last_assistant_message() -> None:
    adapter = OmpAdapter()
    events = [
        NormalizedEvent(kind="message", text="first draft"),
        NormalizedEvent(kind="tool_end", text="ignored"),
        NormalizedEvent(kind="message", text="  final answer  "),
    ]
    assert adapter.extract_final_text(events=events, stdout_text="raw stdout", last_message_file=None) == (
        "final answer"
    )
    assert adapter.extract_final_text(events=[], stdout_text="  raw stdout  ", last_message_file=None) == (
        "raw stdout"
    )


# ─────────────────────────────────────────────────────────────────────────────
# 3. Locators, identity resolution, credential metadata
# ─────────────────────────────────────────────────────────────────────────────


def test_locate_omp_machine_override_pi_install_and_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    override = _exe(tmp_path / "override")
    candidates = locate_omp({"agents": {"omp": {"binary": str(override)}}})
    assert any(Path(c.path) == override and c.source == "user_config" and c.accessible for c in candidates)

    install = tmp_path / "install"
    installed = _exe(install)
    monkeypatch.setenv("PI_INSTALL_DIR", str(install))
    located = locate_omp({})
    assert any(Path(c.path).resolve() == installed.resolve() for c in located)

    path_bin = tmp_path / "path_bin"
    on_path = _exe(path_bin)
    monkeypatch.setenv("PATH", str(path_bin) + os.pathsep + os.environ.get("PATH", ""))
    located = locate_omp({})
    assert any(Path(c.path).resolve() == on_path.resolve() for c in located)


def test_locate_omp_windows_prefers_omp_exe(monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros.discovery import locators as locators_module

    seen: list[list[str]] = []
    monkeypatch.setattr(locators_module, "IS_WINDOWS", True)
    monkeypatch.setattr(locators_module, "_locate_on_path", lambda names: seen.append(list(names)) or [])
    locate_omp({})
    assert seen == [["omp.exe", "omp"]]


def test_resolve_omp_agent_dir_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("PI_CODING_AGENT_DIR", "OMP_DIR", "PI_CONFIG_DIR"):
        monkeypatch.delenv(key, raising=False)
    assert resolve_omp_agent_dir(allow_default_paths=False) is None

    monkeypatch.setenv("PI_CONFIG_DIR", str(tmp_path / "config"))
    assert resolve_omp_agent_dir() == tmp_path / "config" / "agent"

    monkeypatch.setenv("OMP_DIR", str(tmp_path / "omp_root"))
    assert resolve_omp_agent_dir() == tmp_path / "omp_root" / "agent"

    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path / "explicit"))
    assert resolve_omp_agent_dir() == tmp_path / "explicit"


def test_omp_credential_fingerprint_reads_metadata_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_dir = _make_omp_home(tmp_path)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    fingerprint = capture_credential_fingerprint("omp")
    assert {Path(path).name for path in fingerprint.paths} >= {"agent.db", "config.yml", "models.yml"}
    assert OMP_SECRET not in fingerprint.digest and OMP_SALT not in fingerprint.digest

    before = fingerprint.digest
    (agent_dir / "config.yml").write_text(yaml.safe_dump({"modelRoles": {"default": "x/y"}}), encoding="utf-8")
    after = capture_credential_fingerprint("omp").digest
    assert after != before


# ─────────────────────────────────────────────────────────────────────────────
# 4. Zero-secret SQLite discovery & GLM/Grok/Qwen families/tiers
# ─────────────────────────────────────────────────────────────────────────────


def test_inspect_omp_models_reads_only_enabled_authenticated_providers(tmp_path: Path) -> None:
    agent_dir = _make_omp_home(tmp_path)
    options, provider, source, default = _inspect_omp_models(agent_dir, ["low", "high", "max"], {})

    slugs = {option.slug for option in options}
    assert slugs == {
        "zhipu-coding-plan/glm-5.4",
        "zhipu-coding-plan/glm-5.3-flash",
        "zhipu-coding-plan/glm-5.3",
        "xai/grok-4.7",
    }
    assert not any("disabled-provider" in slug or "unauth-provider" in slug for slug in slugs)
    assert (provider, source, default) == ("zhipu-coding-plan", "models.db", "zhipu-coding-plan/glm-5.3")
    assert OMP_SECRET not in repr(options) and OMP_SALT not in repr(options)


def test_discovery_omp_record_never_contains_sqlite_secrets(
    oh_env: object, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_dir = _make_omp_home(tmp_path)
    binary = _exe(tmp_path / "bin")
    telemetry: list[str] = []
    original_connect = sqlite3.connect

    def observed_connect(database: object, *args: object, **kwargs: object) -> sqlite3.Connection:
        connection = original_connect(database, *args, **kwargs)  # type: ignore[call-overload]
        connection.set_trace_callback(telemetry.append)
        return connection

    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))
    monkeypatch.setattr(engine_module, "locate_omp", lambda *_a, **_k: [
        BinaryCandidate(path=str(binary), source="known", entry_type="exe"),
    ])
    for name in (
        "locate_claude_code", "locate_codex", "locate_deepseek_harness", "locate_kimi_code", "locate_cursor_agent", "locate_antigravity",
    ):
        monkeypatch.setattr(engine_module, name, lambda *_a, **_k: [])
    monkeypatch.setattr(engine_module, "_quick_windows_codex_candidates", lambda *_a, **_k: [], raising=False)
    monkeypatch.setattr(sqlite3, "connect", observed_connect)

    paths = resolve_paths()
    records = DiscoveryEngine(Ledger(paths.db_path), paths=paths).discover(mode="quick")
    omp = next(record for record in records if record.agent_id == "omp")

    dumped = omp.model_dump_json()
    assert OMP_SECRET not in dumped and OMP_SALT not in dumped
    assert OMP_SECRET not in repr(omp.model_options)
    assert {option.slug for option in omp.model_options} == {
        "zhipu-coding-plan/glm-5.4",
        "zhipu-coding-plan/glm-5.3-flash",
        "zhipu-coding-plan/glm-5.3",
        "xai/grok-4.7",
    }
    assert omp.default_model == "zhipu-coding-plan/glm-5.3"
    assert omp.family == "zhipu"
    # The only SQL ever issued against agent.db selects provider names, never data/salt.
    agent_sql = " ".join(sql for sql in telemetry if "auth_credentials" in sql.lower())
    assert "data" not in agent_sql.lower() and "salt" not in agent_sql.lower()


@pytest.mark.parametrize(("model", "family"), [
    ("glm-5.4", "zhipu"),
    ("zhipu-coding-plan/glm-5.3", "zhipu"),
    ("zai/glm-5.4", "zhipu"),
    ("grok-4.7", "xai"),
    ("qwen4-max", "qwen"),
    ("minimax-m3", "minimax"),
])
def test_infer_model_family_covers_omp_providers(model: str, family: str) -> None:
    assert infer_model_family(model) == family


@pytest.mark.parametrize(("model", "family"), [
    ("vertexai/gemini-2.5-pro", "google"),
    ("google-vertexai/gemini-3.1-pro", "google"),
    ("vertexai", "unknown"),
    ("dashscope/gemini-2.5-pro", "google"),
    ("zai/gemini-2.5-pro", "google"),
    ("alibaba-coding-plan/minimax-m2.5", "minimax"),
    ("xai", "xai"),
    ("x-ai/default", "xai"),
    ("zai", "zhipu"),
])
def test_infer_model_family_model_markers_beat_provider_prefixes(model: str, family: str) -> None:
    assert infer_model_family(model) == family


def _discover_with_omp_binary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[AgentRecord]:
    binary = _exe(tmp_path / "bin", "omp.exe")
    monkeypatch.setattr(engine_module, "locate_omp", lambda *_a, **_k: [
        BinaryCandidate(path=str(binary), source="known", entry_type="exe"),
    ])
    for name in (
        "locate_claude_code", "locate_codex", "locate_deepseek_harness", "locate_kimi_code", "locate_cursor_agent", "locate_antigravity",
    ):
        monkeypatch.setattr(engine_module, name, lambda *_a, **_k: [])
    monkeypatch.setattr(engine_module, "_quick_windows_codex_candidates", lambda *_a, **_k: [], raising=False)
    paths = resolve_paths()
    ensure_dirs(paths)
    return DiscoveryEngine(Ledger(paths.db_path), paths=paths).discover(mode="quick")


def test_discovery_fresh_omp_env_key_auth_resolves_zhipu_family(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_dir = tmp_path / "fresh_env"
    agent_dir.mkdir()
    for key in ADAPTER_AUTH_ENV_KEYS["omp"]:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))
    monkeypatch.setenv("ZAI_API_KEY", "test-only-key")

    omp = next(record for record in _discover_with_omp_binary(tmp_path, monkeypatch) if record.agent_id == "omp")
    assert omp.family == "zhipu"
    assert omp.model_options and all(option.family == "zhipu" for option in omp.model_options)


def test_discovery_fresh_omp_db_auth_without_catalog_resolves_zhipu_family(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_dir = tmp_path / "fresh_db"
    agent_dir.mkdir()
    with closing(sqlite3.connect(agent_dir / "agent.db")) as db, db:
        db.execute("CREATE TABLE auth_credentials (provider TEXT, data TEXT, salt TEXT, disabled_cause TEXT)")
        db.execute("INSERT INTO auth_credentials VALUES ('zhipu-coding-plan', 'x', 'y', NULL)")
    for key in ADAPTER_AUTH_ENV_KEYS["omp"]:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(agent_dir))

    omp = next(record for record in _discover_with_omp_binary(tmp_path, monkeypatch) if record.agent_id == "omp")
    assert omp.family == "zhipu"
    assert omp.model_options and all(option.family == "zhipu" for option in omp.model_options)


@pytest.mark.parametrize(("model", "tier"), [
    ("glm-5.4", ModelTier.FLAGSHIP),
    ("glm-5.3", ModelTier.FLAGSHIP),
    ("glm-5-turbo", ModelTier.WORKHORSE),
    ("glm-5.3-flash", ModelTier.FAST),
    ("grok-4.7", ModelTier.FLAGSHIP),
    ("qwen4-max", ModelTier.FLAGSHIP),
])
def test_glm_grok_qwen_tier_rules(model: str, tier: ModelTier) -> None:
    assert classify_model_tier(model) == (tier, "rule")


@pytest.mark.parametrize(("model", "tier"), [
    ("glm-5.3-flashx", ModelTier.FAST),
    ("grok-4-fast", ModelTier.FAST),
    ("glm-5-air", ModelTier.WORKHORSE),
    ("qwen3.5-turbo", ModelTier.WORKHORSE),
    ("qwen4-turbo", ModelTier.WORKHORSE),
])
def test_tier_rules_never_promote_fast_or_air_variants(model: str, tier: ModelTier) -> None:
    actual, _ = classify_model_tier(model)
    assert actual == tier
    assert actual != ModelTier.FLAGSHIP


@pytest.mark.parametrize("model", [
    "glm-5", "glm-5.3", "glm-5.4", "glm-5-highspeed", "grok-4", "grok-4.1",
    "qwen3.5", "qwen3.5-max", "qwen3.5-coder", "qwen4",
])
def test_tier_rules_keep_flagship_families(model: str) -> None:
    assert classify_model_tier(model)[0] == ModelTier.FLAGSHIP


# ─────────────────────────────────────────────────────────────────────────────
# 5. Shipped priors: omp entry, capability-ordered fallback chains
# ─────────────────────────────────────────────────────────────────────────────


def test_priors_ship_omp_and_capability_ordered_chains() -> None:
    priors = load_priors()
    omp = priors["agents"]["omp"]
    assert (omp["display_name"], omp["vendor"], omp["family"], omp["executor"]) == (
        "Oh My Pi", "omp", "zhipu", "cli",
    )
    assert {"code_read", "code_write", "shell"} <= set(omp["capabilities"])
    assert omp["efforts"] == ["low", "medium", "high", "xhigh", "max"]
    assert omp["default_effort"] == "high"
    assert "omp login" in omp["remediation_auth"]
    # native:research keeps its workhorse default tier.
    assert priors["agents"]["native:research"]["default_tier"] == "workhorse"

    assert priors["fallback_chains"] == {
        "explore": [
            "claude-code", "codex", "antigravity", "cursor-agent", "deepseek-harness@github-copilot", "native:research",
            "omp@deepseek", "deepseek-harness@deepseek-official", "omp@zhipu-coding-plan",
            "deepseek-harness@deepseek-account", "omp", "deepseek-harness", "kimi-code",
        ],
        "design": [
            "claude-code", "codex", "antigravity", "cursor-agent", "native:self", "omp@deepseek",
            "deepseek-harness@deepseek-official", "omp@zhipu-coding-plan", "omp", "deepseek-harness", "kimi-code",
        ],
        "implement": [
            "claude-code", "codex", "antigravity", "cursor-agent", "deepseek-harness@deepseek-official", "omp@deepseek",
            "omp@zhipu-coding-plan", "omp", "deepseek-harness", "kimi-code", "native:self",
        ],
        "verify_review": [
            "claude-code", "codex", "antigravity", "cursor-agent", "native:self", "omp@deepseek",
            "deepseek-harness@deepseek-official", "omp@zhipu-coding-plan", "omp", "deepseek-harness",
            "native:research", "kimi-code",
        ],
        "verify_ui": ["native:browser"],
    }


# ─────────────────────────────────────────────────────────────────────────────
# 6. Governance gates
# ─────────────────────────────────────────────────────────────────────────────


def test_router_requires_unconfined_sandbox_for_omp_shell(
    oh_env: object, tmp_path: Path,
) -> None:
    router = Router(Ledger(oh_env.db_path), paths=oh_env)
    brief = _brief(AccessMode.WRITE, requires_shell=True)

    blocked = router.route(brief, [_omp_agent()])
    assert blocked.selected_agent is None
    assert "omp shell tools require worktree_unconfined in write mode" in blocked.filtered_out["omp"]

    save_yaml_file(oh_env.config_dir / "machine.yaml", {"sandbox": {"per_agent": {"omp": "worktree_unconfined"}}})
    allowed = router.route(brief, [_omp_agent()])
    assert allowed.selected_agent is not None and allowed.selected_agent.agent_id == "omp"


def test_omp_project_config_preflight_blocks_repo_extensions(tmp_path: Path) -> None:
    work = tmp_path / "project"
    (work / ".omp").mkdir(parents=True)
    (work / ".omp" / "mcp.json").write_text("{}", encoding="utf-8")

    denied = runner.omp_project_config_preflight(work, machine_cfg={})
    assert denied is not None
    assert denied[0] == FailureKind.PERMISSION_BLOCKED
    assert "omp.allow_project_config" in denied[1]

    assert runner.omp_project_config_preflight(
        work, machine_cfg={"omp": {"allow_project_config": True}},
    ) is None
    assert runner.omp_project_config_preflight(work, machine_cfg={}, agent_id="codex") is None
    assert runner.omp_project_config_preflight(tmp_path / "clean", machine_cfg={}) is None

    (work / ".omp" / "mcp.json").unlink()
    (work / ".omp" / "extensions").mkdir()
    assert runner.omp_project_config_preflight(work, machine_cfg={}) is not None


@pytest.mark.parametrize("command", [
    "omp", "omp login", "omp login zhipu-coding-plan", r'"C:\tools\omp.exe" --version',
    "uv run omp", "cmd /c omp", "pwsh -Command omp", "bash -c 'omp'",
])
def test_hooks_block_direct_omp_cli(command: str) -> None:
    assert _tool_decision(command) == "deny", command
    assert _tool_decision("oh-bros exec t-0123456789") == "allow"


def test_blind_review_redacts_omp_and_glm_identity() -> None:
    text = "glm-5.4 zhipu-coding-plan z.ai oh-my-pi omp-glm"
    redacted = sanitize_blind_review_text(text)
    for token in ("glm-5.4", "zhipu-coding-plan", "z.ai", "oh-my-pi", "omp-glm"):
        assert token.casefold() not in redacted.casefold(), token
    assert redacted.count("[REDACTED_AUTHOR]") == 5


def test_ui_service_supports_omp_login(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert svc._LOGIN_ARGV["omp"] == (["login"], "omp login")
    assert "omp login" in svc._config_guide_zh("omp")

    exe = _exe(tmp_path / "bin")
    record = _omp_agent(
        selected_binary=str(exe),
        candidates=[BinaryCandidate(path=str(exe), source="known", entry_type="exe")],
    )
    monkeypatch.setattr(svc, "_LOGIN_JOBS", {})
    monkeypatch.setattr(svc, "_discover", lambda _ledger, _paths, mode="quick": [record])
    monkeypatch.setattr(svc, "_agent_env_config", lambda _record, _paths: {})

    launched: list[tuple[list[str], dict[str, object]]] = []

    class _Proc:
        pid = 4321

        def poll(self) -> None:
            return None

    def fake_popen(args: list[str], **kwargs: object) -> _Proc:
        launched.append((list(args), kwargs))
        return _Proc()

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    result = svc.launch_agent_login("omp")

    if os.name == "nt":
        assert result["ok"] is True and result["mode"] == "launched"
        assert result["command_display"] == "omp login"
        assert launched and launched[0][0][3:] == [str(exe), "login"]
    else:
        assert result["mode"] == "manual_guide" and result["login_command_display"] == "omp login"


def test_omp_login_env_sanitizes_absolute_config_and_keeps_tty(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    exe = _exe(tmp_path / "bin", "omp.exe")
    record = _omp_agent(
        selected_binary=str(exe),
        candidates=[BinaryCandidate(path=str(exe), source="known", entry_type="exe")],
    )
    config_dir = tmp_path / "bound_config"
    launched: list[dict[str, object]] = []

    monkeypatch.setattr(svc, "_LOGIN_JOBS", {})
    monkeypatch.setattr(svc, "_discover", lambda _ledger, _paths, mode="quick": [record])
    monkeypatch.setattr(
        svc, "_agent_env_config", lambda _record, _paths: {"env": {"PI_CONFIG_DIR": str(config_dir)}},
    )
    monkeypatch.setattr(svc, "_resolve_login_argv", lambda _record, _args: [str(exe), "login"])

    class _Proc:
        pid = 4321

        def poll(self) -> None:
            return None

    def fake_popen(args: list[str], **kwargs: object) -> _Proc:
        launched.append(kwargs)
        return _Proc()

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    result = svc.launch_agent_login("omp")

    if os.name == "nt":
        assert result["ok"] is True and result["mode"] == "launched"
        child_env = launched[0]["env"]
        assert isinstance(child_env, dict)
        assert not any(key.upper() == "PI_CONFIG_DIR" for key in child_env)
        assert child_env["PI_CODING_AGENT_DIR"] == str(config_dir / "agent")
        assert child_env.get("PI_NO_PTY") != "1"
    else:
        assert result["mode"] == "manual_guide"


def test_inspect_omp_models_parses_v19_thinking_effort_dict(tmp_path: Path) -> None:
    agent_dir = tmp_path / "omp_v19"
    agent_dir.mkdir(parents=True)
    with closing(sqlite3.connect(agent_dir / "agent.db")) as db, db:
        db.execute("CREATE TABLE auth_credentials (provider TEXT, data TEXT, salt TEXT, disabled_cause TEXT)")
        db.execute("INSERT INTO auth_credentials VALUES ('zhipu-coding-plan', ?, ?, NULL)", (OMP_SECRET, OMP_SALT))
    with closing(sqlite3.connect(agent_dir / "models.db")) as db, db:
        db.execute("CREATE TABLE model_cache (provider_id TEXT, models TEXT)")
        db.execute(
            "INSERT INTO model_cache VALUES ('zhipu-coding-plan', ?)",
            (json.dumps([
                {
                    "id": "glm-5.4",
                    "thinking": {"mode": "effort", "efforts": ["low", "high", "max"], "defaultLevel": "max"},
                },
                {
                    "id": "glm-5.2",
                    "thinking": {"mode": "effort", "efforts": ["high", "max"]},
                },
                {
                    "id": "glm-bad-thinking",
                    "thinking": {"mode": "effort", "efforts": ["", 123]},
                },
            ]),),
        )
    fallback = ["low", "medium", "high", "xhigh", "max"]
    options, provider, source, _default = _inspect_omp_models(agent_dir, fallback, {})
    assert (provider, source) == ("zhipu-coding-plan", "models.db")
    by_slug = {opt.slug: opt.efforts for opt in options}
    assert by_slug["zhipu-coding-plan/glm-5.4"] == ["low", "high", "max"]
    assert by_slug["zhipu-coding-plan/glm-5.2"] == ["high", "max"]
    assert by_slug["zhipu-coding-plan/glm-bad-thinking"] == fallback


def test_omp_probe_timeout_and_serialization_across_aliases(
    oh_env: object, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor

    from oh_bros.contracts import ModeProbeResult

    assert engine_module._PROBE_TIMEOUTS["omp"] >= 90.0

    paths = resolve_paths()
    engine = DiscoveryEngine(Ledger(paths.db_path), paths=paths)
    active = 0
    max_concurrent = 0
    guard = threading.Lock()

    def fake_probe_mode(
        adapter: object, rec: AgentRecord, mode: AccessMode, *args: object, **kwargs: object,
    ) -> ModeProbeResult:
        nonlocal active, max_concurrent
        with guard:
            active += 1
            max_concurrent = max(max_concurrent, active)
        try:
            time.sleep(0.05)
            return ModeProbeResult(mode=mode.value, passed=True, reason="ok", llm_passed=True, shell_passed=True)
        finally:
            with guard:
                active -= 1

    monkeypatch.setattr(engine, "_probe_mode", fake_probe_mode)
    omp_builtin = _omp_agent()
    omp_custom = _omp_agent().model_copy(update={"agent_id": "omp-glm", "adapter": "omp"})
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(engine._run_l3_probes, omp_builtin, cwd=tmp_path)
        f2 = pool.submit(engine._run_l3_probes, omp_custom, cwd=tmp_path)
        f1.result()
        f2.result()

    assert max_concurrent == 1
    assert omp_builtin.mode_probes["read_only"].passed and omp_builtin.mode_probes["write"].passed
    assert omp_custom.mode_probes["read_only"].passed and omp_custom.mode_probes["write"].passed
