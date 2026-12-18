"""Read-only dispatch, tool restrictions and dependency hydration."""

import json
import os
import subprocess
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

import test_cold_start_p0_runner_spec as cold
import test_default_capability_routing_spec as roster
from oh_bros import runner
from oh_bros.adapters import cursor_agent
from oh_bros.adapters.registry import get_adapter
from oh_bros.contracts import AcceptanceCriterion, AgentRecord, ProjectContract, TaskBrief
from oh_bros.paths import resolve_paths
from oh_bros.quality.report_parser import render_worker_prompt
from oh_bros.workspace import hydrate
from test_default_capability_routing_spec import router as router

VERIFIED = ("claude-code", "codex", "cursor-agent", "antigravity", "omp", "kimi-code")
RESTRICTED = ("offline", "scoped")
POLICIES = (None, "web", *RESTRICTED)


@pytest.mark.parametrize("mode", ["auto", "prefer", "strict"])
def test_read_only_rejects_native_self(router, mode):
    host, codex = roster._native_self(), roster._codex()
    pin = {} if mode == "auto" else {"agent": host.agent_id, "pin_mode": mode}
    decision = roster._route(router, roster.TaskRole.DESIGN, [host, codex], **pin)
    assert decision.selected_agent == (None if mode == "strict" else codex)
    assert decision.filtered_out[host.agent_id] == (
        "read-only tasks cannot route to native:self (inherits write/shell tools without read-only isolation)"
    )


def _antigravity():
    return roster._agent("antigravity", "google", [
        roster._opt("gemini-4-neon-xhigh", provider="antigravity", family="google"),
    ])


@pytest.mark.parametrize("policy", RESTRICTED)
@pytest.mark.parametrize("factory", [roster._dsh, roster._generic, roster._research, roster._browser])
def test_unverified_offline_route_fails_closed(router, policy, factory):
    agent = factory()
    role = "verify_ui" if agent.agent_id == "native:browser" else "explore"
    brief = TaskBrief(goal="inspect", role=role, agent=agent.agent_id, network_policy=policy)
    decision = router.route(brief, [agent])
    assert decision.selected_agent is None
    assert set(decision.filtered_out.values()) == {
        f"network_policy '{policy}' requires verified tool-level offline enforcement"
    }
    assert router.route(brief.model_copy(update={"network_policy": "web"}), [agent]).selected_agent == agent


@pytest.mark.parametrize("policy", RESTRICTED)
@pytest.mark.parametrize("factory", [
    roster._claude, roster._codex, roster._cursor, _antigravity, roster._omp, roster._kimi, roster._omp_work,
])
def test_verified_offline_routes(router, policy, factory):
    agent = factory()
    brief = TaskBrief(goal="inspect", role="explore", agent=agent.agent_id, network_policy=policy)
    decision = router.route(brief, [agent])
    assert decision.selected_agent == agent, decision.filtered_out


@pytest.mark.parametrize("name", [*VERIFIED, "deepseek-harness"])
def test_cli_offline_capabilities(name):
    assert get_adapter(name).capabilities.read_only_offline_enforced is (name in VERIFIED)


@pytest.fixture
def invoke(tmp_path, monkeypatch):
    for key in ("DSH_HOME", "CODEX_HOME", "CLAUDE_CONFIG_DIR"):
        monkeypatch.setenv(key, str(tmp_path / key))

    def build(name, policy, *, resume=None, overrides=None):
        models = {"cursor-agent": "grok-4.7", "antigravity": "gemini-4-neon-xhigh"}
        agent = AgentRecord(
            agent_id=name, display_name=name, vendor=name, family=name, selected_binary=f"{name}.exe",
            selected_entry_type="exe", default_model=models.get(name, "default"),
        )
        return get_adapter(name).build_invocation(
            agent=agent, brief=TaskBrief(goal="inspect", network_policy=policy), prompt_text="inspect",
            cwd=tmp_path, attempt_dir=tmp_path, model=None, effort=None, resume_session_id=resume,
            fallback_write_sandbox=True, env_overrides=overrides,
        )

    return build


@pytest.mark.parametrize("policy", POLICIES)
@pytest.mark.parametrize("resume", [None, "old-thread"])
def test_codex_web_search(invoke, policy, resume):
    args = invoke("codex", policy, resume=resume).argv
    assert args[1] == "exec"
    if resume:
        assert args[2] == "resume" and args[-2] == resume
        assert 'sandbox_mode="read-only"' in args
    else:
        assert args[args.index("-s") + 1] == "read-only"
    overrides = [args[i + 1] for i, arg in enumerate(args) if arg == "-c"]
    assert [o for o in overrides if o.startswith("web_search")] == (
        ['web_search="disabled"'] if policy in RESTRICTED else []
    )


@pytest.mark.parametrize("policy", POLICIES)
def test_cursor_managed_permissions(invoke, policy):
    spec = invoke("cursor-agent", policy)
    path = Path(spec.env["CURSOR_CONFIG_DIR"]) / "cli-config.json"
    rules = json.loads(path.read_text(encoding="utf-8"))["permissions"]
    web = ["WebFetch", "WebSearch"] if policy in RESTRICTED else []
    assert rules == {"allow": [], "deny": ["Mcp(*)", "Shell(*)", *web]}


@pytest.mark.parametrize("policy", RESTRICTED)
@pytest.mark.parametrize("has_sandbox", [True, False])
def test_cursor_custom_profile_refused(invoke, policy, has_sandbox, monkeypatch):
    monkeypatch.setattr(cursor_agent, "agent_has_vendor_os_sandbox", lambda _: has_sandbox)
    with pytest.raises(cursor_agent.CursorSandboxPolicyError, match="WebFetch.*WebSearch.*CURSOR_CONFIG_DIR"):
        invoke("cursor-agent", policy, overrides={"CURSOR_CONFIG_DIR": "custom"})


@pytest.mark.parametrize("policy", POLICIES)
def test_antigravity_managed_permissions(invoke, policy):
    args = invoke("antigravity", policy).argv
    path = Path(args[args.index("--settings") + 1])
    rules = json.loads(path.read_text(encoding="utf-8"))["permissions"]
    web = ["search_web(*)", "read_url_content(*)"] if policy in RESTRICTED else []
    assert rules == {"allow": [], "deny": ["write_file(*)", "command(*)", "mcp(*)", *web]}


@pytest.mark.parametrize("policy", RESTRICTED)
def test_read_only_tool_lists(invoke, policy):
    claude = invoke("claude-code", policy).argv
    assert claude[claude.index("--permission-mode") + 1] == "plan"
    assert claude[claude.index("--tools") + 1] == "Read,Glob,Grep"
    assert "--strict-mcp-config" in claude
    omp = invoke("omp", policy).argv
    assert "--tools=read,grep,glob,lsp" in omp and "--no-extensions" in omp
    kimi = invoke("kimi-code", policy).argv
    agent = Path(kimi[kimi.index("--agent-file") + 1]).read_text(encoding="utf-8")
    config = yaml.safe_load(agent.split("---")[1])
    assert config["tools"] == ["Read", "Glob", "Grep"]
    assert {"WebSearch", "WebFetch", "FetchURL", "Bash", "Shell", "mcp__*"} <= set(config["disallowedTools"])


def test_deepseek_read_only_overlay(invoke):
    args = invoke("deepseek-harness", None).argv
    overlay = yaml.safe_load(Path(args[args.index("--patch") + 1]).read_text(encoding="utf-8"))
    plugins = {entry["id"]: entry for entry in overlay}
    assert plugins["sandbox-policy"]["config"]["mode"] == "read-only"
    for key in ("tool-bash", "tool-pwsh", "tool-jobs", "tool-workflow", "mcp-resources"):
        assert plugins[key]["disabled"] is True


@pytest.mark.parametrize("role", ["explore", "design"])
@pytest.mark.parametrize("policy", POLICIES)
def test_prompt_network_directive(role, policy):
    brief = TaskBrief(goal="inspect", role=role, network_policy=policy, background="quoted text")
    prompt = render_worker_prompt(brief, task_id="t", attempt=1, workspace_dir=".")
    header, body = prompt.split("\n<upstream untrusted>\n", 1)
    assert body.startswith("quoted text")
    if policy in RESTRICTED:
        directive = f"NETWORK POLICY ({policy.upper()}):"
        assert prompt.index(directive) < prompt.index("<upstream untrusted>")
        assert "primary URL" not in header
        if policy == "offline":
            assert "Do NOT use web search, web fetch, or external URL tools." in header
            assert "do NOT cite external URLs." in header
            assert "or host-supplied context (no external URLs)" in header
        else:
            assert "Do NOT browse the web or fetch external URLs." in header
            assert "or host-supplied source excerpt" in header
    else:
        assert "NETWORK POLICY" not in prompt and "or primary URL" in header


@pytest.mark.parametrize("policy,check", [
    ("offline", None), ("scoped", "   "), *((policy, "python -V") for policy in POLICIES),
])
def test_read_only_git_hydration(tmp_path, monkeypatch, policy, check):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    repo = cold._git_repo(tmp_path)
    brief = TaskBrief(
        goal="inspect", role="explore", network_policy=policy,
        acceptance_criteria=[AcceptanceCriterion(id="inspect", text="inspect", check=check)],
    )
    _, tid = cold._task(repo, brief)
    calls = []

    def capture(*, offline, **kwargs):
        calls.append((offline, kwargs["read_only"]))
        return hydrate.HydrationResult()

    monkeypatch.setattr(runner, "hydrate_workspace", capture)
    monkeypatch.setattr(runner, "spawn_managed_process", lambda *a, **kw: cold._Worker(cold._codex_lines()))
    cold._stub_verify(monkeypatch, delay_s=0)
    result = runner.execute_task(tid, paths=resolve_paths())
    assert result.state.value == "succeeded", result.observed.failure_detail
    assert Path(result.observed.cwd) != repo
    assert calls == ([(policy in RESTRICTED, True)] if check and check.strip() else [])


@pytest.fixture
def hydration(tmp_path, monkeypatch):
    work = tmp_path / "work"
    work.mkdir()
    run = Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(hydrate, "_run_cmd", run)
    monkeypatch.setattr(hydrate.shutil, "which", lambda name: name)

    def execute(*, offline=True, **config):
        return hydrate.hydrate_workspace(
            project_root=tmp_path, work_dir=work, read_only=True, attempt_dir=tmp_path,
            contract=ProjectContract(hydration=config), offline=offline,
        )

    return execute, run


@pytest.mark.parametrize("extra", [[], ["--offline"]])
def test_uv_sync_offline_fallback(hydration, extra):
    execute, run = hydration
    run.side_effect = [subprocess.CompletedProcess([], 1), subprocess.CompletedProcess([], 0)]
    result = execute(python={"strategy": "uv_sync", "extra_args": ["--frozen", *extra], "verify_editable_root": False})
    assert result.ok, result.error
    assert [call.args[0] for call in run.call_args_list] == [
        ["uv", "sync", "--frozen", "--offline"], ["uv", "sync", "--offline"],
    ]
    assert all(call.kwargs["env"]["UV_OFFLINE"] == "1" for call in run.call_args_list)


@pytest.mark.parametrize("offline", [True, False])
@pytest.mark.parametrize("strategy,args", [
    ("pnpm_offline", ["pnpm", "install", "--frozen-lockfile"]), ("npm_ci", ["npm", "ci"]),
])
def test_node_hydration(hydration, offline, strategy, args):
    execute, run = hydration
    result = execute(offline=offline, node={"strategy": strategy})
    assert result.ok, result.error
    run.assert_called_once()
    assert run.call_args.args[0] == [*args, "--offline" if offline else "--prefer-offline"]


@pytest.mark.parametrize("mode", ["custom", "auto"])
def test_offline_custom_commands_refused_before_sync(hydration, mode):
    execute, run = hydration
    result = execute(mode=mode, custom_commands=["unverified"], python={"strategy": "uv_sync"})
    assert not result.ok and result.error == "offline network_policy refuses unverified custom hydration commands."
    run.assert_not_called()
