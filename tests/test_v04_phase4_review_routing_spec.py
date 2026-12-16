"""Phase 4 contracts for review routing and reviewer-facing guidance."""

import re
from importlib.resources import files
from pathlib import Path

import pytest

from oh_bros.contracts import (
    AccessMode,
    AgentRecord,
    AuthState,
    CredentialStatus,
    ExecutorKind,
    HealthLevel,
    ModelOption,
    ModelTier,
    TaskBrief,
    TaskRole,
)
from oh_bros.discovery.engine import load_priors
from oh_bros.paths import ensure_dirs, resolve_paths, save_yaml_file
from oh_bros.quality import blind_review
from oh_bros.routing.router import Router
from oh_bros.storage.sqlite_ledger import Ledger


@pytest.fixture
def router() -> Router:
    paths = resolve_paths()  # conftest isolates config, data, and cwd per test
    ensure_dirs(paths)
    return Router(Ledger(paths.db_path), paths)


def _agent(
    agent_id: str, family: str, *models: tuple[str, ModelTier], native: bool = False,
) -> AgentRecord:
    efforts = ["default"] if native else ["high"]
    options = [
        ModelOption(
            slug=slug, tier=tier, tier_src="explicit", provider=family, family=family,
            efforts=efforts, credential=CredentialStatus.VERIFIED,
        )
        for slug, tier in models
    ]
    return AgentRecord(
        agent_id=agent_id, display_name=agent_id, vendor=family, family=family,
        executor=ExecutorKind.NATIVE if native else ExecutorKind.CLI,
        capabilities=["code_read"] if native else ["code_read", "code_write", "shell"],
        selected_binary="native" if native else agent_id, health=HealthLevel.L3,
        auth_state=AuthState.VERIFIED, efforts=efforts,
        default_model=options[0].slug, model_options=options,
    )


def test_shipped_review_chain_preserves_workhorse_research() -> None:
    priors = load_priors()
    assert priors["agents"]["native:research"]["default_tier"] == "workhorse"
    assert priors["fallback_chains"]["verify_review"] == [
        "claude-code", "codex", "antigravity", "cursor-agent", "native:self", "omp@deepseek",
        "deepseek-harness@deepseek-official", "omp@zhipu-coding-plan", "omp", "deepseek-harness",
        "native:research", "kimi-code",
    ]


@pytest.mark.parametrize(("excluded", "expected_id", "family"), [
    (["openai"], "deepseek-harness", "deepseek"),
    (["google"], "codex", "openai"),
    (["openai", "google"], "deepseek-harness", "deepseek"),
])
def test_flagship_review_uses_first_eligible_family(router, excluded, expected_id, family):
    save_yaml_file(router.paths.config_dir / "preferences.yaml", {
        "routing": {"preset": "flagship", "min_tier": "flagship", "min_effort": "high"},
    })
    agents = [
        _agent("deepseek-harness", "deepseek", ("deepseek-flash", ModelTier.FLAGSHIP)),
        _agent("kimi-code", "moonshot", ("kimi-for-coding", ModelTier.FLAGSHIP)),
        _agent("native:research", "google", ("host-default", ModelTier.WORKHORSE), native=True),
        _agent("codex", "openai", ("gpt-5", ModelTier.FLAGSHIP)),
    ]
    brief = TaskBrief(goal="Review the change", role=TaskRole.VERIFY_REVIEW, exclude_families=excluded)
    decision = router.route(brief, agents)
    assert decision.selected_agent is not None, decision
    assert (decision.selected_agent.agent_id, decision.selected_family) == (expected_id, family)


@pytest.mark.parametrize(("role", "pro_tier", "denied", "expected"), [
    pytest.param(TaskRole.VERIFY_REVIEW, ModelTier.FLAGSHIP, [], "deepseek-v4-pro", id="review-prefers-pro"),
    pytest.param(TaskRole.IMPLEMENT, ModelTier.FLAGSHIP, [], "deepseek-flash", id="implement-keeps-default"),
    pytest.param(TaskRole.VERIFY_REVIEW, ModelTier.FLAGSHIP, ["deepseek-v4-pro"], "deepseek-flash", id="denied"),
    pytest.param(TaskRole.VERIFY_REVIEW, ModelTier.WORKHORSE, [], "deepseek-flash", id="below-floor"),
])
def test_role_model_preference_applies_within_eligible_models(router, role, pro_tier, denied, expected):
    save_yaml_file(router.paths.config_dir / "preferences.yaml", {
        "routing": {"min_tier": "flagship", "denied_models": denied},
        "role_models": {"verify_review": {"deepseek-api": "deepseek-v4-pro"}},
    })
    agent = _agent("deepseek-api", "deepseek", ("deepseek-flash", ModelTier.FLAGSHIP), ("deepseek-v4-pro", pro_tier))
    brief = TaskBrief(goal="Check role-specific selection", role=role)
    decision = router.route(brief, [agent])
    assert decision.selected_model == expected, decision


@pytest.mark.parametrize(("unconfined", "requires_shell", "eligible"), [
    pytest.param(False, True, False, id="native-shell-required"),
    pytest.param(True, True, True, id="unconfined-shell-required"),
    pytest.param(False, False, True, id="native-file-only"),
])
def test_kimi_write_shell_eligibility(router, unconfined, requires_shell, eligible):
    if unconfined:
        save_yaml_file(router.paths.config_dir / "machine.yaml", {
            "sandbox": {"per_agent": {"kimi-code": "worktree_unconfined"}},
        })
    agent = _agent("kimi-code", "moonshot", ("kimi-for-coding", ModelTier.FLAGSHIP))
    brief = TaskBrief(goal="Update a file", access=AccessMode.WRITE, requires_shell=requires_shell)
    decision = router.route(brief, [agent])
    assert (decision.selected_agent is not None) == eligible, decision


def _assert_diff_first_with_read_budget(text: str) -> None:
    # Match guidance rather than fixing the exact wording or numeric budget.
    prose = " ".join(text.lower().replace("*", "").replace("`", "").split())
    assert re.search(
        r"\bdiff[- ]first\b|\bdiff\b(?:\s+in (?:the|this) pack)?\s+first\b|"
        r"\b(?:first[, :]+(?:inspect|review|read|examine|check|use)|start with|begin with)\s+"
        r"(?:[\w'-]+\s+){0,6}diff\b|"
        r"\b(?:start with|begin with)\b[^.!?]{0,96}\bdiff\b",
        prose,
    ), "Tell the reviewer to start with the diff supplied in the pack"
    bound = r"(?:\b(?:cap|limit|bound|budget|max)\w*\b|\bat most\b|\bup to\b|\bno more than\b|<=|≤)"
    # The existing limit on *findings* must not count as a limit on *reads*.
    nearby = r"(?:(?!\bfindings?\b)[^.!?;]){0,55}"
    assert re.search(rf"{bound}{nearby}\bfiles?\b|\b(?:file[- ]reads?|files?)\b{nearby}{bound}", prose), (
        "Set a bound on exploratory repository file reads"
    )


def test_blind_review_pack_instructs_diff_first_bounded_reads(router, tmp_path: Path, monkeypatch):
    project = tmp_path / "project"
    project.mkdir()
    (project / "value.py").write_text("value = 42\n", encoding="utf-8")
    run_id = "r-phase4"
    router.ledger.ensure_run(run_id, str(project))
    (router.paths.runs_dir / run_id / "baseline_snapshot").mkdir(parents=True)
    monkeypatch.setattr(blind_review, "detect_git_repo", lambda _: (False, None, None))
    pack = blind_review.build_blind_review_pack(run_id, target="workspace_diff", ledger=router.ledger, paths=router.paths)
    text = pack.pack_path.read_text(encoding="utf-8")
    assert "+value = 42" in text
    _assert_diff_first_with_read_budget(text)


def _review_skill() -> str:
    return files("oh_bros").joinpath("assets", "plugin", "skills", "bros-review", "SKILL.md").read_text(encoding="utf-8")


def test_review_skill_instructs_diff_first_bounded_reads() -> None:
    _assert_diff_first_with_read_budget(_review_skill())


def test_review_skill_prefers_strong_independent_review_over_flash_alone() -> None:
    paragraphs = [" ".join(part.lower().split()) for part in _review_skill().split("\n\n")]
    assert any(
        re.search(r"cross[- ]family|independent|different famil", part)
        and re.search(r"\bstrong(?:er|est)?\b|\bflagship\b", part)
        and re.search(r"\b(?:fast|flash|weaker|lightweight)\b", part)
        and re.search(r"\b(?:prefer\w*|prioriti[sz]\w*|choose|use|avoid|only|sole\w*|alone|fallback)\b", part)
        for part in paragraphs
    ), "Prefer a strong independent reviewer when available over a fast/flash reviewer alone"
