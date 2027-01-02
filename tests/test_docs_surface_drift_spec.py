"""Offline constant-anchored drift tests for the README/CLI/SKILL public surfaces.

These tests read repository files directly (zero network / LLM / daemon) and assert the
documented surface stays in lock-step with the code constants that define it, so future
refactors cannot silently re-introduce README/CLI/SKILL drift.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

from oh_bros import bench_suites
from oh_bros.bench import VALID_SUITES
from oh_bros.cli import build_parser
from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES
from oh_bros.storage.sqlite_ledger import SCHEMA_VERSION
from oh_bros.ui.app_tools import UI_TOOL_NAMES

REPO_ROOT = Path(__file__).resolve().parents[1]
README = REPO_ROOT / "README.md"
MCP_SERVER_PY = REPO_ROOT / "src" / "oh_bros" / "mcp_server.py"
APP_TOOLS_PY = REPO_ROOT / "src" / "oh_bros" / "ui" / "app_tools.py"
PLUGIN_DIR = REPO_ROOT / "plugins" / "oh-bros"
PACKAGED_PLUGIN_DIR = REPO_ROOT / "src" / "oh_bros" / "assets" / "plugin"
DOC_SURFACES = ("rules/AGENTS.md", *(f"skills/{name}/SKILL.md" for name in PLUGIN_SKILL_NAMES))
OH_BROS_TOKEN_RE = re.compile(r"\boh_bros_[a-z0-9_]+\b")


def _registered_server_tools() -> set[str]:
    """Model-visible tool names defined via `@mcp.tool()` in `mcp_server.py`."""
    src = MCP_SERVER_PY.read_text(encoding="utf-8")
    names = set(re.findall(r"@mcp\.tool\(\)\s*(?:@[\w.]+\s*)*def\s+(oh_bros_\w+)", src))
    assert names, f"no @mcp.tool definitions found in {MCP_SERVER_PY}"
    return names


def _registered_ui_entrypoint() -> str:
    src = APP_TOOLS_PY.read_text(encoding="utf-8")
    names = set(re.findall(r'name="(oh_bros_\w+)"', src))
    assert "oh_bros_dashboard" in names, "oh_bros_dashboard entrypoint missing from app_tools.py"
    return "oh_bros_dashboard"


SERVER_TOOLS = _registered_server_tools()
DASHBOARD_TOOL = _registered_ui_entrypoint()
MODEL_VISIBLE_TOOLS = SERVER_TOOLS | {DASHBOARD_TOOL}
# Concrete app-only tool identifiers (the `oh_bros_ui_*` wildcard is prose, not an identifier).
CONCRETE_UI_TOOLS = set(UI_TOOL_NAMES)


def _arena_skill_text(base: Path = PLUGIN_DIR) -> str:
    return (base / "skills/bros-arena/SKILL.md").read_text(encoding="utf-8")


def _arena_phase_section(heading: str, base: Path = PLUGIN_DIR) -> str:
    """Extract exactly one `## Phase X` section body (up to the next `## ` heading)."""
    match = re.search(
        rf"^{re.escape(heading)}\b[^\n]*\n(?P<body>.*?)(?=^## |\Z)",
        _arena_skill_text(base),
        re.MULTILINE | re.DOTALL,
    )
    assert match is not None, f"bros-arena SKILL.md is missing the `{heading}` section"
    return match.group("body")


def _arena_phase_f_bullet(marker: str, base: Path) -> str:
    """Extract one Phase F bullet body (from `marker` up to the next `- ` bullet line)."""
    phase_f = _arena_phase_section("## Phase F", base)
    assert marker in phase_f, f"Phase F is missing the bullet: {marker}"
    return phase_f.split(marker, 1)[1].split("\n- ", 1)[0]


def test_readme_anchors_schema_version_and_tool_surface() -> None:
    readme = README.read_text(encoding="utf-8")
    assert f"Schema v{SCHEMA_VERSION}" in readme
    assert f"{len(SERVER_TOOLS)}-tool MCP server" in readme
    assert f"{len(UI_TOOL_NAMES)} app-only" in readme
    missing = sorted(name for name in MODEL_VISIBLE_TOOLS if name not in readme)
    assert not missing, f"README omits registered model-visible MCP tools: {missing}"


def test_readme_documents_exactly_the_plugin_skill_names() -> None:
    """README must name every `bros-*` skill in PLUGIN_SKILL_NAMES and no stale pre-rename ids."""
    readme = README.read_text(encoding="utf-8")
    missing = [name for name in PLUGIN_SKILL_NAMES if name not in readme]
    assert not missing, f"README omits plugin skills: {missing}"
    for stale in ("oh-bros-orchestrate", "oh-bros-review"):
        assert stale not in readme, f"README still references stale skill id `{stale}`"


def test_readme_plugin_skills_bullet_list_matches_plugin_skill_names() -> None:
    """The bullet list under `## Plugin Skills (`bros-*`)` must enumerate exactly
    PLUGIN_SKILL_NAMES, so deleting a skill bullet cannot be masked by cross-references
    elsewhere in the README (e.g. a `bros-why` mention inside the `bros-how` bullet)."""
    readme = README.read_text(encoding="utf-8")
    section = re.search(
        r"^## Plugin Skills \(`bros-\*`\)\s*\n(?P<body>.*?)(?=^## )",
        readme,
        re.MULTILINE | re.DOTALL,
    )
    assert section is not None, "README is missing the `## Plugin Skills (`bros-*`)` section"
    bullets = re.findall(r"^- \*\*`(bros-[a-z-]+)`\*\*", section.group("body"), re.MULTILINE)
    assert len(bullets) == len(set(bullets)), f"duplicate plugin skill bullets: {bullets}"
    assert set(bullets) == set(PLUGIN_SKILL_NAMES), (
        f"plugin skill bullet drift: bullets={sorted(bullets)} vs PLUGIN_SKILL_NAMES={sorted(PLUGIN_SKILL_NAMES)}"
    )


@pytest.mark.parametrize(
    "guide", [README, PLUGIN_DIR / "rules/AGENTS.md", PLUGIN_DIR / "skills/bros-orchestrate/SKILL.md"]
)
def test_fast_path_keeps_explicit_bugfix_exception_local(guide: Path) -> None:
    """T03. Other low-risk edits retain their fast path even after bugfix opts out."""
    guidance = guide.read_text(encoding="utf-8").lower().splitlines()
    assert any("50" in line and "bros-bugfix" in line and "except" in line for line in guidance)


def test_bench_suite_choices_track_valid_suites() -> None:
    assert "phase3" in VALID_SUITES
    assert VALID_SUITES is bench_suites.VALID_SUITES, "bench.VALID_SUITES must re-export the leaf tuple"
    parser = build_parser()
    for suite in ("all", *VALID_SUITES):
        assert parser.parse_args(["bench", "--suite", suite]).suite == suite
    with pytest.raises(SystemExit):
        parser.parse_args(["bench", "--suite", "not-a-registered-suite"])


def test_build_parser_accepts_phase3_without_importing_bench_or_mcp_server() -> None:
    """Fresh interpreter: the latency-sensitive `hook` path must not pull the heavy bench/MCP stack."""
    script = (
        "import sys\n"
        "from oh_bros.cli import build_parser\n"
        "parser = build_parser()\n"
        "assert parser.parse_args(['bench', '--suite', 'phase3']).suite == 'phase3'\n"
        "heavy = sorted(name for name in ('oh_bros.bench', 'oh_bros.mcp_server') if name in sys.modules)\n"
        "assert not heavy, heavy\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, f"fresh import failed:\n{completed.stdout}\n{completed.stderr}"


@pytest.mark.parametrize("rel", DOC_SURFACES)
def test_packaged_plugin_files_stay_byte_identical(rel: str) -> None:
    source = PLUGIN_DIR / rel
    packaged = PACKAGED_PLUGIN_DIR / rel
    assert source.read_bytes() == packaged.read_bytes(), f"packaged plugin drift: {rel}"


@pytest.mark.parametrize(
    ("relative_path", "max_bytes"),
    [
        ("rules/AGENTS.md", 2600),
        ("skills/bros-orchestrate/SKILL.md", 7200),
        ("skills/bros-review/SKILL.md", 3200),
        ("skills/bros-bugfix/SKILL.md", 8175),
    ],
)
def test_host_prompt_byte_budget(relative_path: str, max_bytes: int) -> None:
    actual_bytes = (PLUGIN_DIR / relative_path).stat().st_size
    assert actual_bytes <= max_bytes, f"{relative_path}: {actual_bytes} bytes exceeds {max_bytes}"


@pytest.mark.parametrize("rel", DOC_SURFACES)
def test_plugin_docs_tool_identifiers_registered_and_integrate_batch_not_promised(rel: str) -> None:
    text = (PLUGIN_DIR / rel).read_text(encoding="utf-8")
    # Scan EVERY `oh_bros_*` token, not just identifiers wrapped in backticks, so prose or table drift fails too.
    identifiers = {m.group(0) for m in OH_BROS_TOKEN_RE.finditer(text)}
    non_ui = {name for name in identifiers if not name.startswith("oh_bros_ui_")}
    unregistered = sorted(non_ui - MODEL_VISIBLE_TOOLS)
    assert not unregistered, f"{rel} references unregistered model-visible tools: {unregistered}"
    assert "oh_bros_integrate_batch" not in text, f"{rel} promises a standalone oh_bros_integrate_batch tool"


@pytest.mark.parametrize("rel", DOC_SURFACES)
def test_plugin_docs_concrete_ui_tool_identifiers_registered(rel: str) -> None:
    text = (PLUGIN_DIR / rel).read_text(encoding="utf-8")
    identifiers = {m.group(0) for m in OH_BROS_TOKEN_RE.finditer(text)}
    # The `oh_bros_ui_*` wildcard is matched by the token regex as the bare prefix `oh_bros_ui_`:
    # it is prose, not a concrete app tool. Any other `oh_bros_ui_<name>` (e.g. a typo) must be
    # registered in `UI_TOOL_NAMES`, so doc drift can never advertise a non-existent UI tool.
    concrete_ui = {
        name
        for name in identifiers
        if name.startswith("oh_bros_ui_") and name != "oh_bros_ui_"
    }
    unregistered = sorted(concrete_ui - CONCRETE_UI_TOOLS)
    assert not unregistered, f"{rel} references unregistered app-only UI tools: {unregistered}"


def test_orchestrate_skill_documents_non_deferred_write_task_finalization() -> None:
    """An interactive final merge needs a full proof even when auto could prune checks."""
    text = (PLUGIN_DIR / "skills/bros-orchestrate/SKILL.md").read_text(encoding="utf-8")
    assert "`integrate_batch` is NOT a standalone interactive MCP tool" in text
    assert "Skip automatic DAG integration and write-task acceptance" in text
    assert "non-deferred final **write-task**" in text
    assert 'oh_bros_decide(decision="accept", defer_integration_verify=False, verify_scope="full")' in text
    assert "read-only" in text and "without a new merge runs no checks" in text
    for field in ("integration_error", "verification_level", "verification_passed", "verification_runs_count"):
        assert field in text


def test_standalone_review_is_report_only_and_authorized_repairs_go_to_writers() -> None:
    skill = (PLUGIN_DIR / "skills/bros-review/SKILL.md").read_text(encoding="utf-8")
    rules = (PLUGIN_DIR / "rules/AGENTS.md").read_text(encoding="utf-8")
    for text in (skill, rules):
        assert "Standalone `/bros-review` is report-only" in text
    assert "no edits, write tasks or apply" in skill
    assert "authorized" in skill and "writer" in skill
    assert "Resolve failing deterministic checks" not in skill and "Fix every blocker/high" not in skill
    assert 'access="read_only"' in skill
    for token in ("Verdict:", "- none", "review_verdict", "review_coverage_ok", "criterion: AC-", "P0/P1"):
        assert token in skill


def test_plugin_skills_dirs_match_plugin_skill_names_without_legacy_dirs() -> None:
    """Both the source and packaged plugin must carry the registered skills and no legacy dirs."""
    for base in (PLUGIN_DIR, PACKAGED_PLUGIN_DIR):
        skills_root = base / "skills"
        assert skills_root.is_dir(), f"skills dir missing: {skills_root}"
        names = {entry.name for entry in skills_root.iterdir() if entry.is_dir()}
        assert names == set(PLUGIN_SKILL_NAMES), f"skill set drift under {skills_root}"
        for legacy in ("orchestrate", "review"):
            assert not (skills_root / legacy).exists(), f"legacy skill dir still present: {skills_root / legacy}"


@pytest.mark.parametrize("skill", PLUGIN_SKILL_NAMES)
def test_skill_frontmatter_name_matches_dir_and_has_no_stale_skill_tokens(skill: str) -> None:
    text = (PLUGIN_DIR / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")
    match = re.search(r"^name:\s*(\S+)\s*$", text, re.MULTILINE)
    assert match is not None, f"{skill}: missing YAML frontmatter `name:`"
    assert match.group(1) == skill, f"{skill}: frontmatter name {match.group(1)!r} does not match directory"
    for stale in ("oh-bros-orchestrate", "oh-bros-review"):
        assert stale not in text, f"{skill} still references stale skill id `{stale}`"


@pytest.mark.parametrize("skill", PLUGIN_SKILL_NAMES)
def test_native_dispatch_documents_fencing_credentials(skill: str) -> None:
    text = (PLUGIN_DIR / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")
    for section in re.split(r"^## ", text, flags=re.MULTILINE):
        if "oh_bros_native_ack" in section or "oh_bros_report_submit" in section:
            for field in ("lease_token", "expected_attempt", "expected_revision"):
                assert field in section, f"{skill} omits {field} from native dispatch"


@pytest.mark.parametrize("skill", ["bros-why", "bros-how", "bros-interrogate", "bros-forge", "bros-crucible"])
def test_read_only_fanout_starts_all_executors_before_waiting(skill: str) -> None:
    text = (PLUGIN_DIR / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")
    dispatch = " ".join(text.split())
    assert re.search(r"Execute every prepared (worker|adversary) before waiting", dispatch)
    assert "stop calling tools until woken" not in dispatch
    assert "oh-bros exec <task_id>" in dispatch
    assert dispatch.index("oh_bros_native_ack") < dispatch.index("[oh-bros task=<task_id>]") < dispatch.index("oh_bros_report_submit(...)")


def test_bros_why_documents_record_based_investigation() -> None:
    text = (PLUGIN_DIR / "skills/bros-why/SKILL.md").read_text(encoding="utf-8")
    assert "git log" in text and "gh pr view" in text  # commits & PRs are harvested first
    assert "git log -L <start>,<end>:<file>" in text  # canonical line-range form
    assert "git log -L <file>:<lines>" not in text  # never the invalid reversed form
    assert "**Direct Record**" in text
    assert "**Inferences**" in text
    assert "oh_bros_native_ack" in text and "oh_bros_report_submit" in text
    assert "`worktree_path` when present" in text  # read-only native:research receipts omit worktree_path


def test_bros_why_queries_merged_history_and_distinguishes_missing_access() -> None:
    text = (PLUGIN_DIR / "skills/bros-why/SKILL.md").read_text(encoding="utf-8")
    search = re.search(r"`gh pr list ([^`]+)`", text)
    assert search and "--state merged" in search[1] and '--search "<SHA>"' in search[1]
    view = re.search(r"gh pr view <n> --json ([A-Za-z,]+)", text)
    assert view and {"url", "body", "comments", "reviews", "closingIssuesReferences"} <= set(view[1].split(","))
    assert "gh api --paginate" in text and "/pulls/<n>/comments" in text
    assert "no match" in text and "unavailable" in text


def test_bros_how_reconciles_the_requested_version_across_worker_views() -> None:
    text = (PLUGIN_DIR / "skills/bros-how/SKILL.md").read_text(encoding="utf-8")
    for term in ("base_commit", "dirty_workspace_warning", "stale_base_warning", "depends_on",
                 "git status --short", "git diff HEAD", "untracked", "CLI", "Native", "worktree_path"):
        assert term in text
    assert "working tree" in text and "unverified" in text


def test_interrogation_keeps_local_changes_out_of_git_history() -> None:
    text = " ".join((PLUGIN_DIR / "skills/bros-interrogate/SKILL.md").read_text(encoding="utf-8").split())
    assert 'access="read_only"' in text and "WITHOUT `review_target`" in text
    assert 'review_target="workspace_diff"' not in text and "or commit to the branch" not in text
    for term in ("<merge-base>..HEAD", "git diff HEAD", "untracked", "index", "stash", "isolated copy"):
        assert term in text
    assert "Remind the user that no files were edited" not in text


def test_interrogation_distinguishes_partial_coverage_from_zero_findings() -> None:
    text = " ".join((PLUGIN_DIR / "skills/bros-interrogate/SKILL.md").read_text(encoding="utf-8").split())
    for term in ("distinct", "family", "claimed.status", "partial", "next_offset", "exists=false",
                 "Complete", "Partial", "Blocked", "1/2", "No verified findings"):
        assert term in text
    assert "only for Complete" in text


def test_orchestrate_distinguishes_single_writers_dag_fields_and_check_results() -> None:
    text = (PLUGIN_DIR / "skills/bros-orchestrate/SKILL.md").read_text(encoding="utf-8")
    assert 'access="write"' in text
    assert any("DAG" in line and all(field in line for field in ("non_goals", "competing_group", "frozen_paths"))
               for line in text.splitlines())
    for token in ("oh-bros status --run-id <run_id> --json", "result_json", "attempt", "observed.checks",
                  "mode", "exit_code", "passed", "expect_red"):
        assert token in text


@pytest.mark.parametrize("skill", ["bros-orchestrate", "bros-review"])
def test_extra_round_guidance_preserves_independent_routing(skill: str) -> None:
    text = (PLUGIN_DIR / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")
    assert "review_convergence_needs_decision" in text and "override_reason" in text
    assert "2.5x non-test growth" not in text
    assert all(key in text for key in ("family", "tier", "effort"))


def test_bros_how_documents_read_only_exploration_and_bros_why_redirect() -> None:
    text = (PLUGIN_DIR / "skills/bros-how/SKILL.md").read_text(encoding="utf-8")
    assert "Strictly read-only: never modify code" in text
    assert "`bros-why`" in text
    assert "oh_bros_native_ack" in text and "oh_bros_report_submit" in text
    assert "`worktree_path` when present" in text  # read-only native:research receipts omit worktree_path


def test_bros_arena_documents_best_of_n_checklist_competing_group_and_hidden_rubric() -> None:
    text = _arena_skill_text()
    assert "`Frame` → `Fan out` → `Cross-judge` → `Pick` → `Graft` → `Verify`" in text
    # Phase A keeps the Rubric strictly hidden from Phase B candidates.
    assert "strictly hidden" in _arena_phase_section("## Phase A")
    # Phase B: candidates execute under one `competing_group` for BOTH executor kinds.
    phase_b = _arena_phase_section("## Phase B")
    assert "competing_group" in phase_b
    assert "oh-bros exec <task_id>" in phase_b
    assert "oh_bros_native_ack" in phase_b and "oh_bros_report_submit" in phase_b
    # Phase C: the independent cross-judge is explicitly EXECUTED for both executor kinds.
    phase_c = _arena_phase_section("## Phase C")
    assert "oh-bros exec <task_id>" in phase_c
    assert "oh_bros_native_ack" in phase_c and "oh_bros_report_submit" in phase_c


def _assert_delivery_gates(text: str) -> None:
    assert "0 open blocker/high" in text
    assert "`allowed=true`, no `override_reason`" in text
    assert "Repair authorized in-scope failures within limits, then recheck." in text
    escalation = text.split("Stop and escalate ", 1)[1].split(".", 1)[0]
    for trigger in (
        "unresolved failures", "conflicts", "scope/tampering", "halts", "risk ratchets",
        "anomalies", "uncontracted impacts",
    ):
        assert trigger in escalation


def _assert_skill_delivery(text: str) -> None:
    _assert_delivery_gates(text)
    assert "passing checks, intact frozen paths, blind reviews (`pass`, full coverage" in text
    assert "release gates" in text
    assert "By default, show diff, checks" in text and "open questions" in text
    assert "explicit user confirmation before `oh-bros apply` or other one-way acts" in text
    assert "Run only explicitly pre-authorized named acts without reconfirming. Then report" in text
    assert "Then report full results per Rule 3" in text


@pytest.mark.parametrize("base", (PLUGIN_DIR, PACKAGED_PLUGIN_DIR))
def test_rule_3_limits_pre_authorization_to_clean_named_acts(base: Path) -> None:
    rules = (base / "rules/AGENTS.md").read_text(encoding="utf-8")
    assert re.findall(r"^(\d+)\.\s", rules, re.MULTILINE) == list("12345")
    assert "\n3. **Two-way and one-way doors.** " in rules
    policy, convergence, hookless = rules.split("\n3. ", 1)[1].splitlines()
    assert "Log reversible in-scope choices as `assumption:` in Open Questions" in policy
    assert "Isolate autonomous runs on branches off main" in policy
    assert "Require checks/frozen paths OK, covered blind pass (0 open blocker/high)" in policy
    assert "release `allowed=true`" in policy
    _assert_delivery_gates(policy)
    assert "Show diff/checks/open questions for explicit user confirmation" in policy
    assert "confirmation before `oh-bros apply`/one-way acts" in policy
    assert "Only explicitly pre-authorized named acts skip reconfirmation" in policy
    assert "Then report diff/checks/blind verdict, apply/commit SHA, questions/deferrals" in policy
    assert "two identical consecutive failures (`same_cause`) or `max_continues=2`" in convergence
    assert "full integration diff, cross-family review and frozen checks before applying" in hookless
    assert "apply confirmation" not in hookless


@pytest.mark.parametrize("base", (PLUGIN_DIR, PACKAGED_PLUGIN_DIR))
def test_skills_follow_rule_3_without_expanding_repair_authority(base: Path) -> None:
    skills = base / "skills"
    orchestrate = (skills / "bros-orchestrate/SKILL.md").read_text(encoding="utf-8")
    assert "Escalate irreversible or uncontracted changes per Rule 3" in orchestrate
    assert "On `review_convergence_needs_decision`, stop, inspect and escalate" in orchestrate
    delivery = orchestrate.split("## Review and delivery", 1)[1]
    _assert_skill_delivery(delivery)
    assert "open questions and apply status" in delivery

    review = (skills / "bros-review/SKILL.md").read_text(encoding="utf-8")
    assert "Standalone `/bros-review` is report-only" in review
    repair = review.split("5. **Rule 11", 1)[1]
    assert "Verify checks and reviews before `oh-bros apply`" in repair
    assert "Require confirmation unless explicitly pre-authorized by name with clean Rule 3 gates" in repair

    bugfix = (skills / "bros-bugfix/SKILL.md").read_text(encoding="utf-8")
    intent = " ".join(bugfix.split("## S0", 1)[1].split("## S1", 1)[0].split())
    assert "Never infer permission to commit, submit, shelve, push, merge or run `oh-bros apply`" in intent
    handoff = " ".join(bugfix.split("## Host checks and delivery", 1)[1].split())
    assert "fresh named branch and an unused absolute worktree path outside the project" in handoff
    assert "independent numbered pending CL" in handoff
    assert "By default, get separate confirmation before writing the original workspace" in handoff
    assert "only if the user explicitly pre-authorized that write by name" in handoff
    assert "all checks, blind reviews and delivery gates pass cleanly under Rule 3" in handoff
    assert "Repair authorized in-scope failures within limits, then recheck." in handoff
    assert "Stop and escalate unresolved failures, anomalies or uncontracted impacts" in handoff


@pytest.mark.parametrize("base", (PLUGIN_DIR, PACKAGED_PLUGIN_DIR))
def test_bros_arena_phase_f_splits_code_and_design_arena_verification(base: Path) -> None:
    """Phase F must separate code arenas (`bros-review` + `oh-bros apply`) from read-only
    design arenas; each bullet is checked in isolation so deletions cannot be masked."""
    code = _arena_phase_f_bullet('**Code arenas (`access="write"`)**', base)
    _assert_skill_delivery(" ".join(code.split()))
    assert "bros-review" in code and "before `oh-bros apply`" in code
    assert "explicit user confirmation" in code
    design = _arena_phase_f_bullet('**Design / architecture arenas (`role="design", access="read_only"`)**', base)
    assert "`bros-interrogate`" in design
    assert "no `oh-bros apply`" in design
    assert "no code-diff" in design
    assert "no code-diff `bros-review`" in design


def test_bros_interrogate_documents_report_only_verified_findings() -> None:
    text = (PLUGIN_DIR / "skills/bros-interrogate/SKILL.md").read_text(encoding="utf-8")
    assert "Report-only" in text
    assert "Independently verify EVERY claim" in text
    assert "dropped counts" in text and "reasons" in text
    assert "Contrast with `bros-review`" in text
    # Adversaries must be explicitly EXECUTED for both executor kinds before waiting.
    assert "oh-bros exec <task_id>" in text
    assert "oh_bros_native_ack" in text and "oh_bros_report_submit" in text


@pytest.mark.parametrize("base", (PLUGIN_DIR, PACKAGED_PLUGIN_DIR))
def test_rules_agents_md_requires_explicit_invocation_only(base: Path) -> None:
    """Oh-Bros is opt-in: rules must forbid autonomous use and default to the selected host model."""
    rules = (base / "rules/AGENTS.md").read_text(encoding="utf-8").lower()
    assert "explicit-invocation-only mandate" in rules
    assert "never autonomously decide to use oh-bros" in rules
    assert "explicitly invokes an oh-bros command" in rules
    assert "selected in the antigravity conversation" in rules
    assert "no automatic delegation" in rules
    assert "no automatic external blind review" in rules
    assert "apply **only** after the user has explicitly invoked oh-bros" in rules
    assert "never proactively invoke oh-bros without an explicit user command" in rules


def _skill_description(skill: str, base: Path) -> str:
    text = (base / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")
    frontmatter = re.search(r"\A---\n(?P<body>.*?)\n---\n", text, re.DOTALL)
    assert frontmatter is not None, f"{skill}: missing YAML frontmatter"
    block = re.search(
        r"^description:\s*>-\s*\n(?P<lines>(?:^[ \t]+[^\n]*\n)+)",
        frontmatter.group("body"),
        re.MULTILINE,
    )
    assert block is not None, f"{skill}: missing folded `description:` block"
    return " ".join(line.strip() for line in block.group("lines").splitlines())


@pytest.mark.parametrize("skill", PLUGIN_SKILL_NAMES)
def test_skill_descriptions_gate_activation_on_explicit_invocation(skill: str) -> None:
    """Every bros-* description must lead with the opt-in gate and forbid auto-triggering."""
    for base in (PLUGIN_DIR, PACKAGED_PLUGIN_DIR):
        description = _skill_description(skill, base)
        lowered = description.lower()
        assert lowered.startswith("only activate when the user explicitly invokes"), (
            f"{skill} under {base}: description does not lead with the activation gate"
        )
        assert f"`/{skill}`" in description, f"{skill}: description missing its explicit slash command"
        assert "do not auto-trigger" in lowered, f"{skill}: description does not forbid auto-triggering"
        assert "handle the request directly" in lowered, f"{skill}: description missing non-invoked fallback"
        assert "selected antigravity model" in lowered, f"{skill}: description missing selected host model"


def test_plugin_manifest_is_explicitly_invoked_and_versioned() -> None:
    manifest = json.loads((PACKAGED_PLUGIN_DIR / "plugin.json").read_text(encoding="utf-8"))
    assert manifest["version"] == "0.18.3"
    description = manifest["description"].lower()
    assert "explicitly invoked" in description
    assert "never auto-triggered" in description
    assert set(re.findall(r"/(bros-[a-z-]+)", description)) == set(PLUGIN_SKILL_NAMES)
    prompts = manifest["suggestedPrompts"]
    assert prompts, "plugin.json must advertise suggested prompts"
    assert all(prompt.startswith("/bros-") for prompt in prompts), prompts
    assert {prompt.split()[0] for prompt in prompts} >= {"/bros-orchestrate", "/bros-review", "/bros-arena"}
