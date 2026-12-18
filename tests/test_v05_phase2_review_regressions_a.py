"""Regression tests for the Phase 2 Wave 1 Codex blind review findings (A worker, findings 1-15)."""

from __future__ import annotations

import shutil
import subprocess
import sys
from contextlib import contextmanager
from difflib import unified_diff
from pathlib import Path

import pytest

from oh_bros.contracts import (
    AgentRecord,
    ExecutorKind,
    ModeProbeResult,
    ModelOption,
    ModelTier,
    RiskLevel,
    TaskBrief,
)

RISK_ORDER = list(RiskLevel)
RUN = "phase2-regressions-a"
SOURCE = "pkg/amount.py"
AC = {"id": "check", "text": "Check the result", "check": "echo ok"}
HAS_GIT = shutil.which("git") is not None


def brief(**fields):
    return TaskBrief(**({"goal": "Adjust a label", "risk": "low", "access": "read_only",
                         "write_scope": [SOURCE], "acceptance_criteria": [AC]} | fields))


def diff(old: str, new: str, file: str = SOURCE) -> str:
    lines = unified_diff(old.splitlines(), new.splitlines(), f"a/{file}", f"b/{file}", lineterm="")
    return f"diff --git a/{file} b/{file}\n" + "\n".join(lines) + "\n"


def put(root: Path, name: str, body: str) -> Path:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


@pytest.fixture
def paths(tmp_path: Path):
    from oh_bros.paths import ensure_dirs, resolve_paths

    resolved = resolve_paths()
    ensure_dirs(resolved)
    return resolved


def ledger_for(paths):
    from oh_bros.storage.sqlite_ledger import Ledger

    return Ledger(paths.db_path)


def ratchet(patch: str, *, current: RiskLevel = RiskLevel.LOW, **kwargs):
    from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet

    return evaluate_diff_ast_ratchet(current_risk=current, diff_text=patch, **kwargs)


def triggers(outcome) -> set[str]:
    return {event.trigger_id for event in outcome.events}


def _opt(
    slug: str,
    tier: ModelTier,
    *,
    family: str = "openai",
    efforts: tuple[str, ...] = ("low", "medium", "high"),
) -> ModelOption:
    return ModelOption(
        slug=slug,
        provider=family,
        provider_channel=f"{family}:default",
        family=family,
        tier=tier,
        tier_src="explicit",
        credential="verified",
        efforts=list(efforts),
    )


def _agent(
    agent_id: str = "solo",
    family: str = "openai",
    options: list[ModelOption] | None = None,
    *,
    executor: ExecutorKind = ExecutorKind.CLI,
) -> AgentRecord:
    options = options or [_opt(f"{family}-flagship", ModelTier.FLAGSHIP, family=family)]
    return AgentRecord(
        agent_id=agent_id,
        display_name=agent_id,
        family=family,
        vendor=family,
        executor=executor,
        selected_binary=sys.executable,
        health="L3",
        auth_state="verified",
        capabilities=["code_read", "code_write"],
        model_options=options,
        default_model=options[0].slug,
        efforts=["low", "medium", "high", "xhigh"],
    )


# ── Finding 1: persist_ratchet_events never lowers CRITICAL ───────────────────


def test_persist_ratchet_keeps_critical_without_new_events(paths, tmp_path):
    from oh_bros.routing.ratchet import RatchetOutcome, persist_ratchet_events

    ledger = ledger_for(paths)
    request = brief(risk="critical")
    row, _ = ledger.prepare_task(
        run_id=RUN, request_id="critical", project_root=str(tmp_path), brief=request,
        agent_id="codex", family="openai", model=None, effort=None,
    )
    task_id = row["task_id"]
    outcome = RatchetOutcome(
        risk_before=RiskLevel.CRITICAL, risk_after=RiskLevel.CRITICAL, events=[],
    )
    # With zero ratchet rows the ledger's generic default is only `medium`; persistence must not
    # lower the authoritative CRITICAL outcome to that default.
    assert ledger.get_effective_risk(task_id) == "medium"
    assert persist_ratchet_events(ledger, run_id=RUN, task_id=task_id, outcome=outcome) == RiskLevel.CRITICAL
    # The audit history is untouched: no fabricated event was appended.
    assert ledger.get_risk_ratchet(task_id) == []


# ── Finding 2: bare strings are single review families, never char sequences ──


def test_delivery_gate_bare_string_is_one_family():
    from oh_bros.routing.ratchet import check_delivery_gate

    gate = check_delivery_gate(
        risk_effective_final=RiskLevel.HIGH,
        delivered_review_families="openai",
        primary_author_families="openai",
        review_verdicts="pass",
    )
    assert gate.delivered_review_families == 0
    assert not gate.allowed
    assert gate.required_review_families == 1
    assert "requires 1 independent review family, delivered 0" in gate.missing_requirements

    medium = check_delivery_gate(
        risk_effective_final=RiskLevel.MEDIUM,
        delivered_review_families=" Red ",
        primary_author_families="blue",
        review_verdicts="PASS",
    )
    assert medium.allowed and medium.delivered_review_families == 1


# ── Finding 3: A1 deleted public API + multiline public signatures ────────────


@pytest.mark.parametrize(("old", "new"), [
    ("def price(x):\n    return x\n", ""),
    ("class Ledger:\n    pass\n", ""),
])
def test_a1_deleted_public_declaration(old, new):
    outcome = ratchet(diff(old, new))
    assert outcome.risk_after == RiskLevel.HIGH and "A1" in triggers(outcome)


def test_a1_multiline_public_signature_parameter_change():
    old = "def price(\n    x,\n    y=1,\n):\n    return x + y\n"
    new = "def price(\n    x,\n    y=2,\n):\n    return x + y\n"
    outcome = ratchet(diff(old, new))
    assert outcome.risk_after == RiskLevel.HIGH and "A1" in triggers(outcome)


def test_a1_multiline_signature_body_only_change_is_not_signature_change():
    old = "def price(\n    x,\n):\n    return x\n"
    new = "def price(\n    x,\n):\n    return x + 1\n"
    outcome = ratchet(diff(old, new))
    assert "A1" not in triggers(outcome)


# ── Finding 4: A2 regex variants + A3 multiline subprocess arguments ─────────


@pytest.mark.parametrize("line", [
    'found = re.fullmatch("a+", text)',
    'found = re.findall("a+", text)',
    'found = re.finditer("a+", text)',
    'found = re.split("a+", text)',
])
def test_a2_expanded_regex_variants(line):
    outcome = ratchet(diff("found = text", line))
    assert outcome.risk_after == RiskLevel.HIGH and "A2" in triggers(outcome)


@pytest.mark.parametrize("call", ["subprocess.run", "subprocess.Popen", "subprocess.check_output", "subprocess.check_call"])
def test_a3_multiline_subprocess_argument_change(call):
    old = f"def run(cmd):\n    proc = {call}(\n        [cmd],\n        check=True,\n    )\n    return proc\n"
    new = f"def run(cmd):\n    proc = {call}(\n        [cmd, '--unsafe'],\n        check=True,\n    )\n    return proc\n"
    outcome = ratchet(diff(old, new))
    assert outcome.risk_after == RiskLevel.HIGH and "A3" in triggers(outcome)


# ── Finding 5: pytestmark = pytest.mark.skip(...) test weakening ─────────────


@pytest.mark.parametrize("line", [
    'pytestmark = pytest.mark.skip(reason="legacy")',
    'pytestmark = pytest.mark.xfail(reason="legacy")',
])
def test_a5_pytestmark_without_decorator_at(line):
    old = "def test_sum():\n    assert 1 == 1\n"
    new = old + line + "\n"
    outcome = ratchet(diff(old, new, "tests/test_sum.py"))
    assert outcome.risk_after == RiskLevel.HIGH and "A5" in triggers(outcome)


# ── Finding 6: A6 relative-import fan-in ─────────────────────────────────────


def test_a6_relative_imports_count_toward_fan_in(tmp_path):
    put(tmp_path, "pkg/price.py", "def total(value):\n    return value\n")
    put(tmp_path, "pkg/order.py", "from .price import total\n")
    put(tmp_path, "pkg/billing.py", "from . import price\n")
    put(tmp_path, "pkg/sub/deep.py", "from ..price import total\n")
    put(tmp_path, "reader_abs.py", "import pkg.price\n")
    put(tmp_path, "reader_from.py", "from pkg.price import total\n")
    patch = diff("def total(value):\n    return value\n", "def total(value):\n    return value + 1\n", "pkg/price.py")
    outcome = ratchet(patch, project_root=tmp_path, changed_files=["pkg/price.py"])
    assert outcome.risk_after == RiskLevel.MEDIUM and "A6" in triggers(outcome)
    detail = next(event.detail for event in outcome.events if event.trigger_id == "A6")
    assert "fan-in 5" in detail


# ── Finding 7: A4 bare except with a trailing comment ────────────────────────


@pytest.mark.parametrize("except_line", ["except:  # legacy", "except Exception:  # legacy"])
def test_a4_bare_except_with_trailing_comment(except_line):
    old = "def amount(n):\n    try:\n        return n + 1\n    finally:\n        pass\n"
    new = f"def amount(n):\n    try:\n        return n + 1\n    {except_line}\n        pass\n"
    outcome = ratchet(diff(old, new))
    assert outcome.risk_after == RiskLevel.MEDIUM and "A4" in triggers(outcome)


# ── Finding 8: S1 checks every path component + bracket glob literals ────────


@pytest.mark.parametrize("path", [
    r"src\AUTH\session.py",
    "src/[p]olicy.py",
    "SECRETS/values.py",
    "pkg/[c]rypto.py",
])
def test_s1_sensitive_directory_segments_and_bracket_globs(path):
    from oh_bros.routing.triage import triage_task_brief

    result = triage_task_brief(brief(access="write", write_scope=[path]))
    assert result.risk_static == RiskLevel.HIGH
    assert any(signal.signal_id == "S1" for signal in result.signals)


# ── Finding 9: S7 authentication disabling variants ──────────────────────────


@pytest.mark.parametrize("goal", [
    "Disable authentication for the legacy route",
    "Bypass auth on the admin endpoint",
    "Remove authorization from this handler",
    "Turn off auth entirely",
    "disable authentication checks in production",
])
def test_s7_auth_disable_variants_need_decision(goal):
    from oh_bros.routing.triage import triage_task_brief

    result = triage_task_brief(brief(goal=goal, write_scope=["pkg/label.py"]))
    signal = next(signal for signal in result.signals if signal.signal_id == "S7")
    assert signal.risk == RiskLevel.HIGH and signal.requires_needs_decision
    assert result.risk_static == RiskLevel.HIGH and result.requires_needs_decision


# ── Finding 10: R-IQ hard floor for a LOW deliverable role ───────────────────


def test_low_deliverable_lone_workhorse_fails_closed(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-workhorse", ModelTier.WORKHORSE, efforts=("low",))])
    refused = router.route(brief(role="design", risk="low", allow_tier_downgrade=False), [agent])
    assert refused.selected_agent is None

    allowed = router.route(brief(role="design", risk="low", allow_tier_downgrade=True), [agent])
    assert allowed.selected_agent is not None and allowed.selected_tier == ModelTier.WORKHORSE.value


def test_low_deliverable_explicit_matrix_lowering_is_honoured(paths):
    from oh_bros.paths import save_yaml_file
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-workhorse", ModelTier.WORKHORSE, efforts=("high",))])
    save_yaml_file(
        paths.config_dir / "preferences.yaml",
        {"routing": {"role_risk_tier_matrix": {"design": {"low": "workhorse"}}}},
    )
    decision = router.route(brief(role="design", risk="low", allow_tier_downgrade=False), [agent])
    assert decision.selected_agent is not None and decision.selected_tier == ModelTier.WORKHORSE.value


# ── Finding 11: CRITICAL exclude_families is never waived by override ────────


def test_critical_excluded_family_is_never_waived_by_override(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    openai = _agent(
        "openai-only", "openai",
        [_opt("openai-flagship", ModelTier.FLAGSHIP, family="openai", efforts=("high", "xhigh"))],
    )
    request = dict(
        role="verify_review", risk="critical", exclude_families=["openai"],
        override_reason="incident", allow_tier_downgrade=True,
    )
    refused = router.route(brief(**request), [openai])
    assert refused.selected_agent is None

    deepseek = _agent(
        "deepseek", "deepseek",
        [_opt("deepseek-flagship", ModelTier.FLAGSHIP, family="deepseek", efforts=("high", "xhigh"))],
    )
    selected = router.route(brief(**request), [openai, deepseek])
    assert selected.selected_agent is not None and selected.selected_family == "deepseek"
    assert selected.review_independence == "independent"


# ── Finding 12: untracked + snapshot reads are descriptor-bound ──────────────


def _git(cwd: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=cwd, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return result.stdout


def _spy_open(monkeypatch, blind, seen):
    original = blind._open_file_fd_safe

    @contextmanager
    def spy(root, resolved, rel):
        seen.append((Path(root), rel))
        with original(root, resolved, rel) as fd:
            yield fd

    monkeypatch.setattr(blind, "_open_file_fd_safe", spy)


@pytest.mark.skipif(not HAS_GIT, reason="git is required")
def test_untracked_diff_reads_use_fd_safe(tmp_path, monkeypatch):
    from oh_bros.quality import blind_review as blind

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    put(repo, "tracked.txt", "base\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    put(repo, "notes.md", "untracked notes\n")
    seen: list[tuple[Path, str]] = []
    _spy_open(monkeypatch, blind, seen)
    text, files = blind._workspace_diff_git(repo, None)
    assert "notes.md" in files and "untracked notes" in text
    assert any(rel == "notes.md" for _, rel in seen)


def test_snapshot_diff_reads_use_fd_safe(tmp_path, monkeypatch):
    from oh_bros.quality import blind_review as blind

    root = tmp_path / "root"
    baseline = tmp_path / "baseline"
    put(baseline, SOURCE, "amount = 1\n")
    put(root, SOURCE, "amount = 2\n")
    seen: list[tuple[Path, str]] = []
    _spy_open(monkeypatch, blind, seen)
    text, files = blind._workspace_diff_snapshot(root, baseline, None)
    assert SOURCE in files and "amount = 2" in text
    assert sum(1 for _, rel in seen if rel == SOURCE) >= 2


# ── Finding 13: all-segment secret paths + inline secret scrubbing ───────────


def test_visible_rejects_secret_directory_segments():
    from oh_bros.quality import blind_review as blind

    assert not blind._visible(".env.d/values.py", None)
    assert not blind._visible("pkg/.env/values.py", None)
    assert blind._visible("pkg/values.py", None)


@pytest.mark.parametrize("secret", [
    "AKIAABCDEFGHIJKLMNOP",
    "ghp_abcdefghijklmnopqrstuvwx",
    "sk-abcdefghijklmnopqrstuvwx",
    "Bearer abcdefghijklmnopqrstuvwx",
    'password = "hunter2"',
    'api_key = "super-secret-value"',
    'private_key: "not-a-real-key-material"',
    'secret: "another-secret-value"',
    'token = "token-value-123456"',
    "-----BEGIN RSA PRIVATE KEY-----\nMIIEexample\n-----END RSA PRIVATE KEY-----",
])
def test_sanitize_text_redacts_inline_secrets(secret):
    from oh_bros.quality import blind_review as blind

    rendered = blind._sanitize_text(f"before\n{secret}\nafter")
    assert secret not in rendered
    assert "[REDACTED_SECRET]" in rendered


def test_context_redacts_unchanged_inline_secret(tmp_path):
    from oh_bros.quality import blind_review as blind

    root = tmp_path / "root"
    old = 'def amount(n):\n    token = "supersecretvalue123"\n    return n + 1\n'
    new = 'def amount(n):\n    token = "supersecretvalue123"\n    return n + 2\n'
    put(root, SOURCE, new)
    context, _, _ = blind._build_self_contained_context(
        root, [(SOURCE, diff(old, new))],
    )
    assert "def amount(n)" in context and "return n + 2" in context
    assert "supersecretvalue123" not in context and "[REDACTED_SECRET]" in context


def test_context_walk_skips_secret_directories(tmp_path):
    from oh_bros.quality import blind_review as blind

    root = tmp_path / "root"
    put(root, ".env.d/values.py", "TOKEN = 'hidden'\n")
    put(root, "pkg/amount.py", "def amount(n):\n    return n\n")
    safe = blind._safe_walk_context_files(root, root.resolve())
    assert "pkg/amount.py" in safe
    assert all(".env.d" not in rel for rel in safe)


# ── Finding 14: integration context binds to the exact committed state ──────


@pytest.mark.skipif(not HAS_GIT, reason="git is required")
def test_integration_context_uses_committed_state_not_dirty_worktree(paths, tmp_path):
    from oh_bros.paths import save_yaml_file
    from oh_bros.quality import blind_review as blind

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    save_yaml_file(paths.config_dir / "preferences.yaml", {"routing": {}})
    base_body = "def amount(n):\n    return n + 1\n"
    head_body = "def amount(n):\n    return n + 2\n"
    put(repo, SOURCE, base_body)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    base_commit = _git(repo, "rev-parse", "HEAD").strip()
    put(repo, SOURCE, head_body)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "head")
    head_commit = _git(repo, "rev-parse", "HEAD").strip()
    # Dirty the mutable worktree AFTER the integration state commit was created.
    put(repo, SOURCE, "def amount(n):\n    return n + 999  # dirty_marker\n")

    ledger = ledger_for(paths)
    run_id = "integration-binding"
    ledger.ensure_run(run_id, str(repo), base_commit=base_commit)
    ledger.set_run_integration_info(run_id, branch="main", worktree=str(repo))
    pack = blind.build_blind_review_pack(run_id, target="integration", ledger=ledger, paths=paths)
    content = pack.pack_path.read_text(encoding="utf-8")
    assert head_commit in (pack.integration_state_id or "")
    assert "dirty_marker" not in content
    assert "return n + 2" in content

    committed, _ = blind._read_context_text_git(repo, head_commit, SOURCE)
    assert committed is not None and "return n + 2" in committed and "dirty_marker" not in committed
    listed = blind._list_context_files_git(repo, head_commit)
    assert SOURCE in listed


# ── Finding 15: caller truncation propagates into context_truncated ─────────


def test_caller_truncation_is_reported(tmp_path):
    from oh_bros.quality import blind_review as blind

    root = tmp_path / "root"
    old = "def target(n):\n    return n + 1\n"
    new = "def target(n):\n    return n + 2\n"
    put(root, "pkg/mod.py", new)
    put(root, "caller.py", "".join(f"value_{i} = target({i})\n" for i in range(130)))
    patch = diff(old, new, "pkg/mod.py")
    callers = blind._scan_context_reverse_callers(
        root, root.resolve(),
        [{"name": "target", "file": "pkg/mod.py", "line": 1, "span": (1, 2)}],
        ["caller.py"],
    )
    assert isinstance(callers, tuple) and len(callers) == 2
    found, truncated = callers
    assert found and truncated and len(found) == blind._MAX_CONTEXT_CALLERS_PER_SYMBOL

    rendered, _, context_truncated = blind._build_self_contained_context(
        root, [("pkg/mod.py", patch)], include_callers_and_tests=True,
    )
    assert rendered and context_truncated


@pytest.mark.skipif(not HAS_GIT, reason="git is required")
def test_pack_header_exposes_caller_truncation(paths, tmp_path):
    from oh_bros.quality import blind_review as blind

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    put(repo, "pkg/mod.py", "def target(n):\n    return n + 1\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    put(repo, "pkg/mod.py", "def target(n):\n    return n + 2\n")
    put(repo, "caller.py", "".join(f"value_{i} = target({i})\n" for i in range(130)))
    ledger = ledger_for(paths)
    ledger.ensure_run("caller-cap", str(repo))
    pack = blind.build_blind_review_pack(
        "caller-cap", target="workspace_diff", ledger=ledger, paths=paths, include_callers_and_tests=True
    )
    assert pack.context_truncated
    assert "context_truncated: true" in pack.pack_path.read_text(encoding="utf-8")


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-2 Part A regressions (t-0a144d354d): findings 1-10.
# ═══════════════════════════════════════════════════════════════════════════════


def _hunk_patch(context: str, body: str, file: str = SOURCE) -> str:
    return (
        f"diff --git a/{file} b/{file}\n--- a/{file}\n+++ b/{file}\n"
        f"@@ -3,5 +3,5 @@ {context}\n{body}"
    )


# ── R2 Finding 1: delivery-gate positional verdict pairing ───────────────────


def test_delivery_gate_pairs_each_family_with_its_own_positional_verdict():
    from oh_bros.routing.ratchet import check_delivery_gate

    # Blank filtering previously shifted indices: ["A", "B", ""] + ["pass", "", "pass"]
    # paired "B" with the third "pass" and allowed the gate.
    gate = check_delivery_gate(
        risk_effective_final=RiskLevel.HIGH,
        delivered_review_families=["red", "blue", ""],
        primary_author_families=[],
        review_verdicts=["pass", "", "pass"],
    )
    assert not gate.allowed
    assert any("not passing" in item for item in gate.missing_requirements)


@pytest.mark.parametrize("bad_verdict", ["", "fail", "request_changes", "unverified"])
def test_delivery_gate_any_nonpassing_positional_verdict_fails_closed(bad_verdict):
    from oh_bros.routing.ratchet import check_delivery_gate

    gate = check_delivery_gate(
        risk_effective_final=RiskLevel.HIGH,
        delivered_review_families=["red", "blue"],
        primary_author_families=[],
        review_verdicts=["pass", bad_verdict],
    )
    assert not gate.allowed


def test_delivery_gate_count_mismatch_fails_closed():
    from oh_bros.routing.ratchet import check_delivery_gate

    gate = check_delivery_gate(
        risk_effective_final=RiskLevel.HIGH,
        delivered_review_families=["red", "blue"],
        primary_author_families=[],
        review_verdicts=["pass"],
    )
    assert not gate.allowed
    assert any("count does not match" in item for item in gate.missing_requirements)


# ── R2 Finding 2: A2 re.subn + A1/A3 across hunk boundaries ──────────────────


def test_a2_re_subn_is_a_concurrency_regex_change():
    outcome = ratchet(diff("text = value", "text = re.subn('a+', 'b', value)"))
    assert outcome.risk_after == RiskLevel.HIGH and "A2" in triggers(outcome)


def test_a1_hunk_header_public_signature_parameter_change():
    patch = _hunk_patch(
        "def public_fn(",
        "     first,\n     second,\n-    third,\n+    third_changed,\n ):\n     return first\n",
    )
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A1" in triggers(outcome)


def test_a1_hunk_header_body_only_change_is_not_a_signature_change():
    patch = _hunk_patch(
        "def public_fn(",
        "     first,\n     second,\n-    return first\n+    return first + 1\n",
    )
    outcome = ratchet(patch)
    assert "A1" not in triggers(outcome)


def test_a1_ast_signature_beyond_hunk_context(tmp_path):
    old = "def public_fn(\n    a,\n    b,\n    c,\n    d,\n    e=1,\n):\n    return a\n"
    new = old.replace("e=1", "e=2")
    put(tmp_path, SOURCE, new)
    # The diff hunk starts at the third parameter: the `def` opening line is >3 lines above it.
    outcome = ratchet(diff(old, new), project_root=tmp_path)
    assert outcome.risk_after == RiskLevel.HIGH and "A1" in triggers(outcome)


def test_a3_ast_subprocess_argument_beyond_hunk_context(tmp_path):
    old = (
        "def run(cmd):\n"
        "    proc = subprocess.run(\n"
        "        [cmd],\n"
        "        check=True,\n"
        "        capture_output=True,\n"
        "        text=True,\n"
        "        timeout=5,\n"
        "    )\n"
        "    return proc\n"
    )
    new = old.replace("timeout=5", "timeout=6")
    put(tmp_path, SOURCE, new)
    # The opening `subprocess.run(` line is outside the 3-line hunk context.
    outcome = ratchet(diff(old, new), project_root=tmp_path)
    assert outcome.risk_after == RiskLevel.HIGH and "A3" in triggers(outcome)


# ── R2 Finding 2b: A5 on headerless unified diffs ────────────────────────────


def test_a5_standard_unified_diff_without_diff_git_header():
    old = "def test_sum():\n    assert total() == 2\n"
    new = "def test_sum():\n    pass\n"
    lines = unified_diff(old.splitlines(), new.splitlines(), "a/tests/test_sum.py", "b/tests/test_sum.py", lineterm="")
    patch = "\n".join(lines) + "\n"  # deliberately no `diff --git` line
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A5" in triggers(outcome)


def test_a5_single_file_hunk_uses_changed_files_fallback():
    patch = "@@ -1,2 +1,2 @@\n def test_sum():\n-    assert total() == 2\n+    pass\n"
    outcome = ratchet(patch, changed_files=["tests/test_sum.py"])
    assert outcome.risk_after == RiskLevel.HIGH and "A5" in triggers(outcome)


# ── R2 Finding 3: S1 bracket-glob migrations normalization ───────────────────


def test_s1_unwraps_bracket_glob_before_migrations_directory_check():
    from oh_bros.routing.triage import triage_task_brief

    result = triage_task_brief(brief(access="write", write_scope=["src/[m]igrations/001.py"]))
    assert result.risk_static == RiskLevel.HIGH
    assert any(signal.signal_id == "S1" for signal in result.signals)


# ── R2 Finding 4: R-IQ tier/effort floor across all deliverable risks ────────


def test_r_iq_rejects_non_native_deliverable_option_with_sub_high_max_effort(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-flagship", ModelTier.FLAGSHIP, efforts=("medium",))])
    refused = router.route(brief(role="design", risk="medium"), [agent])
    assert refused.selected_agent is None
    assert any("min_effort" in reason for reason in refused.filtered_out.values())


def test_r_iq_override_reason_allows_explicitly_reduced_effort(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-flagship", ModelTier.FLAGSHIP, efforts=("medium",))])
    decision = router.route(
        brief(role="design", risk="medium", override_reason="operator accepted reduced reasoning"),
        [agent],
    )
    assert decision.selected_agent is not None and decision.selected_effort == "medium"


def test_r_iq_explicit_per_role_effort_floor_is_honoured(paths):
    from oh_bros.paths import save_yaml_file
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    save_yaml_file(
        paths.config_dir / "preferences.yaml",
        {"routing": {"per_role": {"design": {"min_effort": "medium"}}}},
    )
    agent = _agent(options=[_opt("solo-flagship", ModelTier.FLAGSHIP, efforts=("medium",))])
    decision = router.route(brief(role="design", risk="medium"), [agent])
    assert decision.selected_agent is not None and decision.selected_effort == "medium"


def test_r_iq_never_downgrades_while_a_viable_flagship_exists(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[
        _opt("flagship-medium", ModelTier.FLAGSHIP, efforts=("medium",)),
        _opt("workhorse-high", ModelTier.WORKHORSE, efforts=("high",)),
    ])
    # The flagship exists but cannot meet `>= high`; the workhorse must not silently replace it.
    refused = router.route(brief(role="design", risk="medium"), [agent])
    assert refused.selected_agent is None

    capable = _agent(options=[
        _opt("flagship-high", ModelTier.FLAGSHIP, efforts=("high",)),
        _opt("workhorse-high", ModelTier.WORKHORSE, efforts=("high",)),
    ])
    decision = router.route(brief(role="design", risk="medium"), [capable])
    assert decision.selected_agent is not None and decision.selected_tier == ModelTier.FLAGSHIP.value


def test_harness_rejection_is_recorded_before_tier_filtering(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    probe = ModeProbeResult(mode="write", passed=True, llm_passed=True, shell_passed=False)
    agent = _agent("shell-agent", options=[_opt("solo-flagship", ModelTier.FLAGSHIP)]).model_copy(
        update={"mode_probes": {"write": probe}}
    )
    decision = router.route(
        brief(role="implement", risk="low", access="write", requires_shell=True, agent="shell-agent"),
        [agent],
    )
    assert decision.selected_agent is None
    assert any("shell" in reason.lower() for reason in decision.filtered_out.values())


# ── R2 Finding 5: isolation secret names + descriptor-bound snapshot reads ───


def test_secret_filename_covers_env_suffix_and_separator_variants():
    from oh_bros.workspace.isolation import is_secret_filename

    for name in (".env", ".ENV", ".envrc", ".env.prod", ".env-prod", ".env_local", ".env.d"):
        assert is_secret_filename(name), name
    assert not is_secret_filename("values.py")


def test_visible_and_context_walk_reject_dot_env_prod(tmp_path):
    from oh_bros.quality import blind_review as blind

    assert not blind._visible(".env-prod/settings.py", None)
    root = tmp_path / "root"
    put(root, ".env-prod/settings.py", "TOKEN = 'hidden'\n")
    put(root, "pkg/amount.py", "def amount(n):\n    return n\n")
    safe = blind._safe_walk_context_files(root, root.resolve())
    assert "pkg/amount.py" in safe
    assert all(".env-prod" not in rel for rel in safe)


def test_snapshot_hashes_use_descriptor_bound_reads(tmp_path, monkeypatch):
    import hashlib

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    source_path = root / SOURCE
    source_path.parent.mkdir(parents=True, exist_ok=True)
    source_path.write_bytes(b"amount = 1\n")

    def forbidden_read_bytes(self):
        raise AssertionError("snapshot_directory_hashes must not use Path.read_bytes")

    monkeypatch.setattr(Path, "read_bytes", forbidden_read_bytes)
    hashes = isolation.snapshot_directory_hashes(root)
    assert hashes[SOURCE] == hashlib.sha256(b"amount = 1\n").hexdigest()


# ── R2 Finding 5c: dict/JSON secret scrubbing + SHA-256 Git refs ─────────────


@pytest.mark.parametrize("literal", [
    '{"password": "fixture-value-1234"}',
    "{'password': 'fixture-value-1234'}",
    '{"api_key": "fixture-value-1234"}',
    '{"secret": "fixture-value-1234"}',
    '{"token": "fixture-value-1234"}',
    '{"private_key": "fixture-value-1234"}',
])
def test_sanitize_text_redacts_dict_json_secret_values(literal):
    from oh_bros.quality import blind_review as blind

    rendered = blind._sanitize_text(f"payload = {literal}")
    assert "fixture-value-1234" not in rendered
    assert '"[REDACTED_SECRET]"' in rendered or "'[REDACTED_SECRET]'" in rendered


def test_git_state_ref_accepts_sha256_commit_lengths():
    from types import SimpleNamespace

    from oh_bros.quality import blind_review as blind

    sha256 = "a" * 64
    assert blind._GIT_STATE_RE.fullmatch(sha256)
    assert blind._GIT_STATE_RE.fullmatch("a" * 40)
    assert blind._GIT_STATE_RE.fullmatch("a" * 7)
    assert not blind._GIT_STATE_RE.fullmatch("a" * 6)
    assert not blind._GIT_STATE_RE.fullmatch("a" * 65)

    original = blind._run_git
    try:
        blind._run_git = lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout=f"{sha256}\n")
        assert blind._resolve_git_state_ref(Path("."), sha256) == sha256
    finally:
        blind._run_git = original


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-3 Part A regressions (t-dda48a8946): findings 1-7 + path spaces.
# ═══════════════════════════════════════════════════════════════════════════════


# ── R3 Finding 1: deliverable flagship floor never degrades without a flagship ─


@pytest.mark.parametrize("role", ["design", "implement", "verify_review"])
def test_r3_deliverable_flagship_floor_fails_closed_without_a_viable_flagship(paths, role):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-workhorse", ModelTier.WORKHORSE, efforts=("high",))])
    decision = router.route(brief(role=role, risk="medium"), [agent])
    assert decision.selected_agent is None
    assert "flagship" in (decision.degraded_reason or "")


# ── R3 Finding 2: explicit `min_effort: high` still rejects sub-high maxima ──


def test_r3_explicit_high_policy_effort_floor_rejects_medium_max_deliverable(paths):
    from oh_bros.paths import save_yaml_file
    from oh_bros.routing.router import Router

    save_yaml_file(
        paths.config_dir / "preferences.yaml",
        {"routing": {"min_effort": "high"}},
    )
    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-flagship", ModelTier.FLAGSHIP, efforts=("medium",))])
    decision = router.route(brief(role="design", risk="medium"), [agent])
    assert decision.selected_agent is None
    assert any("min_effort" in reason for reason in decision.filtered_out.values())


# ── R3 Finding 3: dict/JSON secret quoting is per-quote, not cross-quote ─────


@pytest.mark.parametrize("literal", [
    '{"password": "fixture\'s-value"}',
    "{'api_key': 'fixture\"s-value'}",
])
def test_r3_dict_secret_quoting_does_not_block_redaction(literal):
    from oh_bros.quality import blind_review as blind

    rendered = blind._sanitize_text(f"payload = {literal}")
    assert "fixture's-value" not in rendered and 'fixture"s-value' not in rendered
    assert "[REDACTED_SECRET]" in rendered


# ── R3 Finding 4: POSIX snapshot reads are bound to the open root descriptor ─


@pytest.mark.skipif(sys.platform == "win32", reason="dir_fd/O_NOFOLLOW are POSIX semantics")
def test_r3_snapshot_walk_is_fd_bound_and_survives_root_rename(tmp_path, monkeypatch):
    import hashlib

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    moved = tmp_path / "moved"
    put(root, "pkg/sub/amount.py", "inside = 1\n")
    put(root, "top.txt", "top = 1\n")
    put(root, "pkg/__pycache__/cached.pyc", "bytecode\n")
    original_listdir = isolation.os.listdir
    renamed = False

    def listdir_then_rename(directory):
        nonlocal renamed
        names = original_listdir(directory)
        if not renamed:
            renamed = True
            # Rename the real root after `root_fd` is open, then put a hostile replacement tree at
            # the old path.  A path-based walk drops or redirects; the open descriptor must not.
            isolation.os.rename(root, moved)
            put(tmp_path / "root", "pkg/sub/amount.py", "outside = 1\n")
        return names

    monkeypatch.setattr(isolation.os, "listdir", listdir_then_rename)
    hashes = isolation.snapshot_directory_hashes(root)
    assert renamed
    assert hashes["pkg/sub/amount.py"] == hashlib.sha256(b"inside = 1\n").hexdigest()
    assert hashes["top.txt"] == hashlib.sha256(b"top = 1\n").hexdigest()
    assert "pkg/__pycache__/cached.pyc" not in hashes
    assert hashlib.sha256(b"outside = 1\n").hexdigest() not in hashes.values()


# ── R3 Finding 5: `diff --git` paths with spaces are never tokenized ─────────


def test_r3_diff_git_path_with_spaces_resolves_without_tokenizing():
    from oh_bros.routing.ratchet import _parse_diff

    path = "tests/test invoice.py"
    patch = diff(
        "def test_invoice():\n    assert total() == 2\n",
        "def test_invoice():\n    pass\n",
        path,
    )
    parsed = _parse_diff(patch)
    assert parsed.files == [path]
    assert {file for file, _text, _line in parsed.added + parsed.removed} == {path}
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A5" in triggers(outcome)


# ── R3 Finding 6: hunk line counts stop `---`/`+++` body lines looking like headers ─


def test_r3_hunk_body_lines_looking_like_file_headers_stay_in_hunk():
    from oh_bros.routing.ratchet import _parse_diff

    old = "note = 1\n-- legacy note\nreturn 1\n"
    new = "note = 1\n++ added note\nreturn 1\n"
    parsed = _parse_diff(diff(old, new))
    assert [text for _file, text, _line in parsed.removed] == ["-- legacy note"]
    assert [text for _file, text, _line in parsed.added] == ["++ added note"]
    assert parsed.files == [SOURCE]


# ── R3 Finding 7a: standalone `*,` / `/,` separators are signature edits ─────


@pytest.mark.parametrize("separator", ["*,", "/,"])
def test_r3_standalone_signature_separator_removal_triggers_a1(separator):
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -2,3 +2,2 @@ def public_fn(\n"
        "     first,\n"
        f"-    {separator}\n"
        "     second,\n"
    )
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A1" in triggers(outcome)


# ── R3 Finding 7b: subprocess exec kwargs escalate beyond the hunk/no project root ─


@pytest.mark.parametrize(
    "kwarg", ["cwd", "executable", "shell", "preexec_fn", "creationflags", "startupinfo"],
)
def test_r3_subprocess_exec_kwarg_edit_beyond_hunk_triggers_a3(kwarg):
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -4,3 +4,3 @@\n"
        "         check=True,\n"
        f"-        {kwarg}=old_value,\n"
        f"+        {kwarg}=new_value,\n"
        "         capture_output=True,\n"
    )
    # The opening `subprocess.run(` line is outside the hunk and project_root is None.
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A3" in triggers(outcome)


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-4 Part A regressions (t-6b8eee7fe3): findings 1-6.
# ═══════════════════════════════════════════════════════════════════════════════


def _configure(paths, **routing):
    from oh_bros.paths import save_yaml_file

    save_yaml_file(paths.config_dir / "preferences.yaml", {"routing": routing})


# ── R4 Finding 1: `on_tier_floor_unmet=fallback` never waives the R-IQ tier floor ─


@pytest.mark.parametrize("role", ["design", "implement", "verify_review"])
@pytest.mark.parametrize("risk", ["low", "medium", "high"])
def test_r4_unpinned_deliverable_fallback_fails_closed(paths, role, risk):
    from oh_bros.routing.router import Router

    _configure(paths, preset="flagship", on_tier_floor_unmet="fallback")
    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-workhorse", ModelTier.WORKHORSE, efforts=("high",))])
    decision = router.route(brief(role=role, risk=risk), [agent])
    assert decision.selected_agent is None


def test_r4_explore_fallback_and_pinned_fallback_still_work(paths):
    from oh_bros.routing.router import Router

    _configure(paths, preset="flagship", on_tier_floor_unmet="fallback")
    router = Router(ledger_for(paths), paths=paths)
    agent = _agent("codex", options=[_opt("solo-workhorse", ModelTier.WORKHORSE, efforts=("high",))])

    explore = router.route(brief(role="explore", risk="medium"), [agent])
    assert explore.selected_agent is not None and explore.selected_tier == ModelTier.WORKHORSE.value

    pinned = router.route(brief(role="implement", risk="medium", agent="codex"), [agent])
    assert pinned.selected_agent is not None and pinned.selected_tier == ModelTier.WORKHORSE.value

    explicit = router.route(
        brief(role="implement", risk="medium", allow_tier_downgrade=True), [agent],
    )
    assert explicit.selected_agent is not None and explicit.selected_tier == ModelTier.WORKHORSE.value


# ── R4 Finding 2: explicit global min_effort=high outranks a lower effort ladder ─


def test_r4_global_min_effort_high_outranks_sub_high_ladder(paths):
    from oh_bros.routing.router import Router

    _configure(paths, min_effort="high", effort_ladder={"design": {"medium": "medium"}})
    router = Router(ledger_for(paths), paths=paths)
    agent = _agent(options=[_opt("solo-flagship", ModelTier.FLAGSHIP, efforts=("medium",))])
    decision = router.route(brief(role="design", risk="medium"), [agent])
    assert decision.selected_agent is None
    assert any("min_effort" in reason for reason in decision.filtered_out.values())


# ── R4 Finding 3: native exemption never hides an explicit sub-high declared maximum ─


def test_r4_native_flagship_with_explicit_medium_max_effort_is_rejected(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    native = _agent(
        "native:self",
        options=[_opt("native-flagship", ModelTier.FLAGSHIP, efforts=("medium",))],
        executor=ExecutorKind.NATIVE,
    )
    decision = router.route(brief(role="implement", access="write", risk="medium"), [native])
    assert decision.selected_agent is None
    assert any("min_effort" in reason for reason in decision.filtered_out.values())


def test_r4_native_default_efforts_still_pass_the_effort_floor(paths):
    from oh_bros.routing.router import Router

    router = Router(ledger_for(paths), paths=paths)
    native = _agent(
        "native:self",
        options=[_opt("native-flagship", ModelTier.FLAGSHIP, efforts=("default",))],
        executor=ExecutorKind.NATIVE,
    )
    decision = router.route(brief(role="implement", access="write", risk="medium"), [native])
    assert decision.selected_agent is not None and decision.selected_effort == "default"


# ── R4 Finding 4: inline subprocess exec kwargs escalate; comments do not ─────


@pytest.mark.parametrize(
    "kwarg", ["cwd", "executable", "shell", "preexec_fn", "creationflags", "startupinfo"],
)
def test_r4_inline_subprocess_exec_kwarg_triggers_a3_without_project_root(kwarg):
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -4,3 +4,3 @@\n"
        "         text=True,\n"
        f"-        check=True, {kwarg}=old_value,\n"
        f"+        check=True, {kwarg}=new_value,\n"
        "         capture_output=True,\n"
    )
    # The opening `subprocess.run(` line and the project root are both unavailable.
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A3" in triggers(outcome)


def test_r4_subprocess_exec_kwarg_in_comment_does_not_trigger_a3():
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -4,3 +4,3 @@\n"
        "         text=True,\n"
        "-        timeout=1,\n"
        "+        timeout=2,  # cwd=documented-only, shell=not-real\n"
        "         capture_output=True,\n"
    )
    outcome = ratchet(patch)
    assert "A3" not in triggers(outcome)


# ── R4 Finding 5: bare secret assignments handle the opposite embedded quote ──


@pytest.mark.parametrize(("literal", "secret"), [
    ('password = "fixture\'s-value"', "fixture's-value"),
    ("password = 'fixture\"s-value'", 'fixture"s-value'),
])
def test_r4_bare_secret_assignment_redacts_opposite_quote(literal, secret):
    from oh_bros.quality import blind_review as blind

    rendered = blind._sanitize_text(f"before\n{literal}\nafter")
    assert secret not in rendered
    assert "[REDACTED_SECRET]" in rendered


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-5 Part A regressions (t-15584c96d9): native research exemption,
# quoted `#` comments, descriptor-bound snapshot .git files and EMFILE.
# ═══════════════════════════════════════════════════════════════════════════════


def _native_workhorse(agent_id: str, *, efforts: tuple[str, ...] = ("high",)) -> AgentRecord:
    agent = _agent(
        agent_id,
        options=[_opt(f"{agent_id}-workhorse", ModelTier.WORKHORSE, efforts=efforts)],
        executor=ExecutorKind.NATIVE,
    )
    return agent.model_copy(update={"capabilities": ["code_read", "code_write", "ui_verify"]})


# ── R5 Finding 1: the native tier exemption never waives the R-IQ deliverable floor ─


def test_r5_unpinned_verify_review_native_research_workhorse_fails_closed(paths):
    from oh_bros.routing.router import Router

    _configure(paths)  # default native_policy="exempt_specialized"
    router = Router(ledger_for(paths), paths=paths)
    decision = router.route(
        brief(role="verify_review", risk="medium", allow_tier_downgrade=False),
        [_native_workhorse("native:research")],
    )
    assert decision.selected_agent is None
    assert any("below min_tier" in reason for reason in decision.filtered_out.values())


@pytest.mark.parametrize(("role", "agent_id"), [("verify_ui", "native:browser"), ("explore", "native:research")])
def test_r5_native_specialized_exemption_kept_for_non_deliverable_roles(paths, role, agent_id):
    from oh_bros.routing.router import Router

    _configure(paths)
    router = Router(ledger_for(paths), paths=paths)
    decision = router.route(
        brief(role=role, risk="medium", allow_tier_downgrade=False), [_native_workhorse(agent_id)],
    )
    assert decision.selected_agent is not None
    assert decision.selected_tier == ModelTier.WORKHORSE.value


def test_r5_native_self_workhorse_keeps_exempt_all_exemption(paths):
    from oh_bros.routing.router import Router

    _configure(paths, native_policy="exempt_all")
    router = Router(ledger_for(paths), paths=paths)
    decision = router.route(brief(role="implement", access="write", risk="medium"), [_native_workhorse("native:self")])
    assert decision.selected_agent is not None
    assert decision.selected_tier == ModelTier.WORKHORSE.value


def test_r5_explicit_native_research_pin_keeps_workhorse_exemption(paths):
    from oh_bros.routing.router import Router

    _configure(paths)
    router = Router(ledger_for(paths), paths=paths)
    decision = router.route(
        brief(role="implement", risk="medium", agent="native:research"),
        [_native_workhorse("native:research")],
    )
    assert decision.selected_agent is not None
    assert decision.selected_tier == ModelTier.WORKHORSE.value


# ── R5 Finding 2: `#` inside a quoted literal does not start a comment ────────


def test_r5_quoted_hash_does_not_hide_following_exec_kwarg():
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -4,3 +4,3 @@\n"
        "         text=True,\n"
        "-        timeout=1,\n"
        '+        input=b"#", cwd=new_dir,\n'
        "         capture_output=True,\n"
    )
    outcome = ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A3" in triggers(outcome)


@pytest.mark.parametrize("added", ["        # cwd=new_dir", "        x = 1  # cwd=new_dir"])
def test_r5_hash_comment_still_does_not_trigger_a3(added):
    patch = (
        f"diff --git a/{SOURCE} b/{SOURCE}\n"
        f"--- a/{SOURCE}\n+++ b/{SOURCE}\n"
        "@@ -4,3 +4,3 @@\n"
        "         text=True,\n"
        "-        timeout=1,\n"
        f"+{added}\n"
        "         capture_output=True,\n"
    )
    assert "A3" not in triggers(ratchet(patch))


def test_r5_strip_inline_comment_tracks_quotes_and_escapes():
    from oh_bros.routing.ratchet import _strip_inline_comment

    assert _strip_inline_comment('input=b"#", cwd=new_dir,') == 'input=b"#", cwd=new_dir,'
    assert _strip_inline_comment("input='#', cwd=new_dir,") == "input='#', cwd=new_dir,"
    assert _strip_inline_comment('escaped = "a\\"#b" # tail') == 'escaped = "a\\"#b" '
    assert _strip_inline_comment("x = 1  # cwd=new_dir") == "x = 1  "
    assert _strip_inline_comment("# cwd=new_dir") == ""


# ── R5 Findings 3+4: regular `.git` files are hashed; FD walk fails closed ────


def test_r5_regular_git_file_is_hashed_on_every_platform(tmp_path):
    import hashlib

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    git_file = root / "pkg" / ".git"
    git_file.parent.mkdir(parents=True, exist_ok=True)
    git_file.write_bytes(b"gitdir: elsewhere\n")
    amount = root / SOURCE
    amount.write_bytes(b"amount = 1\n")
    put(root, ".git/config", "ignored\n")
    hashes = isolation.snapshot_directory_hashes(root)
    assert hashes["pkg/.git"] == hashlib.sha256(b"gitdir: elsewhere\n").hexdigest()
    assert hashes[SOURCE] == hashlib.sha256(b"amount = 1\n").hexdigest()
    # Directory pruning still skips a real `.git` directory at any depth.
    assert ".git/config" not in hashes


@pytest.mark.skipif(sys.platform == "win32", reason="dir_fd/O_NOFOLLOW are POSIX semantics")
def test_r5_snapshot_listdir_emfile_fails_closed(tmp_path, monkeypatch):
    import errno

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    put(root, SOURCE, "amount = 1\n")

    def exhausted(_fd):
        raise OSError(errno.EMFILE, "too many open files")

    monkeypatch.setattr(isolation.os, "listdir", exhausted)
    with pytest.raises(OSError) as excinfo:
        isolation.snapshot_directory_hashes(root)
    assert excinfo.value.errno == errno.EMFILE


@pytest.mark.skipif(sys.platform == "win32", reason="dir_fd/O_NOFOLLOW are POSIX semantics")
def test_r5_snapshot_file_open_emfile_fails_closed(tmp_path, monkeypatch):
    import errno

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    put(root, SOURCE, "amount = 1\n")
    original_open = isolation.os.open
    directory_flag = getattr(isolation.os, "O_DIRECTORY", 0)

    def exhausted_regular_file_open(path, flags, *args, **kwargs):
        if not flags & directory_flag:
            raise OSError(errno.EMFILE, "too many open files")
        return original_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(isolation.os, "open", exhausted_regular_file_open)
    with pytest.raises(OSError) as excinfo:
        isolation.snapshot_directory_hashes(root)
    assert excinfo.value.errno == errno.EMFILE


@pytest.mark.skipif(sys.platform == "win32", reason="dir_fd/O_NOFOLLOW are POSIX semantics")
def test_r5_deep_snapshot_walk_is_iterative_and_fd_bound(tmp_path):
    import hashlib
    import inspect

    from oh_bros.workspace import isolation

    root = tmp_path / "deep"
    root.mkdir()
    frame_depth = len(inspect.stack())
    depth = frame_depth + 120
    current = root
    for _ in range(depth):
        current = current / "d"
        current.mkdir()
    (current / "leaf.txt").write_text("leaf\n", encoding="utf-8")

    original_limit = sys.getrecursionlimit()
    try:
        # Far below the tree depth: the old recursive walk would raise RecursionError here.
        sys.setrecursionlimit(frame_depth + 60)
        hashes = isolation.snapshot_directory_hashes(root)
    finally:
        sys.setrecursionlimit(original_limit)
    rel = "/".join(["d"] * depth + ["leaf.txt"])
    assert hashes[rel] == hashlib.sha256(b"leaf\n").hexdigest()


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-6 Part A regressions (t-8d43e69af1): `a/`/`b/` repository paths in
# `diff --git`, LF-only hunk splitting for control characters, lstat EMFILE.
# ═══════════════════════════════════════════════════════════════════════════════


def test_r6_diff_git_repo_path_starting_with_a_or_b_never_double_strips(tmp_path):
    from oh_bros.routing.ratchet import _parse_diff
    from oh_bros.runner import _synthesize_reverted_untracked_diffs

    for repo_path in ("a/extra.py", "b/extra.py"):
        patch = (
            f"diff --git a/{repo_path} b/{repo_path}\n"
            f"--- a/{repo_path}\n"
            f"+++ b/{repo_path}\n"
            "@@ -1 +1 @@\n"
            "-x = 1\n"
            "+x = 2\n"
        )
        # `diff --git a/a/extra.py b/a/extra.py` names the real repository path `a/extra.py`;
        # stripping `a/` twice would fabricate a bogus `extra.py` file entry.
        assert _parse_diff(patch).files == [repo_path]
        # `extra.py` has no backup, so the synthesizer must fail closed: ("", True).  If the bogus
        # `extra.py` (or `a/extra.py`/`b/extra.py`) were registered, this would be ("", False).
        assert _synthesize_reverted_untracked_diffs(
            tmp_path / "attempt", ["extra.py"], existing_diff_text=patch,
        ) == ("", True)


def test_r6_form_feed_in_hunk_never_breaks_hunk_counting(tmp_path):
    from oh_bros.routing.ratchet import _parse_diff
    from oh_bros.runner import _synthesize_reverted_untracked_diffs

    patch = (
        "diff --git a/pkg/amount.py b/pkg/amount.py\n"
        "--- a/pkg/amount.py\n"
        "+++ b/pkg/amount.py\n"
        "@@ -1,2 +1,3 @@\n"
        " x = 1\n"
        '+x = "a\x0cb"\n'
        "+++ b/extra.py\n"
    )
    parsed = _parse_diff(patch)
    # A form-feed inside the added line must not split it into two hunk lines; otherwise the hunk
    # is exhausted early and the `+++ b/extra.py` body line is misread as a file header.
    assert parsed.files == ["pkg/amount.py"]
    assert [text for _path, text, _line in parsed.added] == ['x = "a\x0cb"', "++ b/extra.py"]
    assert _synthesize_reverted_untracked_diffs(
        tmp_path / "attempt", ["extra.py"], existing_diff_text=patch,
    ) == ("", True)


@pytest.mark.skipif(sys.platform == "win32", reason="dir_fd/O_NOFOLLOW are POSIX semantics")
def test_r6_snapshot_lstat_emfile_fails_closed(tmp_path, monkeypatch):
    import errno

    from oh_bros.workspace import isolation

    root = tmp_path / "root"
    put(root, SOURCE, "amount = 1\n")
    original_lstat = isolation.os.lstat

    def exhausted_dir_fd_lstat(path, *args, **kwargs):
        if kwargs.get("dir_fd") is not None:
            raise OSError(errno.EMFILE, "too many open files")
        return original_lstat(path, *args, **kwargs)

    monkeypatch.setattr(isolation.os, "lstat", exhausted_dir_fd_lstat)
    # `lstat` descriptor exhaustion must fail closed instead of silently dropping the entry/subtree.
    with pytest.raises(OSError) as excinfo:
        isolation.snapshot_directory_hashes(root)
    assert excinfo.value.errno == errno.EMFILE


# ═══════════════════════════════════════════════════════════════════════════════
# Codex Round-7 regressions (t-6b6d1ad2c7): trailing-space POSIX filenames and
# bare-`\r` bytes inside Git diff bodies must never be whitespace-collapsed or
# universal-newline translated (both would fabricate an `extra.py` file entry).
# ═══════════════════════════════════════════════════════════════════════════════


def test_r7_trailing_space_filename_never_collapses_onto_unspaced_name(tmp_path):
    from oh_bros.routing.ratchet import _parse_diff
    from oh_bros.runner import _synthesize_reverted_untracked_diffs

    patch = (
        "diff --git a/extra.py  b/extra.py \n"
        "--- a/extra.py \n"
        "+++ b/extra.py \n"
        "@@ -1 +1 @@\n"
        "-x = 1\n"
        "+x = 2\n"
    )
    # A POSIX filename may end with a space; stripping it would collapse `extra.py ` onto the
    # unrelated `extra.py` and make the synthesizer believe the reverted path is already covered.
    assert _parse_diff(patch).files == ["extra.py "]
    assert _synthesize_reverted_untracked_diffs(
        tmp_path / "attempt", ["extra.py"], existing_diff_text=patch,
    ) == ("", True)


@pytest.mark.skipif(not HAS_GIT, reason="git is required")
def test_r7_embedded_cr_in_git_diff_never_splits_hunk_lines(tmp_path):
    from oh_bros.routing.ratchet import _parse_diff
    from oh_bros.runner import _synthesize_reverted_untracked_diffs
    from oh_bros.workspace import isolation

    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init")
    source = repo / SOURCE
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_bytes(b"amount = 1\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "base")
    # The embedded bare `\r` is body data, and the second added line is a `+++ b/extra.py`
    # lookalike; universal-newline translation would split the first line and register extra.py.
    source.write_bytes(b'x = "a\r+b"\n++ b/extra.py\n')

    res = isolation._run_git(repo, ["diff", "--no-renames", "HEAD"])
    assert res.returncode == 0
    assert 'x = "a\r+b"' in res.stdout
    assert 'x = "a\n+b"' not in res.stdout
    assert _parse_diff(res.stdout).files == [SOURCE]
    assert _synthesize_reverted_untracked_diffs(
        tmp_path / "attempt", ["extra.py"], existing_diff_text=res.stdout,
    ) == ("", True)


def test_r8_snapshot_diff_cr_lines_preserve_lf_boundaries_for_a5(tmp_path):
    from oh_bros.native_verify import _snapshot_diff

    base = tmp_path / "base"
    work = tmp_path / "work"
    rel = "tests/test_values.py"
    (base / rel).parent.mkdir(parents=True, exist_ok=True)
    (work / rel).parent.mkdir(parents=True, exist_ok=True)
    (base / rel).write_bytes(b"assert first\rassert second\n")
    (work / rel).write_bytes(b"assert third\n")

    raw_patch = _snapshot_diff(base, work, [rel]).decode("utf-8", errors="replace")
    outcome = ratchet(raw_patch)
    assert outcome.risk_after == RiskLevel.HIGH and "A5" in triggers(outcome)


