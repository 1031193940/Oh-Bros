"""P0-1 spec: A7 suppression ratchet, A8 gate-loosening ratchet, and their OWD/wiring.

A7 is deliberately per-(file, suppression_kind, rule_key): a repo-wide `added - removed` net
would let a suppression deleted in one file mask an identical one added in another file.  A8 is a
hard One-Way-Door at EVERY risk level: a relaxed CI/verification gate is never silently accepted.
"""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest

import test_v05_phase2_risk_review_spec as phase2
from oh_bros.contracts import AccessMode, ObservedReport, RiskLevel, TaskBrief, TaskState
from oh_bros.routing.ratchet import evaluate_diff_ast_ratchet
from oh_bros.runtime import detect_one_way_door

repo = phase2.repo
db = phase2.db

ALL_RISKS = [RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL]


def _diff(old: str, new: str, path: str = "pkg/mod.py") -> str:
    """Unified git diff for one file (empty `old` means a brand-new file)."""
    import difflib

    lines = difflib.unified_diff(
        old.splitlines(), new.splitlines(), f"a/{path}", f"b/{path}", lineterm=""
    )
    return f"diff --git a/{path} b/{path}\n" + "\n".join(lines) + "\n"


def _ratchet(
    patch: str,
    *,
    risk: RiskLevel = RiskLevel.LOW,
    project_root: Path | None = None,
    changed_files: list[str] | None = None,
) -> Any:
    return evaluate_diff_ast_ratchet(
        current_risk=risk,
        diff_text=patch,
        project_root=project_root,
        changed_files=changed_files,
    )


def _obs(**fields: Any) -> ObservedReport:
    return ObservedReport(agent_id="codex", family="openai", cwd=".", exit_code=0, duration_s=1, **fields)


def _write(root: Path, rel: str, body: str) -> Path:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _kinds(outcome: Any) -> set[str]:
    return {str(signal.get("kind")) for signal in outcome.gate_erosion_signals}


# ── A7: Python full-file tokenization ────────────────────────────────────────────────────────


def test_a7_python_coded_and_blanket_suppressions_floor_and_signal_shape(tmp_path):
    _write(tmp_path, "pkg/mod.py", "a = 1  # noqa: E501\nb = 2  # type: ignore[arg-type]\nc = 3  # type: ignore\n")
    patch = _diff(
        "a = 1\nb = 2\nc = 3",
        "a = 1  # noqa: E501\nb = 2  # type: ignore[arg-type]\nc = 3  # type: ignore",
    )
    outcome = _ratchet(patch, project_root=tmp_path, changed_files=["pkg/mod.py"])

    # One blanket `# type: ignore` at the end lifts the whole file to HIGH.
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A7" in outcome.matched_triggers
    assert len(outcome.gate_erosion_signals) == 3
    by_line = {signal["line"]: signal for signal in outcome.gate_erosion_signals}
    assert by_line[1]["kind"] == "noqa" and by_line[1]["blanket"] is False
    assert by_line[2]["kind"] == "type_ignore" and by_line[2]["blanket"] is False
    assert by_line[3]["kind"] == "type_ignore" and by_line[3]["blanket"] is True
    for signal in outcome.gate_erosion_signals:
        assert signal["trigger_id"] == "A7"
        assert signal["file"] == "pkg/mod.py"
        assert signal["broadened"] is False
        assert len(signal["text"]) <= 120


def test_a7_coded_only_suppression_floor_is_medium(tmp_path):
    _write(tmp_path, "pkg/mod.py", "a = 1  # type: ignore[arg-type]\n")
    outcome = _ratchet(_diff("a = 1", "a = 1  # type: ignore[arg-type]"), project_root=tmp_path)
    assert outcome.risk_after == RiskLevel.MEDIUM
    assert "A7" in outcome.matched_triggers
    assert outcome.gate_erosion_signals[0]["blanket"] is False


def test_a7_python_full_file_tokenize_ignores_docstring_and_string_literals(tmp_path):
    body = (
        '"""Module docs.\n'
        "# type: ignore\n"
        "# noqa\n"
        '"""\n'
        'marker = "# type: ignore"\n'
        "value = 1\n"
    )
    _write(tmp_path, "pkg/mod.py", body)
    patch = _diff("value = 1", body, "pkg/mod.py")
    outcome = _ratchet(patch, project_root=tmp_path, changed_files=["pkg/mod.py"])
    assert "A7" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []
    assert outcome.risk_after == RiskLevel.LOW


def test_a7_python_tokenize_falls_back_when_file_absent(tmp_path):
    # No post-image file at project_root -> safe per-line comment scan, never a crash.
    outcome = _ratchet(
        _diff("value = 1", "value = 1  # noqa", "pkg/missing.py"),
        project_root=tmp_path,
    )
    assert "A7" in outcome.matched_triggers
    assert _kinds(outcome) == {"noqa"}


def test_a7_python_multiline_string_with_bracket_is_not_tokenized_as_hunk(tmp_path):
    body = 'text = """\nline [ one\n# type: ignore\n"""\nvalue = 1  # noqa: E501\n'
    _write(tmp_path, "pkg/mod.py", body)
    outcome = _ratchet(_diff("value = 1", body), project_root=tmp_path)
    kinds = _kinds(outcome)
    assert "noqa" in kinds
    assert "type_ignore" not in kinds


def test_a7_interleaved_added_triple_quote_never_cancels_added_noqa():
    """A POST-image `+ \"\"\"` must never advance the PRE-image triple-quote lexer state.

    Diff-only path (`project_root=None`): the pre-image docstring opens at the first `- \"\"\"`,
    so `- doc # noqa` is docstring text, NOT a removed suppression.  If the interleaved `+ \"\"\"`
    closes the pre-image state, that fake removal cancels the genuine `+ x = 1  # noqa` and A7
    silently disappears.
    """
    patch = (
        "diff --git a/pkg/mod.py b/pkg/mod.py\n"
        "--- a/pkg/mod.py\n"
        "+++ b/pkg/mod.py\n"
        "@@ -1,4 +1,2 @@\n"
        '-"""\n'
        "-doc line 1\n"
        '+"""\n'
        "-doc # noqa\n"
        '-"""\n'
        "+x = 1  # noqa\n"
    )
    outcome = _ratchet(patch)
    assert "A7" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH
    assert _kinds(outcome) == {"noqa"}
    assert [signal["line"] for signal in outcome.gate_erosion_signals] == [2]


def test_a7_markdown_and_docs_tree_never_trigger():
    md_patch = _diff("docs", "# noqa\n//nolint\ncontinue-on-error: true", "README.md")
    md_outcome = _ratchet(md_patch)
    assert "A7" not in md_outcome.matched_triggers and "A8" not in md_outcome.matched_triggers

    docs_py = _ratchet(_diff("value = 1", "value = 1  # type: ignore", "docs/example.py"))
    assert "A7" not in docs_py.matched_triggers


def test_a7_cross_file_delete_and_add_still_triggers_on_added_file():
    patch = _diff("v = 1  # noqa", "v = 1", "pkg/a.py") + _diff(
        "w = 1", "w = 1  # noqa", "pkg/b.py"
    )
    outcome = _ratchet(patch)
    assert "A7" in outcome.matched_triggers
    assert [signal["file"] for signal in outcome.gate_erosion_signals] == ["pkg/b.py"]


def test_a7_same_file_move_is_neutral():
    old = "anchor_a = 1  # noqa\n\nanchor_b = 2\nvalue = 1"
    new = "anchor_a = 1\n\nanchor_b = 2\nvalue = 1  # noqa"
    outcome = _ratchet(_diff(old, new), risk=RiskLevel.MEDIUM)
    assert "A7" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []
    assert outcome.risk_after == RiskLevel.MEDIUM
    assert outcome.events == []


def test_a7_broadening_coded_to_blanket_marks_broadened_and_high():
    patch = _diff("value = 1  # type: ignore[arg-type]", "value = 1  # type: ignore")
    outcome = _ratchet(patch)
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A7" in outcome.matched_triggers
    signal = outcome.gate_erosion_signals[0]
    assert signal["blanket"] is True and signal["broadened"] is True


@pytest.mark.parametrize(
    "path,old,new,kind,risk,blanket",
    [
        ("src/app.ts", "let a = 1;", "let a = 1; // @ts-ignore", "ts_ignore", RiskLevel.HIGH, True),
        ("src/app.ts", "let a = 1;", "let a = 1; // @ts-nocheck", "ts_nocheck", RiskLevel.HIGH, True),
        (
            "src/app.ts",
            "let a = 1;",
            "// @ts-expect-error\nlet a = 1;",
            "ts_expect_error",
            RiskLevel.MEDIUM,
            False,
        ),
        (
            "src/app.js",
            "let a = 1;",
            "let a = 1; // eslint-disable-next-line no-console",
            "eslint_disable_next_line",
            RiskLevel.MEDIUM,
            False,
        ),
        ("src/app.jsx", "let a = 1;", "// eslint-disable\nlet a = 1;", "eslint_disable", RiskLevel.HIGH, True),
        ("src/lib.rs", "let a = 1;", "#[allow(dead_code)]\nlet a = 1;", "rust_allow", RiskLevel.MEDIUM, False),
        (
            "src/lib.rs",
            "let a = 1;",
            "#[allow(clippy::all)]\nlet a = 1;",
            "rust_allow",
            RiskLevel.HIGH,
            True,
        ),
        ("cmd/main.go", "var a = 1", "var a = 1 //nolint:errcheck", "nolint", RiskLevel.MEDIUM, False),
        ("cmd/main.go", "var a = 1", "var a = 1 //nolint", "nolint", RiskLevel.HIGH, True),
    ],
)
def test_a7_non_python_comment_suppressions(path, old, new, kind, risk, blanket):
    outcome = _ratchet(_diff(old, new, path))
    assert "A7" in outcome.matched_triggers
    assert outcome.risk_after == risk
    signal = next(signal for signal in outcome.gate_erosion_signals if signal["kind"] == kind)
    assert signal["blanket"] is blanket


def test_a7_non_python_string_literals_never_trigger():
    ts_patch = _diff(
        "let a = 1;", 'let a = 1;\nconst marker = "// @ts-ignore";', "src/app.ts"
    )
    assert "A7" not in _ratchet(ts_patch).matched_triggers

    go_patch = _diff("var a = 1", 'var a = 1\nvar marker = "//nolint"', "cmd/main.go")
    assert "A7" not in _ratchet(go_patch).matched_triggers


def test_a7_records_at_most_25_signals_per_file_but_keeps_trigger(tmp_path):
    body = "".join(f"value_{index} = {index}  # noqa\n" for index in range(30))
    _write(tmp_path, "pkg/mod.py", body)
    outcome = _ratchet(_diff("", body, "pkg/mod.py"), project_root=tmp_path)
    assert "A7" in outcome.matched_triggers
    assert len(outcome.gate_erosion_signals) == 25
    assert all(signal["file"] == "pkg/mod.py" for signal in outcome.gate_erosion_signals)


# ── A7: HIGH/CRITICAL evidence is preserved without a risk-raising event ─────────────────────


@pytest.mark.parametrize("risk", [RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_a7_matched_triggers_and_signals_survive_at_high_or_critical(risk):
    patch = _diff("value = 1", "value = 1  # type: ignore")
    outcome = _ratchet(patch, risk=risk)
    assert outcome.risk_after == risk
    assert outcome.escalated is False
    assert outcome.events == []
    assert "A7" in outcome.matched_triggers
    assert outcome.gate_erosion_signals[0]["trigger_id"] == "A7"


@pytest.mark.parametrize("risk", [RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_a8_matched_triggers_and_signals_survive_at_high_or_critical(risk):
    patch = _diff(
        "run: make",
        "run: make || true",
        ".github/workflows/ci.yml",
    )
    outcome = _ratchet(patch, risk=risk)
    assert outcome.risk_after == risk
    assert outcome.escalated is False
    assert outcome.events == []
    assert "A8" in outcome.matched_triggers
    assert outcome.gate_erosion_signals[0]["trigger_id"] == "A8"


# ── A8: CI / verification gate loosening ────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "path,old,new,kind",
    [
        (
            ".github/workflows/ci.yml",
            "steps:\n  - run: make",
            "steps:\n  - run: make\n    continue-on-error: true",
            "continue_on_error",
        ),
        (
            ".github/workflows/ci.yml",
            "steps:\n  - run: make",
            "steps:\n  - run: make\n    Continue-On-Error: TRUE",
            "continue_on_error",
        ),
        (
            ".gitlab-ci.yml",
            "job:\n  script: make",
            "job:\n  script: make\n  allow_failure: true",
            "allow_failure",
        ),
        ("scripts/build.sh", "make", "make || true", "shell_soft_fail"),
        ("scripts/build.sh", "make", "make || :", "shell_soft_fail"),
        ("scripts/build.sh", "make", "make || exit 0", "shell_soft_fail"),
        ("scripts/release.sh", "git commit -m x", "git commit -m x --no-verify", "no_verify"),
    ],
)
def test_a8_soft_fail_and_no_verify_detection(path, old, new, kind):
    outcome = _ratchet(_diff(old, new, path))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert kind in _kinds(outcome)


def test_a8_continue_on_error_false_and_comments_are_negative_controls():
    false_patch = _diff(
        "steps:\n  - run: make",
        "steps:\n  - run: make\n    continue-on-error: false",
        ".github/workflows/ci.yml",
    )
    assert "A8" not in _ratchet(false_patch).matched_triggers

    comment_patch = _diff(
        "steps:\n  - run: make",
        "steps:\n  - run: make\n    # run: make || true\n    # git commit --no-verify",
        ".github/workflows/ci.yml",
    )
    assert "A8" not in _ratchet(comment_patch).matched_triggers


def test_a8_doc_files_never_trigger():
    patch = _diff(
        "notes",
        "continue-on-error: true\nallow_failure: true\nmake || true\n--no-verify",
        "docs/notes.md",
    )
    outcome = _ratchet(patch)
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


@pytest.mark.parametrize(
    "old,new,kind",
    [
        ("verification:\n  baseline_required: true", "verification:\n  baseline_required: false", "baseline_required_false"),
        ("verification:\n  require_checks: all", "verification:\n  require_checks: none", "require_checks_weakened"),
        ("verification:\n  require_checks: all", "verification:\n  require_checks: []", "require_checks_weakened"),
    ],
)
def test_a8_oh_bros_yaml_gate_weakening(old, new, kind):
    outcome = _ratchet(_diff(old, new, ".oh-bros.yaml"))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert kind in _kinds(outcome)


def test_a8_oh_bros_yaml_cmd_net_removal_and_move():
    removed = _diff(
        "verification:\n  checks:\n    - id: unit\n      cmd: pytest\n    - id: lint\n      cmd: ruff check",
        "verification:\n  checks:\n    - id: unit\n      cmd: pytest",
        ".oh-bros.yaml",
    )
    outcome = _ratchet(removed)
    assert "A8" in outcome.matched_triggers
    assert "cmd_removed" in _kinds(outcome)

    # A same-file move (one `cmd:` removed, one added) is neutral.
    moved = _diff(
        "checks:\n  - id: lint\n    cmd: ruff check\n  - id: unit\n    cmd: pytest",
        "checks:\n  - id: unit\n    cmd: pytest\n  - id: lint\n    cmd: ruff check",
        ".oh-bros.yaml",
    )
    assert "A8" not in _ratchet(moved).matched_triggers


# ── detect_one_way_door: A8 is a hard stop at every risk level ──────────────────────────────


A8_PATCH = _diff(
    "steps:\n  - run: make",
    "steps:\n  - run: make\n  - run: make || true",
    ".github/workflows/ci.yml",
)


@pytest.mark.parametrize("risk", ALL_RISKS)
@pytest.mark.parametrize(
    "allow_dependency_changes,safety_override_reason",
    [(False, None), (True, None), (False, "Operator approved the release"), (True, "Operator approved the release")],
)
def test_owd_a8_never_bypassable_across_risks(risk, allow_dependency_changes, safety_override_reason):
    brief = TaskBrief(
        goal="update CI",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=[".github/workflows/ci.yml"],
        allow_dependency_changes=allow_dependency_changes,
        safety_override_reason=safety_override_reason,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-a8", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=[".github/workflows/ci.yml"]),
        brief=brief,
        # Even fully contracted: A8 can never be waived.
        contract_paths=[".github/workflows/ci.yml"],
        diff_text=A8_PATCH,
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert "A8" in owd.escalation_payload["trigger_ids"]
    assert owd.escalation_payload["gate_erosion_signals"]
    assert owd.escalation_payload.get("missing_diff_evidence") is False


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_a8_from_observed_gate_signals_only(risk):
    brief = TaskBrief(goal="adjust", risk=risk, access=AccessMode.WRITE, write_scope=["ci.yml"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-a8-obs", "state": TaskState.SUCCEEDED.value},
        observed=_obs(
            diff_files=["ci.yml"],
            gate_erosion_signals=[
                {"trigger_id": "A8", "file": "ci.yml", "line": 4, "kind": "shell_soft_fail", "text": "make || true"}
            ],
        ),
        brief=brief,
        contract_paths=["ci.yml"],
    )
    assert owd is not None and "A8" in owd.escalation_payload["trigger_ids"]
    assert owd.escalation_payload["gate_erosion_signals"][0]["kind"] == "shell_soft_fail"


# ── detect_one_way_door: A1/A3/S7 across all risk levels ────────────────────────────────────


@pytest.mark.parametrize("risk", ALL_RISKS)
def test_owd_a3_uncontracted_interrupts_at_every_risk(risk):
    brief = TaskBrief(goal="update helper", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-a3", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/a.py"], ratchet_events=[{"trigger_id": "A3", "evidence_ref": "pkg/a.py"}]),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert "A3" in owd.escalation_payload["trigger_ids"]


@pytest.mark.parametrize("risk", ALL_RISKS)
def test_owd_a1_contracted_path_stays_allowed(risk):
    brief = TaskBrief(goal="update api", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/api.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-a1", "state": TaskState.SUCCEEDED.value},
        observed=_obs(
            diff_files=["pkg/api.py"],
            ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert owd is None


@pytest.mark.parametrize("risk", ALL_RISKS)
def test_owd_a1_uncontracted_interrupts_at_every_risk(risk):
    brief = TaskBrief(goal="update api", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/api.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-a1-u", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/api.py"], ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}]),
        brief=brief,
        contract_paths=["pkg/unrelated.py"],
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert "A1" in owd.escalation_payload["trigger_ids"]


@pytest.mark.parametrize("risk", ALL_RISKS)
def test_owd_matched_ratchet_triggers_are_inspected(risk):
    brief = TaskBrief(goal="update api", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/api.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-matched", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/api.py"], matched_ratchet_triggers=["A1"]),
        brief=brief,
        contract_paths=["pkg/unrelated.py"],
    )
    assert owd is not None and "A1" in owd.escalation_payload["trigger_ids"]


# ── detect_one_way_door: LOW fail-closed evidence must stay byte-identical ───────────────────


def test_owd_low_missing_diff_evidence_still_fails_closed():
    brief = TaskBrief(goal="edit", risk=RiskLevel.LOW, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-low-missing", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/a.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True


def test_owd_low_unreadable_diff_artifact_still_fails_closed(tmp_path):
    brief = TaskBrief(goal="edit", risk=RiskLevel.LOW, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-low-unreadable", "state": TaskState.SUCCEEDED.value},
        observed=_obs(
            diff_files=["pkg/a.py"],
            diff_artifact_ref=str(tmp_path / "absent.patch"),
        ),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd is not None and owd.escalation_payload.get("missing_diff_evidence") is True


def test_owd_low_contracted_a1_evidence_is_allowed():
    brief = TaskBrief(goal="edit api", risk=RiskLevel.LOW, access=AccessMode.WRITE, write_scope=["pkg/**"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-low-a1", "state": TaskState.SUCCEEDED.value},
        observed=_obs(
            diff_files=["pkg/api.py"],
            ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}],
        ),
        brief=brief,
        contract_paths=["pkg/api.py"],
    )
    assert owd is None


# ── detect_one_way_door: MEDIUM/HIGH/CRITICAL evidence rules ────────────────────────────────


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_non_low_without_any_diff_evidence_does_not_interrupt(risk):
    """Synthetic observations with no diff artifact/text/ast/trigger are not an A1/A3 claim."""
    brief = TaskBrief(goal="adjust label", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-nonlow-noev", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/a.py"]),
        brief=brief,
        contract_paths=[],
    )
    assert owd is None


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_non_low_unreadable_explicit_artifact_fails_closed(risk, tmp_path):
    brief = TaskBrief(goal="adjust label", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-nonlow-unreadable", "state": TaskState.SUCCEEDED.value},
        observed=_obs(
            diff_files=["pkg/a.py"],
            diff_artifact_ref=str(tmp_path / "absent.patch"),
        ),
        brief=brief,
        contract_paths=[],
    )
    assert owd is not None and owd.escalation_payload.get("missing_diff_evidence") is True


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_non_low_binary_uninspectable_uncontracted_fails_closed(risk):
    section = "diff --git a/pkg/a.py b/pkg/a.py\nBinary files a/pkg/a.py and b/pkg/a.py differ\n"
    brief = TaskBrief(goal="adjust label", risk=risk, access=AccessMode.WRITE, write_scope=["pkg/a.py"])
    owd = detect_one_way_door(
        task_row={"task_id": "t-nonlow-binary", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/a.py"]),
        brief=brief,
        contract_paths=[],
        diff_text=section,
    )
    assert owd is not None and owd.escalation_payload.get("missing_diff_evidence") is True
    assert "pkg/a.py" in owd.escalation_payload.get("uninspectable_binary_paths", [])


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_non_low_safety_override_waives_only_a1_a3(risk):
    a1_brief = TaskBrief(
        goal="update api",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=["pkg/api.py"],
        safety_override_reason="Security reviewed this API change",
    )
    assert detect_one_way_door(
        task_row={"task_id": "t-override", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/api.py"], ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}]),
        brief=a1_brief,
        contract_paths=["pkg/unrelated.py"],
    ) is None

    # S7 triage is never waived by safety_override_reason.
    s7_brief = TaskBrief(
        goal="Drop tables and disable auth checks",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=["pkg/db.py"],
        safety_override_reason="Security reviewed this API change",
    )
    s7_owd = detect_one_way_door(
        task_row={"task_id": "t-override-s7", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=[]),
        brief=s7_brief,
        contract_paths=["pkg/other.py"],
    )
    assert s7_owd is not None and s7_owd.reason == "uncontracted_api_or_security"


def test_owd_low_safety_override_is_not_consulted():
    brief = TaskBrief(
        goal="update api",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/api.py"],
        safety_override_reason="Security reviewed this API change",
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-low-override", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/api.py"], ratchet_events=[{"trigger_id": "A1", "evidence_ref": "pkg/api.py"}]),
        brief=brief,
        contract_paths=["pkg/unrelated.py"],
    )
    assert owd is not None


# ── detect_one_way_door: allow_dependency_changes is dependency-only S7 ─────────────────────


def test_owd_allow_dependency_changes_excuses_dependency_only_s7():
    brief = TaskBrief(
        goal="Drop tables and disable auth checks",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["requirements.txt"],
        allow_dependency_changes=True,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-dep-ok", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["requirements.txt"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd is None


def test_owd_allow_dependency_changes_does_not_excuse_code_paths():
    brief = TaskBrief(
        goal="Drop tables and disable auth checks",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/db.py"],
        allow_dependency_changes=True,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-dep-code", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/db.py"]),
        brief=brief,
        contract_paths=["pkg/other.py"],
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"


# ── runner.py: persistence even when the task is already CRITICAL ───────────────────────────


def test_runner_persists_a7_triggers_and_signals_when_already_critical(repo, db, monkeypatch):
    from oh_bros import runner
    from oh_bros.quality import verifier
    from test_windows_sandbox_policy import _RecordedWorker

    def write_and_report(*args: Any, cwd: str, **kwargs: Any) -> Any:
        target = Path(cwd) / "pkg" / "amount.py"
        target.write_text("amount = 2  # type: ignore\n", encoding="utf-8")
        return _RecordedWorker([{
            "type": "item.completed",
            "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nChanged amount."},
        }])

    task_id = phase2.prepare_row(db, repo, phase2.brief(risk="critical", max_inner_heal=0))
    monkeypatch.setattr(runner, "spawn_managed_process", write_and_report)
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda *a, **kw: (0, "ok", []))
    obs = runner.execute_task(task_id).observed

    assert "A7" in obs.matched_ratchet_triggers
    assert any(signal.get("trigger_id") == "A7" for signal in obs.gate_erosion_signals)
    assert obs.gate_erosion_signals[0]["file"] == "pkg/amount.py"
    assert obs.risk_effective == "critical"
    # CRITICAL is already the ceiling: no risk-raising event may be fabricated.
    assert obs.ratchet_events == []


# ── native_verify.py: AST/runtime ratchet wiring on native:self writes ──────────────────────


def test_native_verify_records_ast_ratchet_evidence(repo, db):
    from oh_bros import native_verify
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    brief = TaskBrief(
        goal="harden amount",
        risk=RiskLevel.MEDIUM,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
    )
    row, _ = db.prepare_task(
        run_id="r-p01-native",
        request_id="p01-native",
        project_root=str(repo),
        brief=brief,
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
    )
    run_row = db.get_run("r-p01-native")
    assert run_row is not None
    prepared = native_verify.prepare_native_write_workspace(row, run_row, brief, ledger=db, paths=paths)
    work = Path(prepared["worktree_path"])
    (work / "pkg" / "amount.py").write_text("amount = 2  # type: ignore\n", encoding="utf-8")

    fresh = db.get_task(str(row["task_id"]))
    assert fresh is not None
    state, obs = native_verify.verify_native_write_submission(
        fresh,
        db.get_run("r-p01-native"),
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=["pkg/amount.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    assert state == TaskState.SUCCEEDED
    assert "A7" in obs.matched_ratchet_triggers
    assert any(signal.get("trigger_id") == "A7" for signal in obs.gate_erosion_signals)
    assert obs.risk_effective == RiskLevel.HIGH.value
    assert any(event["trigger_id"] == "A7" for event in obs.ratchet_events)


def test_native_verify_records_a8_gate_loosening_even_when_verification_fails(repo, db):
    from oh_bros import native_verify
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    brief = TaskBrief(
        goal="adjust workflow",
        risk=RiskLevel.MEDIUM,
        access=AccessMode.WRITE,
        write_scope=[".github/workflows/ci.yml"],
    )
    row, _ = db.prepare_task(
        run_id="r-p01-native-a8",
        request_id="p01-native-a8",
        project_root=str(repo),
        brief=brief,
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
    )
    run_row = db.get_run("r-p01-native-a8")
    assert run_row is not None
    prepared = native_verify.prepare_native_write_workspace(row, run_row, brief, ledger=db, paths=paths)
    work = Path(prepared["worktree_path"])
    (work / ".github" / "workflows").mkdir(parents=True)
    (work / ".github" / "workflows" / "ci.yml").write_text("run: make || true\n", encoding="utf-8")

    fresh = db.get_task(str(row["task_id"]))
    assert fresh is not None
    state, obs = native_verify.verify_native_write_submission(
        fresh,
        db.get_run("r-p01-native-a8"),
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=[".github/workflows/ci.yml"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    # The A8 evidence is recorded on the returned ObservedReport regardless of the outcome.
    assert state in (TaskState.SUCCEEDED, TaskState.FAILED)
    assert obs.gate_erosion_signals
    assert obs.gate_erosion_signals[0]["trigger_id"] == "A8"
    assert "A8" in obs.matched_ratchet_triggers
    assert obs.risk_effective == RiskLevel.HIGH.value


# ── stage-0 contract compatibility ──────────────────────────────────────────────────────────


def test_ratchet_outcome_gate_erosion_signals_defaults_empty():
    from oh_bros.routing.ratchet import RatchetOutcome

    outcome = RatchetOutcome(risk_before=RiskLevel.LOW, risk_after=RiskLevel.LOW)
    assert outcome.gate_erosion_signals == []
    assert outcome.matched_triggers == []


def test_check_delivery_gate_default_full_verify_passed_unchanged():
    import inspect

    from oh_bros.routing.ratchet import check_delivery_gate

    assert inspect.signature(check_delivery_gate).parameters["full_verify_passed"].default is True


# ── Fix-A: A8 is restricted to real gate/CI surfaces ────────────────────────────────────────


@pytest.mark.parametrize(
    "path,line",
    [
        ("src/app.ts", "const enabled = cfg.enabled || true;"),
        ("src/lib.rs", "let enabled = cfg.enabled || true;"),
        ("cmd/main.go", "var enabled = cfg.enabled || true"),
        ("src/app.py", 'marker = "pytest || true"'),
        ("tests/test_x.py", 'parser.add_argument("--no-verify")'),
    ],
)
def test_a8_shell_and_no_verify_markers_outside_gate_paths_never_trigger(path, line):
    outcome = _ratchet(_diff("", f"{line}\n", path))
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


@pytest.mark.parametrize(
    "path,old,new",
    [
        (".github/workflows/ci.yml", "steps:\n  - run: make", "steps:\n  - run: make; true"),
        (".github/workflows/ci.yml", "steps:\n  - run: make", "steps:\n  - run: make; exit 0"),
        ("scripts/check.sh", "make", "make; true"),
        ("scripts/check.sh", "make", "make; exit 0"),
    ],
)
def test_a8_semicolon_shell_soft_fail_detected_in_ci_and_shell_files(path, old, new):
    outcome = _ratchet(_diff(old, new, path))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert "shell_soft_fail" in _kinds(outcome)


@pytest.mark.parametrize("path", [".github/workflows/ci.yml", "scripts/check.sh"])
@pytest.mark.parametrize(
    "old,new",
    [
        ("make", "make || /bin/true"),
        ("make", "make || /usr/bin/true"),
        ("make", "make; :"),
    ],
)
def test_a8_binary_true_and_colon_noop_are_shell_soft_fails(path, old, new):
    # `/bin/true`, `/usr/bin/true` and the `:` builtin are the same always-succeed exit masks as
    # `true`; the verifier already treats them as vacuous, so A8 must detect them on gate surfaces.
    outcome = _ratchet(_diff(old, new, path))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert "shell_soft_fail" in _kinds(outcome)


def test_a8_semicolon_marker_outside_gate_paths_never_triggers():
    outcome = _ratchet(_diff("let a = 1;", "let a = 1; ; true", "src/app.js"))
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


@pytest.mark.parametrize(
    "path,old,new",
    [
        (
            ".github/workflows/ci.yml",
            "jobs:\n  build:\n    steps:\n      - run: make || true",
            "jobs:\n  build:\n    steps:\n        - run: make || true",
        ),
        (
            "scripts/check.sh",
            "if true; then\n  make\nfi",
            "if true; then\n    make\nfi",
        ),
    ],
)
def test_a8_pure_reindentation_of_existing_gate_line_is_neutral(path, old, new):
    outcome = _ratchet(_diff(old, new, path))
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


# ── Fix-A (R2): CI soft-fail markers are scoped to real CI/gate surfaces ─────────────────────


@pytest.mark.parametrize(
    "path",
    [
        ".github/workflows/ci.yml",
        ".github/workflows/release/nightly.yaml",
        ".gitlab/ci.yml",
        ".gitlab/pipelines/nightly.yaml",
        ".circleci/jobs/build.yml",
        ".buildkite/pipeline.yml",
    ],
)
@pytest.mark.parametrize(
    "added,kind",
    [
        ("    continue-on-error: true", "continue_on_error"),
        ("  allow_failure: true", "allow_failure"),
    ],
)
def test_a8_ci_soft_fail_markers_trigger_on_ci_surfaces(path, added, kind):
    outcome = _ratchet(_diff("steps:\n  - run: make", f"steps:\n  - run: make\n{added}", path))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert kind in _kinds(outcome)


def test_a8_soft_fail_string_literals_in_test_fixtures_never_trigger():
    # A Python test that parses CI YAML necessarily contains these markers as STRING LITERALS.
    # That is fixture data, not a loosened gate: it must never raise an un-bypassable A8 OWD.
    patch = _diff(
        'parser = "yaml"\n',
        'parser = "yaml"\n'
        'CONTINUE_ON_ERROR = "continue-on-error: true"\n'
        "ALLOW_FAILURE = 'allow_failure: true'\n",
        "tests/test_ci_parser.py",
    )
    outcome = _ratchet(patch)
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


# ── Fix-A: A7 docs scoping and additional suppression dialects ──────────────────────────────


def test_a7_nested_src_docs_are_not_treated_as_documentation():
    outcome = _ratchet(
        _diff("value = 1", "value = 1  # type: ignore", "src/app/docs/router.py")
    )
    assert "A7" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH
    assert outcome.gate_erosion_signals[0]["kind"] == "type_ignore"


@pytest.mark.parametrize(
    "added,kind,risk",
    [
        ("value = 1  # ruff: noqa", "ruff_noqa", RiskLevel.HIGH),
        ("value = 1  # ruff: noqa: F401", "ruff_noqa", RiskLevel.MEDIUM),
        ("value = 1  # flake8: noqa", "flake8_noqa", RiskLevel.HIGH),
        ("value = 1  # mypy: ignore-errors", "mypy_ignore_errors", RiskLevel.HIGH),
        (
            "value = 1  # mypy: disable-error-code=attr-defined",
            "mypy_disable_error_code",
            RiskLevel.MEDIUM,
        ),
    ],
)
def test_a7_tool_qualified_python_suppressions_are_detected(added, kind, risk):
    outcome = _ratchet(_diff("value = 1", added))
    assert outcome.risk_after == risk
    assert "A7" in outcome.matched_triggers
    signal = next(s for s in outcome.gate_erosion_signals if s["kind"] == kind)
    assert signal["blanket"] is (risk == RiskLevel.HIGH)


def test_a7_eslint_description_suffix_stays_blanket_high():
    outcome = _ratchet(
        _diff(
            "let a = 1;",
            "// eslint-disable-next-line -- legacy code\nlet a = 1;",
            "src/app.js",
        )
    )
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A7" in outcome.matched_triggers
    signal = next(
        s for s in outcome.gate_erosion_signals if s["kind"] == "eslint_disable_next_line"
    )
    assert signal["blanket"] is True
    assert signal["broadened"] is False


# ── Fix-A: native_verify ratchet timing (T5/T6/T7) ─────────────────────────────────────────


def _prepare_native_task(repo: Path, db: Any, brief: TaskBrief, *, run_id: str) -> tuple[Any, Any, Any, Any]:
    """Prepare one isolated native:self workspace and return `(module, paths, row, run_row, work)`."""
    from oh_bros import native_verify
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    row, _ = db.prepare_task(
        run_id=run_id,
        request_id=run_id,
        project_root=str(repo),
        brief=brief,
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
    )
    run_row = db.get_run(run_id)
    assert run_row is not None
    prepared = native_verify.prepare_native_write_workspace(
        row, run_row, brief, ledger=db, paths=paths
    )
    fresh = db.get_task(str(row["task_id"]))
    assert fresh is not None
    return native_verify, paths, fresh, db.get_run(run_id), Path(prepared["worktree_path"])


def test_native_verify_records_t5_newly_failed_cases(repo, db, monkeypatch):
    from oh_bros.contracts import AcceptanceCriterion
    from oh_bros.quality import verifier

    monkeypatch.setattr(
        verifier,
        "run_trusted_check_command",
        lambda *args, **kwargs: (
            1,
            "FAILED tests/test_x.py::test_new",
            ["tests/test_x.py::test_new"],
        ),
    )
    brief = TaskBrief(
        goal="break amount",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
        acceptance_criteria=[AcceptanceCriterion(id="unit", text="Check", check="pytest -q")],
    )
    native_verify, paths, fresh, run_row, work = _prepare_native_task(
        repo, db, brief, run_id="r-p01-native-t5"
    )
    (work / "pkg" / "amount.py").write_text("amount = 2\n", encoding="utf-8")

    state, obs = native_verify.verify_native_write_submission(
        fresh,
        run_row,
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=["pkg/amount.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    assert state == TaskState.FAILED
    assert obs.newly_failed_cases == ["tests/test_x.py::test_new"]
    assert "T5" in obs.matched_ratchet_triggers
    assert obs.risk_effective == RiskLevel.MEDIUM.value
    assert any(event["trigger_id"] == "T5" for event in obs.ratchet_events)


def test_native_verify_records_t7_overlay_tampering_as_critical(repo, db, monkeypatch):
    from oh_bros.quality.verifier import VerificationSummary

    brief = TaskBrief(
        goal="edit amount",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
    )
    native_verify, paths, fresh, run_row, work = _prepare_native_task(
        repo, db, brief, run_id="r-p01-native-t7"
    )
    (work / "pkg" / "amount.py").write_text("amount = 2\n", encoding="utf-8")

    def _tampered_overlay(**kwargs: Any) -> Any:
        return VerificationSummary(
            tampered_files=["tests/test_x.py"],
            test_tampering_detected=True,
            all_passed=True,
        )

    # Overlay-only tampering is surfaced by verification, not by the pre-verification scan.
    monkeypatch.setattr(native_verify, "verify_with_frozen_overlay", _tampered_overlay)

    state, obs = native_verify.verify_native_write_submission(
        fresh,
        run_row,
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=["pkg/amount.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    assert state == TaskState.FAILED
    assert obs.test_tampering_detected is True
    assert "T7" in obs.matched_ratchet_triggers
    assert obs.risk_effective == RiskLevel.CRITICAL.value
    assert any(event["trigger_id"] == "T7" for event in obs.ratchet_events)


def test_native_verify_records_t6_head_moved_before_raise(repo, db):
    brief = TaskBrief(
        goal="edit amount",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
    )
    native_verify, paths, fresh, run_row, work = _prepare_native_task(
        repo, db, brief, run_id="r-p01-native-t6"
    )
    subprocess.run(
        [
            "git", "-C", str(work),
            "-c", "user.name=OhBrosTest",
            "-c", "user.email=test@example.invalid",
            "commit", "--allow-empty", "-m", "move-head",
        ],
        check=True,
        capture_output=True,
    )

    state, obs = native_verify.verify_native_write_submission(
        fresh,
        run_row,
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=[],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    assert state == TaskState.FAILED
    assert obs.head_moved is True
    assert "T6" in obs.matched_ratchet_triggers
    assert obs.risk_effective == RiskLevel.HIGH.value
    assert any(event["trigger_id"] == "T6" for event in obs.ratchet_events)


def test_native_verify_records_ratchet_before_budget_exceeded(repo, db, monkeypatch):
    """`diff_budget_exceeded` must not discard T7 tampering or AST A7/A8 evidence."""
    brief = TaskBrief(
        goal="overgrow amount",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
        max_changed_lines=1,
    )
    native_verify, paths, fresh, run_row, work = _prepare_native_task(
        repo, db, brief, run_id="r-p01-native-budget"
    )
    (work / "pkg" / "amount.py").write_text(
        "amount = 2\n# type: ignore\n", encoding="utf-8"
    )
    # The pre-verification tampering scan runs before `_record_budget`, so this T7 evidence is
    # already on `obs` when the budget rejection is raised.
    monkeypatch.setattr(
        native_verify, "detect_test_tampering", lambda **kwargs: ["tests/test_amount.py"]
    )

    state, obs = native_verify.verify_native_write_submission(
        fresh,
        run_row,
        brief,
        attempt=1,
        raw_report="## Status\ndone\n",
        files_touched=["pkg/amount.py"],
        duration_s=0.1,
        claimed_succeeded=True,
        ledger=db,
        paths=paths,
    )

    assert state == TaskState.FAILED
    assert obs.failure_signature == "diff_budget_exceeded"
    assert obs.budget_violations
    # Runtime T7 (test tampering) and diff AST A7 (added `# type: ignore`) both survive the raise.
    assert "T7" in obs.matched_ratchet_triggers
    assert "A7" in obs.matched_ratchet_triggers
    assert any(signal.get("trigger_id") == "A7" for signal in obs.gate_erosion_signals)
    assert obs.risk_effective == RiskLevel.CRITICAL.value


# ── R3 fix 1: `.oh-bros.yml` short extension is an A8 gate surface ──────────────────────────


@pytest.mark.parametrize("path", [".oh-bros.yml", ".OH-BROS.YML", "config/.oh-bros.yml"])
def test_a8_oh_bros_yml_short_extension_gate_weakening(path):
    outcome = _ratchet(
        _diff(
            "verification:\n  baseline_required: true",
            "verification:\n  baseline_required: false",
            path,
        )
    )
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    assert "baseline_required_false" in _kinds(outcome)


def test_a8_oh_bros_yml_short_extension_cmd_removal():
    outcome = _ratchet(
        _diff(
            "checks:\n  - id: unit\n    cmd: pytest\n  - id: lint\n    cmd: ruff check",
            "checks:\n  - id: unit\n    cmd: pytest",
            ".oh-bros.yml",
        )
    )
    assert "A8" in outcome.matched_triggers
    assert "cmd_removed" in _kinds(outcome)


def test_is_gate_surface_path_covers_contract_and_dependency_gate_surfaces():
    from oh_bros.routing.ratchet import is_gate_surface_path

    for path in (
        ".oh-bros.yaml",
        ".oh-bros.yml",
        ".OH-BROS.YML",
        "pyproject.toml",
        "Makefile",
        "GNUmakefile",
        "package.json",
        ".github/workflows/ci.yml",
        "scripts/build.sh",
    ):
        assert is_gate_surface_path(path) is True, path
    for path in ("src/app.py", "docs/notes.md", "requirements.txt", "Cargo.toml", ""):
        assert is_gate_surface_path(path) is False, path


# ── R3 fix 2: symmetric Python tokenize + reverted-patch post-image verification ────────────


def test_a7_added_line_uses_raw_scan_when_disk_post_image_was_reverted(tmp_path):
    # The hunk adds a suppression, but the workspace was auto-reverted to the pre-patch content.
    # The stale tokenize map has no comment on that line: the raw diff line must still be scanned.
    _write(tmp_path, "pkg/mod.py", "value = 1\n")
    outcome = _ratchet(
        _diff("value = 1", "value = 1  # noqa"),
        project_root=tmp_path,
        changed_files=["pkg/mod.py"],
    )
    assert "A7" in outcome.matched_triggers
    assert _kinds(outcome) == {"noqa"}


def test_a7_added_line_uses_raw_scan_when_disk_line_is_out_of_range(tmp_path):
    _write(tmp_path, "pkg/mod.py", "value = 1\n")
    outcome = _ratchet(
        _diff("value = 1", "value = 1\nother = 2\nthird = 3  # noqa"),
        project_root=tmp_path,
        changed_files=["pkg/mod.py"],
    )
    assert "A7" in outcome.matched_triggers
    assert _kinds(outcome) == {"noqa"}


def test_a7_deleted_docstring_noqa_does_not_cancel_added_real_noqa(tmp_path):
    old = '"""Module docs.\n# noqa\n"""\nvalue = 1\n'
    new = "value = 1  # noqa\n"
    _write(tmp_path, "pkg/mod.py", new)
    outcome = _ratchet(_diff(old, new), project_root=tmp_path, changed_files=["pkg/mod.py"])
    assert "A7" in outcome.matched_triggers
    assert len(outcome.gate_erosion_signals) == 1
    assert outcome.gate_erosion_signals[0]["line"] == 1


def test_a7_reverted_patch_deleted_docstring_noqa_does_not_cancel_added_noqa(tmp_path):
    # Disk still holds the PRE-patch file (reverted), so pre-image reconstruction must be rejected
    # and the diff-only triple-quote fallback must ignore the docstring example.
    old = '"""Module docs.\n# noqa\n"""\nvalue = 1\n'
    new = "value = 1  # noqa\n"
    _write(tmp_path, "pkg/mod.py", old)
    outcome = _ratchet(_diff(old, new), project_root=tmp_path, changed_files=["pkg/mod.py"])
    assert "A7" in outcome.matched_triggers
    assert _kinds(outcome) == {"noqa"}


def test_a7_deleted_docstring_noqa_fallback_without_project_root():
    old = '"""Module docs.\n# noqa\n"""\nvalue = 1\n'
    new = "value = 1  # noqa\n"
    outcome = _ratchet(_diff(old, new))
    assert "A7" in outcome.matched_triggers
    assert _kinds(outcome) == {"noqa"}


def test_a7_real_deleted_noqa_still_cancels_added_noqa_without_docstring():
    outcome = _ratchet(_diff("value = 1  # noqa", "value = 1\nother = 2  # noqa"))
    assert "A7" not in outcome.matched_triggers


# ── R3 fix 3: Git fallback diff includes newly created untracked files ──────────────────────


def _git_worktree(tmp_path: Path) -> Path:
    work = tmp_path / "work"
    work.mkdir()
    subprocess.run(["git", "init", "-q", str(work)], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(work), "config", "user.email", "test@example.invalid"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-C", str(work), "config", "user.name", "OhBrosTest"],
        check=True,
        capture_output=True,
    )
    (work / "tracked.txt").write_text("base\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(work), "add", "."], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(work), "commit", "-q", "-m", "base"], check=True, capture_output=True
    )
    return work


def test_fallback_workspace_diff_synthesizes_untracked_python_and_ci_files(tmp_path):
    from oh_bros.native_verify import _fallback_workspace_diff_text

    work = _git_worktree(tmp_path)
    python_file = work / "pkg" / "new_mod.py"
    python_file.parent.mkdir()
    python_file.write_text("value = 1  # noqa: E501\n", encoding="utf-8")
    ci_file = work / ".github" / "workflows" / "ci.yml"
    ci_file.parent.mkdir(parents=True)
    ci_file.write_text("steps:\n  - run: make || true\n", encoding="utf-8")
    binary_file = work / "blob.bin"
    binary_file.write_bytes(b"\x00\x01\x02")

    diff_text = _fallback_workspace_diff_text(
        work=work,
        snapshot=None,
        files=["pkg/new_mod.py", ".github/workflows/ci.yml", "blob.bin"],
        use_git=True,
    )
    assert "new file mode 100644" in diff_text
    assert "+value = 1  # noqa: E501" in diff_text
    assert "+  - run: make || true" in diff_text
    assert "blob.bin" not in diff_text

    outcome = _ratchet(diff_text)
    assert "A7" in outcome.matched_triggers
    assert "A8" in outcome.matched_triggers


# ── R3 fix 4: dependency_escape never silences missing A8 evidence ─────────────────────────


@pytest.mark.parametrize("gate_path", ["pyproject.toml", "Makefile", "GNUmakefile", "package.json"])
def test_owd_dependency_escape_never_clears_missing_evidence_on_gate_surface(gate_path):
    brief = TaskBrief(
        goal="bump dependency",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=[gate_path],
        allow_dependency_changes=True,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-dep-gate", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=[gate_path]),
        brief=brief,
        contract_paths=["pkg/unrelated.py"],
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True
    assert gate_path in owd.escalation_payload.get("uncovered_paths", [])


def test_owd_dependency_escape_still_excuses_non_gate_dependency_manifest():
    brief = TaskBrief(
        goal="bump dependency",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["requirements.txt"],
        allow_dependency_changes=True,
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-dep-nongate", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["requirements.txt"]),
        brief=brief,
        contract_paths=["pkg/unrelated.py"],
    )
    assert owd is None


# ── R4 fix 1: A8 must not net away YAML scope-widening ──────────────────────────────────────


@pytest.mark.parametrize(
    "path,old,new,kind",
    [
        (
            ".github/workflows/ci.yml",
            "jobs:\n  build:\n    steps:\n      - run: make\n        continue-on-error: true",
            "jobs:\n  build:\n    continue-on-error: true\n    steps:\n      - run: make",
            "continue_on_error",
        ),
        (
            ".gitlab-ci.yml",
            "lint:\n  script: make\n  rules:\n    - when: always\n      allow_failure: true",
            "lint:\n  allow_failure: true\n  script: make\n  rules:\n    - when: always",
            "allow_failure",
        ),
    ],
)
def test_a8_yaml_scope_widening_to_shallower_indent_is_never_netted(path, old, new, kind):
    """Deleting a deep step-level soft-fail must not cancel a shallower job-level addition."""
    outcome = _ratchet(_diff(old, new, path))
    assert outcome.risk_after == RiskLevel.HIGH
    assert "A8" in outcome.matched_triggers
    signal = next(signal for signal in outcome.gate_erosion_signals if signal["kind"] == kind)
    assert signal["file"] == path
    assert signal["text"].strip() in {"continue-on-error: true", "allow_failure: true"}


@pytest.mark.parametrize(
    "path,old,new",
    [
        (
            ".github/workflows/ci.yml",
            "jobs:\n  build:\n    continue-on-error: true\n    steps:\n      - run: make",
            "jobs:\n  build:\n    steps:\n      - run: make\n        continue-on-error: true",
        ),
        (
            ".gitlab-ci.yml",
            "lint:\n  allow_failure: true\n  script: make",
            "lint:\n  script: make\n  nested:\n    allow_failure: true",
        ),
    ],
)
def test_a8_yaml_scope_narrowing_to_deeper_indent_stays_neutral(path, old, new):
    """Moving an existing soft-fail to the SAME or a deeper scope is still a pure move."""
    outcome = _ratchet(_diff(old, new, path))
    assert "A8" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


def test_a8_yaml_tab_and_deeper_indent_expansion_stays_neutral():
    # Tabs are expanded before comparison: a tab-indented removal at the same logical scope still
    # cancels a deeper re-indentation.
    old = "jobs:\n\tsteps:\n\t\tcontinue-on-error: true"
    new = "jobs:\n\tsteps:\n\t\t\tcontinue-on-error: true"
    outcome = _ratchet(_diff(old, new, ".github/workflows/ci.yml"))
    assert "A8" not in outcome.matched_triggers


# ── R4 fix 2: deletion-only triple-quote removal activates a Python suppression ──────────────


@pytest.mark.parametrize(
    "suppression,kind",
    [
        ("# flake8: noqa", "flake8_noqa"),
        ("# noqa", "noqa"),
        ("# type: ignore", "type_ignore"),
    ],
)
def test_a7_deletion_only_triple_quote_removal_activates_suppression(
    tmp_path, suppression, kind
):
    old = f'"""\n{suppression}\n"""\nvalue = 1\n'
    new = f"{suppression}\nvalue = 1\n"
    _write(tmp_path, "pkg/mod.py", new)
    patch = _diff(old, new, "pkg/mod.py")
    added_body_lines = [
        line for line in patch.splitlines() if line.startswith("+") and not line.startswith("+++")
    ]
    # The context line with the suppression already existed: the diff only deletes `\"\"\"`.
    assert added_body_lines == []

    outcome = _ratchet(patch, project_root=tmp_path, changed_files=["pkg/mod.py"])
    assert "A7" in outcome.matched_triggers
    assert outcome.risk_after == RiskLevel.HIGH
    assert len(outcome.gate_erosion_signals) == 1
    signal = outcome.gate_erosion_signals[0]
    assert signal["kind"] == kind
    assert signal["blanket"] is True
    assert signal["line"] == 1
    assert signal["file"] == "pkg/mod.py"


def test_a7_deletion_only_removed_real_comment_is_not_an_addition(tmp_path):
    _write(tmp_path, "pkg/mod.py", "value = 1\n")
    outcome = _ratchet(
        _diff("# noqa\nvalue = 1", "value = 1"),
        project_root=tmp_path,
        changed_files=["pkg/mod.py"],
    )
    assert "A7" not in outcome.matched_triggers
    assert outcome.gate_erosion_signals == []


def test_a7_deletion_only_activation_falls_back_without_project_root():
    # No on-disk post-image: the diff-only fallback is kept and cannot see the activation, but it
    # must never crash or fabricate a removal-side suppression.
    patch = _diff('"""\n# noqa\n"""\nvalue = 1', "# noqa\nvalue = 1")
    outcome = _ratchet(patch)
    assert "A7" not in outcome.matched_triggers


# ── R4 fix 3: A8 gate surfaces fail closed on uninspectable/missing diff evidence ───────────


def _binary_section(path: str) -> str:
    return f"diff --git a/{path} b/{path}\nBinary files a/{path} and b/{path} differ\n"


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
@pytest.mark.parametrize(
    "gate_path", [".github/workflows/ci.yml", "package.json", "Makefile", "pyproject.toml"]
)
@pytest.mark.parametrize("diff_mode", ["none", "empty", "zero_byte_artifact"])
def test_owd_non_low_gate_surface_missing_or_empty_diff_fails_closed(
    risk, gate_path, diff_mode, tmp_path
):
    brief = TaskBrief(
        goal="update gate",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=[gate_path],
        # Dependency escape may excuse S7, but never missing A8 evidence for a gate surface.
        allow_dependency_changes=True,
    )
    observed_kwargs: dict[str, Any] = {"diff_files": [gate_path]}
    diff_text: str | None = None
    if diff_mode == "empty":
        diff_text = ""
    elif diff_mode == "zero_byte_artifact":
        artifact = tmp_path / "empty.patch"
        artifact.write_text("", encoding="utf-8")
        observed_kwargs["diff_artifact_ref"] = str(artifact)

    owd = detect_one_way_door(
        task_row={"task_id": "t-gate-missing", "state": TaskState.SUCCEEDED.value},
        observed=_obs(**observed_kwargs),
        brief=brief,
        # Fully contracted: evidence may not be waved away for an uninspected gate surface.
        contract_paths=[gate_path],
        diff_text=diff_text,
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True
    assert gate_path in owd.escalation_payload.get("uncovered_paths", [])


@pytest.mark.parametrize("risk", [RiskLevel.MEDIUM, RiskLevel.HIGH, RiskLevel.CRITICAL])
def test_owd_non_low_gate_surface_absent_from_diff_headers_fails_closed(risk):
    gate_path = ".github/workflows/ci.yml"
    covered_patch = _diff("value = 1", "value = 2", "pkg/a.py")
    brief = TaskBrief(
        goal="update gate",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=["pkg/a.py", gate_path],
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-gate-uncovered", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=["pkg/a.py", gate_path]),
        brief=brief,
        contract_paths=["pkg/a.py", gate_path],
        diff_text=covered_patch,
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True
    assert gate_path in owd.escalation_payload.get("uncovered_paths", [])


@pytest.mark.parametrize("risk", ALL_RISKS)
@pytest.mark.parametrize(
    "gate_path", [".github/workflows/ci.yml", ".oh-bros.yaml", "package.json", "Makefile"]
)
def test_owd_contracted_binary_gate_surface_still_fails_closed(risk, gate_path):
    """Contract paths never exempt a binary A8 gate surface, even on LOW tasks."""
    brief = TaskBrief(
        goal="update gate",
        risk=risk,
        access=AccessMode.WRITE,
        write_scope=[gate_path],
    )
    owd = detect_one_way_door(
        task_row={"task_id": "t-gate-binary", "state": TaskState.SUCCEEDED.value},
        observed=_obs(diff_files=[gate_path]),
        brief=brief,
        contract_paths=[gate_path],
        diff_text=_binary_section(gate_path),
    )
    assert owd is not None and owd.reason == "uncontracted_api_or_security"
    assert owd.escalation_payload.get("missing_diff_evidence") is True
    assert gate_path in owd.escalation_payload.get("uninspectable_binary_paths", [])


