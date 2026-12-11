"""P0-2 spec: anti-vacuous checks, base-tree test-patch replay, and the C9 refactor behavioral pin.

Covers:
- `classify_check_kind` (vacuous always wins over an explicit kind; static/behavioral recognizers;
  ANSI test-count excerpts; the real `.oh-bros.yaml` `frontend-check` python wrapper);
- vacuous checks being hard-failed by `verify_with_frozen_overlay` even on exit code 0;
- `is_clean_red_exit` rejecting crash/collection/import diagnostics while accepting genuine failures;
- single-task `bugfix` base-tree test-patch replay (only regression tests are copied; old code must be red);
- `_has_regression_file` no longer accepting `pyproject.toml` / `.oh-bros.yaml` as regression evidence;
- bugfix accept gate rejecting `spec*` static checks and vacuous checks;
- refactor accept gate requiring a green behavioral pin and rejecting the A5 test-weakening trigger.
"""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path
from typing import Any

import pytest

import test_v05_phase2_risk_review_spec as phase2
from oh_bros.contracts import (
    AcceptanceCriterion,
    AccessMode,
    ClaimedReport,
    DecisionKind,
    ObservedReport,
    TaskBrief,
    TaskExecutionResult,
    TaskState,
    VerificationCheckResult,
)
from oh_bros.quality import verifier
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.project_contract import ProjectContract, load_project_contract

REPO_ROOT = Path(__file__).resolve().parents[1]
RUN = "r-p0-2"
# `repo`/`db` fixtures are shared with the native-ratchet spec so the native_verify forwarding
# regression test exercises the real prepared Git worktree path.
repo = phase2.repo
db = phase2.db


# ── classify_check_kind ─────────────────────────────────────────────────────


VACUOUS_CASES: list[tuple[str, str | None]] = [
    ("true", None),
    (":", None),
    ("exit 0", None),
    ("exit", None),
    ("echo done", "behavioral"),
    ("printf 'ok\\n'", "static"),
    ('python -c "pass"', "behavioral"),
    ('python3 -c ""', "static"),
    ('python -c "exit(0)"', None),
    ('python -c "print(123)"', "behavioral"),
    ("sh -c 'true'", "behavioral"),
    ('bash -c "exit 0"', "static"),
    ('cmd /c "echo hi"', None),
    ('pwsh -c "echo hi"', "behavioral"),
    ("sh -c 'pytest -q || true'", "behavioral"),
    ('cmd /c "pytest -q || exit 0"', "static"),
    ("pytest -q || true", "behavioral"),
    ("ruff check || :", "static"),
    ("pytest -q; exit 0", None),
    ("python -m pytest || exit 0", "behavioral"),
]


@pytest.mark.parametrize(("cmd", "explicit_kind"), VACUOUS_CASES)
def test_vacuous_always_wins_even_over_explicit_kind(cmd: str, explicit_kind: str | None) -> None:
    # Even a passing test-count excerpt cannot rescue a command whose exit code is masked/no-op.
    assert verifier.classify_check_kind(cmd, explicit_kind=explicit_kind, excerpt="10 passed") == "vacuous"


# R1 bypass counterexamples: zero-test invocations, exit masking through `;`/newline/`||`, shell-wrapper
# indirection, Windows backslash paths and runner-hidden no-ops must ALL be vacuous.
VACUOUS_BYPASS_CASES = [
    "python -m unittest --help",
    "pytest --collect-only",
    "pytest --version",
    "cargo test --no-run",
    "go test -c",
    "go test -list .",
    "go help test",
    "go test -h",
    "go test --help",
    "dotnet test --help",
    "pytest tests/ || echo ok",
    "pytest tests/ ; echo pass",
    "pytest tests/ || /bin/true",
    'pytest tests/ || python -c "pass"',
    "pytest tests/\ntrue",
    'sh -c "pytest tests/" || sh -c "true"',
    'uv run python -c "pass" && echo ok',
    r'"C:\Program Files\Python\python.exe" -c "pass"',
    # R2 bypass counterexamples: a no-op on the LEFT of `||` short-circuits the real check, and
    # shell-wrapper / subshell indirection can hide an entirely masked inner command.
    'echo "1 passed" || pytest tests/',
    "true || pytest tests/",
    'echo ok && sh -c "pytest tests/ || true"',
    "pytest tests/ || (true)",
    "pytest tests/ || (exit 0)",
    'python -c "import sys; sys.exit(0)"',
]


@pytest.mark.parametrize("cmd", VACUOUS_BYPASS_CASES)
@pytest.mark.parametrize("explicit_kind", [None, "behavioral", "static"])
def test_zero_test_and_exit_masking_bypasses_are_vacuous(
    cmd: str, explicit_kind: str | None
) -> None:
    # A recorded test-count excerpt must not rescue any of these either.
    assert verifier.classify_check_kind(cmd, explicit_kind=explicit_kind, excerpt="10 passed") == "vacuous"


# R3 bypass counterexamples: piping/backgrounding the real check into a no-op hides its exit status.
PIPE_AND_BACKGROUND_MASKING_CASES = [
    "pytest tests/ | echo 1 passed",
    "pytest tests/ | true",
    "pytest tests/ | exit 0",
    "pytest tests/ & exit 0",
    "pytest tests/ & echo ok",
    "pytest tests/ &",
    'pytest tests/ & python -c "pass"',
]


@pytest.mark.parametrize("cmd", PIPE_AND_BACKGROUND_MASKING_CASES)
@pytest.mark.parametrize("explicit_kind", [None, "behavioral", "static"])
def test_pipe_and_background_exit_masking_is_vacuous(
    cmd: str, explicit_kind: str | None
) -> None:
    assert verifier.classify_check_kind(cmd, explicit_kind=explicit_kind, excerpt="10 passed") == "vacuous"


# R4 bypass counterexamples (1): bash's two-character `|&` pipe (`|& true` is NOT a pipe to a
# backgrounded `& true`) and grouped `{ ...; }` / `(...)` fallbacks must stay ONE segment so the
# grouped payload is unwrapped instead of being shattered into non-trivial pieces.
PIPE_STDERR_AND_GROUPING_MASKING_CASES = [
    "pytest tests/ |& true",
    "pytest tests/ |& echo 1 passed",
    "pytest tests/ || { :; }",
    "pytest tests/ || { true; }",
    "pytest tests/ || (echo ok; true)",
    "pytest tests/ || (true && true)",
    "{ :; }",
]


@pytest.mark.parametrize("cmd", PIPE_STDERR_AND_GROUPING_MASKING_CASES)
@pytest.mark.parametrize("explicit_kind", [None, "behavioral", "static"])
def test_pipe_stderr_and_grouped_fallback_masking_is_vacuous(
    cmd: str, explicit_kind: str | None
) -> None:
    assert verifier.classify_check_kind(cmd, explicit_kind=explicit_kind, excerpt="10 passed") == "vacuous"


@pytest.mark.parametrize(
    ("cmd", "right_hand"),
    [
        ("pytest tests/ |& true", "true"),
        ("pytest tests/ |& echo 1 passed", "echo 1 passed"),
    ],
)
def test_pipe_stderr_is_one_separator_and_keeps_the_right_hand_segment(
    cmd: str, right_hand: str
) -> None:
    # Splitting `|&` as `|` + `&` would yield a bogus `& true` segment and hide the masking.
    segments = verifier._top_level_segments(cmd)
    assert [separator for separator, _segment in segments] == ["", "|&"]
    assert segments[-1][1].strip() == right_hand
    assert verifier._has_exit_masking(cmd) is True


@pytest.mark.parametrize(
    ("cmd", "grouped_segment"),
    [
        ("pytest tests/ || { :; }", "{ :; }"),
        ("pytest tests/ || { true; }", "{ true; }"),
        ("pytest tests/ || (echo ok; true)", "(echo ok; true)"),
        ("pytest tests/ || (true && true)", "(true && true)"),
    ],
)
def test_grouped_blocks_stay_one_top_level_segment(cmd: str, grouped_segment: str) -> None:
    # Separators INSIDE unquoted `(...)` / `{ ... }` belong to the grouped payload: the outer
    # `||` fallback must remain a single segment so `_strip_outer_grouping` can unwrap it.
    segments = verifier._top_level_segments(cmd)
    assert [separator for separator, _segment in segments] == ["", "||"]
    assert segments[-1][1].strip() == grouped_segment
    assert verifier._strip_outer_grouping(grouped_segment) != grouped_segment


@pytest.mark.parametrize(
    "cmd", ["pytest tests/ 2>&1", "pytest tests/ &> out.txt", "cat 0<&3", "pytest tests/ |& tee out.txt"]
)
def test_redirection_operators_are_not_background_separators(cmd: str) -> None:
    # `2>&1`, `&>`, `<&` and `|&` are redirections/pipes, NOT standalone `&` separators: a plain
    # `pytest 2>&1` must never be misread as backgrounded/masked.
    separators = [separator for separator, _segment in verifier._top_level_segments(cmd)]
    assert "&" not in separators
    assert verifier._has_exit_masking(cmd) is False
    assert verifier.classify_check_kind(cmd) != "vacuous"


def test_quoted_windows_static_tool_path_stays_static() -> None:
    # A `\"`-only unescape keeps Windows backslashes intact, so the tool basename is still `ruff`.
    cmd = r'"E:\Git\Oh-Bros\.venv\Scripts\ruff.exe" check src'
    assert verifier.classify_check_kind(cmd) == "static"
    assert verifier.classify_check_kind(r'"C:\Program Files\Python\python.exe" -m mypy src') == "static"


def test_python_dash_c_import_only_is_vacuous_never_behavioral() -> None:
    # `python -c "import pytest"` executes ZERO tests: the bare module mention must not be read as
    # behavioral evidence, and an explicit kind can never rescue it.
    for explicit_kind in (None, "behavioral", "static"):
        assert verifier.classify_check_kind(
            'python -c "import pytest"', explicit_kind=explicit_kind
        ) == "vacuous"
        assert verifier.classify_check_kind(
            'python -c "import pytest, sys"', explicit_kind=explicit_kind
        ) == "vacuous"


def test_python_dash_c_runner_invocation_is_behavioral() -> None:
    # An actual test-execution invocation inside the payload is behavioral.
    assert verifier.classify_check_kind(
        "python -c \"import pytest, sys; sys.exit(pytest.main(['tests']))\""
    ) == "behavioral"
    assert verifier.classify_check_kind(
        "python -c \"import unittest, sys; sys.exit(unittest.main())\""
    ) == "behavioral"
    assert verifier.classify_check_kind(
        "python -c \"import subprocess, sys; sys.exit(subprocess.call(['npm', 'test']))\""
    ) == "behavioral"


@pytest.mark.parametrize(
    "payload",
    [
        "import pytest; pytest.main(['tests'])",
        "import unittest; unittest.main(exit=False)",
        "import pytest\nif True:\n    pytest.main(['tests'])",
    ],
)
def test_bare_runner_main_ignoring_its_status_is_not_behavioral(payload: str) -> None:
    # `pytest.main()` RETURNS the exit status and `unittest.main(exit=False)` returns instead of
    # exiting: a bare expression statement discards it, so the process always exits 0.
    cmd = f'python -c "{payload}"'
    tokens = verifier._effective_command_tokens(cmd)
    assert verifier._embedded_test_runner(cmd, tokens) is False
    assert verifier.classify_check_kind(cmd) != "behavioral"


@pytest.mark.parametrize(
    "payload",
    [
        "import pytest, sys; sys.exit(pytest.main(['tests']))",
        "import pytest, sys; raise SystemExit(pytest.main(['tests']))",
        "import pytest, sys; rc = pytest.main(['tests']); sys.exit(rc)",
        "import pytest; assert pytest.main(['tests']) == 0",
        "import pytest; sys.exit(0 if pytest.main(['tests']) == 0 else 1)",
        "import unittest; unittest.main()",
        "import unittest, sys; sys.exit(unittest.main(exit=False))",
        "import subprocess, sys; sys.exit(subprocess.call(['npm', 'test']))",
    ],
)
def test_status_propagating_runner_main_stays_behavioral(payload: str) -> None:
    cmd = f'python -c "{payload}"'
    assert verifier._embedded_test_runner(cmd, verifier._effective_command_tokens(cmd)) is True
    assert verifier.classify_check_kind(cmd) == "behavioral"


# R4 bypass counterexamples (2): `python -c` payloads are inspected with a real AST.  Text inside a
# string literal is DATA, never a runner invocation.  These commands are shell-quoted with single
# quotes so the payload can safely contain double-quoted string literals.
STRING_LITERAL_RUNNER_PAYLOADS = [
    'x = "pytest.main()"',
    'x = "unittest.main(exit=False)"',
    'print("subprocess.run([pytest], check=True)")',
    'message = "rc = pytest.main([\\"tests\\"])"',
]


@pytest.mark.parametrize("payload", STRING_LITERAL_RUNNER_PAYLOADS)
def test_string_literal_runner_mentions_are_never_behavioral(payload: str) -> None:
    assert "'" not in payload
    cmd = f"python -c '{payload}'"
    tokens = verifier._effective_command_tokens(cmd)
    assert verifier._python_dash_c_payload(tokens) == payload
    assert verifier._embedded_test_runner(cmd, tokens) is False
    assert verifier.classify_check_kind(cmd) != "behavioral"


# R4 bypass counterexamples (3): a `python -c` payload that invokes a test runner while discarding
# its exit status always exits 0, even after a failing run.  It must be vacuous BEFORE any excerpt
# test-count evidence is consulted.
DISCARDING_RUNNER_EXIT_PAYLOADS = [
    "import pytest; pytest.main(['tests'])",
    "import pytest; rc = pytest.main(['tests'])",
    "import unittest; unittest.main(exit=False)",
    "import unittest; unittest.main(exit=0)",
    "import unittest; unittest.main(exit=None)",
    "import unittest; unittest.main(exit='')",
    "import subprocess; subprocess.run(['pytest', 'tests/'])",
    "import subprocess; subprocess.run(['pytest', 'tests/'], check=False)",
    "import subprocess; subprocess.call(['pytest', 'tests/'])",
    "import subprocess; subprocess.Popen(['pytest', 'tests/'])",
    "import os; os.system('pytest tests/')",
]


@pytest.mark.parametrize("payload", DISCARDING_RUNNER_EXIT_PAYLOADS)
def test_exit_discarding_python_runner_payload_is_vacuous(payload: str) -> None:
    cmd = f'python -c "{payload}"'
    assert verifier._python_payload_discards_runner_exit(payload) is True
    assert verifier._embedded_test_runner(cmd, verifier._effective_command_tokens(cmd)) is False
    failing_excerpt = "Ran 1 test in 0.01s\n\nFAILED (failures=1)"
    assert verifier.classify_check_kind(cmd) == "vacuous"
    # A captured failing-test excerpt must NEVER rescue a command whose exit code is always 0.
    assert verifier.classify_check_kind(cmd, excerpt=failing_excerpt) == "vacuous"
    assert verifier.classify_check_kind(cmd, excerpt="10 passed") == "vacuous"
    for explicit_kind in ("behavioral", "static"):
        assert verifier.classify_check_kind(
            cmd, explicit_kind=explicit_kind, excerpt=failing_excerpt
        ) == "vacuous"


# R4: status propagation for subprocess/os.system must be AST-proven, not just text-matched.
PROPAGATING_SUBPROCESS_PAYLOADS = [
    "import subprocess; subprocess.run(['pytest', 'tests/'], check=True)",
    "import subprocess, sys; sys.exit(subprocess.run(['pytest', 'tests/']).returncode)",
    "import subprocess; result = subprocess.run(['pytest', 'tests/']); assert result.returncode == 0",
    "import subprocess, sys; sys.exit(subprocess.call(['pytest', 'tests/']))",
    "import subprocess, sys; raise SystemExit(subprocess.call(['pytest', 'tests/']))",
    "import subprocess; proc = subprocess.run(['pytest', 'tests/'])\nif proc.returncode:\n    raise SystemExit(1)",
    "import subprocess; subprocess.check_call(['pytest', 'tests/'])",
    "import subprocess; subprocess.check_output(['pytest', 'tests/'])",
    "import os, sys; sys.exit(os.system('pytest tests/'))",
]


@pytest.mark.parametrize("payload", PROPAGATING_SUBPROCESS_PAYLOADS)
def test_status_propagating_subprocess_payload_stays_behavioral(payload: str) -> None:
    cmd = f'python -c "{payload}"'
    assert verifier._python_payload_discards_runner_exit(payload) is False
    assert verifier._embedded_test_runner(cmd, verifier._effective_command_tokens(cmd)) is True
    assert verifier.classify_check_kind(cmd) == "behavioral"


@pytest.mark.parametrize(
    "payload",
    [
        "import unittest; assert unittest.main(exit=False).result.wasSuccessful()",
        "import unittest, sys\nif not unittest.main(exit=False).result.wasSuccessful():\n    sys.exit(1)",
        "import unittest, sys; result = unittest.main(exit=False); sys.exit(not result.result.wasSuccessful())",
        "import unittest, sys; sys.exit(unittest.main(exit=False))",
    ],
)
def test_checked_unittest_main_exit_false_stays_behavioral(payload: str) -> None:
    # `exit=False` is only safe when the returned result is checked and a failure still exits non-zero.
    cmd = f'python -c "{payload}"'
    assert verifier._python_payload_discards_runner_exit(payload) is False
    assert verifier._embedded_test_runner(cmd, verifier._effective_command_tokens(cmd)) is True
    assert verifier.classify_check_kind(cmd) == "behavioral"


def test_frontend_check_subprocess_run_check_true_payload_is_not_exit_discarding() -> None:
    contract = load_project_contract(REPO_ROOT)
    gates = [gate for gate in contract.verification.path_gates if gate.id == "frontend-check"]
    if not gates:
        pytest.skip("workspace contract does not define the frontend-check gate")
    gate = gates[0]
    tokens = verifier._effective_command_tokens(gate.cmd)
    payload = verifier._python_dash_c_payload(tokens)
    assert "subprocess.run" in payload and "check=True" in payload
    assert verifier._python_payload_discards_runner_exit(payload) is False
    assert verifier._embedded_test_runner(gate.cmd, tokens) is True
    assert verifier.classify_check_kind(gate.cmd) == "behavioral"
    # Dropping `check=True` from the same wrapper must be detected as exit-masking.
    unchecked_payload = payload.replace(", check=True", "")
    assert unchecked_payload != payload
    assert verifier._python_payload_discards_runner_exit(unchecked_payload) is True
    assert verifier.classify_check_kind(gate.cmd.replace(", check=True", "")) == "vacuous"


STATIC_CASES = [
    "ruff check src tests",
    "mypy src",
    "dmypy run -- src",
    "pyright src",
    "basedpyright src",
    "flake8 src",
    "pylint src",
    "black --check .",
    "isort --check-only .",
    "eslint .",
    "biome check .",
    "tsc --noEmit",
    "prettier --check .",
    "cargo check",
    "cargo clippy",
    "cargo fmt --check",
    "go vet ./...",
    "golangci-lint run",
    "shellcheck scripts/*.sh",
    "hadolint Dockerfile",
    "uv run --frozen --extra dev python -m ruff check src tests",
    "uv run mypy src",
    "poetry run mypy src",
    "npx eslint .",
    "pnpm exec tsc --noEmit",
    "python -m mypy src",
]


@pytest.mark.parametrize("cmd", STATIC_CASES)
def test_static_tools_are_recognized_through_runners(cmd: str) -> None:
    assert verifier.classify_check_kind(cmd) == "static"


BEHAVIORAL_CASES = [
    "pytest -q",
    "python -m pytest tests",
    "uv run pytest tests",
    "unittest discover",
    "python -m unittest discover",
    "nose",
    "tox",
    "nox",
    "jest",
    "vitest run",
    "mocha",
    "ava",
    "playwright test",
    "cypress run",
    "npm test",
    "npm run test",
    "pnpm test",
    "yarn test",
    "bun test",
    "cargo test",
    "go test ./...",
    "ctest",
    "dotnet test",
    "mvn test",
    "gradle test",
]


@pytest.mark.parametrize("cmd", BEHAVIORAL_CASES)
def test_test_runners_are_behavioral(cmd: str) -> None:
    assert verifier.classify_check_kind(cmd) == "behavioral"


@pytest.mark.parametrize(
    "excerpt",
    [
        "5 passed in 0.31s",
        "2 failed, 7 passed",
        "Ran 3 tests in 0.02s",
        "Tests:       3 passed, 3 total",
        "test result: ok. 4 passed; 0 failed",
        "--- PASS: TestAdd (0.00s)",
        "--- FAIL: TestAdd (0.00s)",
        "\x1b[32m1 passed\x1b[0m, \x1b[31m1 failed\x1b[0m",
    ],
)
def test_real_test_counts_in_excerpt_are_behavioral(excerpt: str) -> None:
    assert verifier.classify_check_kind("./scripts/run-suite.sh", excerpt=excerpt) == "behavioral"


@pytest.mark.parametrize("cmd", ["unit", "custom-tool --run", "", "   "])
def test_unknown_commands_are_unclassified(cmd: str) -> None:
    assert verifier.classify_check_kind(cmd) == "unclassified"


@pytest.mark.parametrize(
    "excerpt",
    [
        "Ran 0 tests in 0.000s\n\nOK",
        "no tests ran in 0.01s",
        "collected 0 items",
        "0 passed in 0.01s",
        "test result: ok. 0 passed; 0 failed; 0 ignored",
        "0 tests",
        "\x1b[32m0 passed\x1b[0m",
    ],
)
@pytest.mark.parametrize("explicit_kind", [None, "behavioral", "static"])
def test_zero_test_excerpts_are_vacuous_never_behavioral(
    excerpt: str, explicit_kind: str | None
) -> None:
    # A green run that executed ZERO tests is vacuous evidence, even if a kind was declared.
    assert verifier.classify_check_kind(
        "./scripts/run-suite.sh", explicit_kind=explicit_kind, excerpt=excerpt
    ) == "vacuous"


def test_zero_test_summary_does_not_override_a_positive_count() -> None:
    # `0 failed` alongside a real positive count is a normal green run, not a zero-test run.
    assert verifier.classify_check_kind(
        "./scripts/run-suite.sh", excerpt="1 passed; 0 failed"
    ) == "behavioral"
    assert verifier.classify_check_kind(
        "./scripts/run-suite.sh", excerpt="10 passed, 0 failed"
    ) == "behavioral"


def test_unittest_discover_with_no_matching_tests_is_vacuous() -> None:
    # `python -m unittest discover -p no_matching.py` prints `Ran 0 tests\nOK` and exits 0.
    assert verifier.classify_check_kind(
        "python -m unittest discover -p no_matching.py",
        excerpt="Ran 0 tests in 0.000s\n\nOK",
    ) == "vacuous"


@pytest.mark.parametrize("cmd", ["unit", "custom-tool --run"])
@pytest.mark.parametrize("kind", ["behavioral", "static"])
def test_explicit_kind_is_preserved_for_non_vacuous_commands(cmd: str, kind: str) -> None:
    assert verifier.classify_check_kind(cmd, explicit_kind=kind) == kind


def test_frontend_check_python_wrapper_is_behavioral_never_vacuous() -> None:
    contract = load_project_contract(REPO_ROOT)
    gates = [gate for gate in contract.verification.path_gates if gate.id == "frontend-check"]
    if not gates:
        pytest.skip("workspace contract does not define the frontend-check gate")
    gate = gates[0]
    assert "python -c" in gate.cmd and "npm" in gate.cmd and "test" in gate.cmd
    assert verifier.classify_check_kind(gate.cmd, excerpt="Tests: 3 passed, 3 total") == "behavioral"
    # Even without a captured excerpt the embedded `npm ... test` subprocess makes it behavioral.
    assert verifier.classify_check_kind(gate.cmd) == "behavioral"


# ── Vacuous checks hard-fail during verification ────────────────────────────


def test_vacuous_check_is_hard_failed_even_on_exit_zero(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda *a, **k: (0, "10 passed in 0.2s", []))
    ac = AcceptanceCriterion(
        id="unit", text="unit", check="pytest -q || true", mode="must_pass", kind="behavioral",
    )
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=[ac], contract=ProjectContract(),
    )
    (result,) = summary.checks
    assert result.kind == "vacuous"
    assert result.exit_code == 0
    assert result.passed is False
    assert summary.all_passed is False
    assert result.excerpt.endswith("[vacuous check rejected]")
    assert "10 passed" in result.excerpt


def test_execute_check_populates_detected_and_explicit_kinds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setattr(verifier, "run_trusted_check_command", lambda *a, **k: (0, "1 passed", []))
    checks = [
        AcceptanceCriterion(id="tests", text="tests", check="pytest -q", mode="must_pass"),
        AcceptanceCriterion(id="lint", text="lint", check="ruff check", mode="must_pass"),
        AcceptanceCriterion(id="custom", text="custom", check="custom-runner", mode="must_pass", kind="behavioral"),
    ]
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=checks, contract=ProjectContract(),
    )
    assert {check.id: check.kind for check in summary.checks} == {
        "tests": "behavioral",
        "lint": "static",
        "custom": "behavioral",
    }
    assert summary.all_passed is True


# ── is_clean_red_exit: crash rejection vs genuine failure ────────────────────


@pytest.mark.parametrize(
    "out",
    [
        "AssertionError: 1 != 2",
        "FAILED tests/test_x.py::test_y - AssertionError: assert 1 == 2",
        "fail",
        "--- FAIL: TestAdd (0.00s)",
    ],
)
def test_clean_red_accepts_genuine_failures(out: str) -> None:
    # The two-argument form stays supported for backward compatibility.
    assert verifier.is_clean_red_exit(1, out) is True
    assert verifier.is_clean_red_exit(1, out, cmd="pytest -q") is True


@pytest.mark.parametrize(
    "out",
    [
        "SyntaxError: invalid syntax",
        "IndentationError: unexpected indent",
        "TabError: inconsistent use of tabs and spaces",
        "ModuleNotFoundError: No module named 'missing_pkg'",
        "ImportError: cannot import name 'x'",
        "FileNotFoundError: [Errno 2] No such file or directory",
        "No module named 'missing_pkg'",
        "Cannot find module 'react' from 'App.test.tsx'",
        "pytest: command not found",
        "error: could not compile `demo`",
        "ERROR collecting tests/test_x.py",
        "usage: pytest [options]",
        "unrecognized arguments: --bogus",
    ],
)
def test_clean_red_rejects_crashes_without_an_individual_test_failure(out: str) -> None:
    assert verifier.is_clean_red_exit(1, out, cmd="pytest -q") is False


def test_clean_red_crash_marker_does_not_mask_a_real_test_failure() -> None:
    out = "SyntaxError: unrelated log noise\nFAILED tests/test_x.py::test_y - AssertionError"
    assert verifier.is_clean_red_exit(1, out, cmd="pytest -q") is True


@pytest.mark.parametrize(
    "out",
    [
        "ERROR tests/test_x.py::test_x - FileNotFoundError: [Errno 2] No such file",
        "ERROR tests/test_x.py::test_x - RuntimeError: fixture blew up",
        "ERROR tests/test_x.py::test_x - assert 1 == 2",
        "ERROR tests/test_x.py - RuntimeError: collection failed",
        "ERROR    root:test_log.py:12 captured log line, not a test id",
        "FAILED tests/test_x.py - collection failed\nERROR tests/test_x.py::test_x - RuntimeError",
    ],
)
def test_clean_red_rejects_error_lines_without_a_failed_nodeid(out: str) -> None:
    # A fixture/setup/collection `ERROR <nodeid>` is NOT an individual assertion failure: only an
    # explicit `FAILED <nodeid>` line may waive crash diagnostics.
    assert verifier.is_clean_red_exit(1, out, cmd="pytest -q") is False


def test_clean_red_accepts_error_alongside_a_real_failed_nodeid() -> None:
    out = (
        "ERROR tests/test_x.py::test_fixture - FileNotFoundError\n"
        "FAILED tests/test_x.py::test_y - AssertionError: assert 1 == 2"
    )
    assert verifier.is_clean_red_exit(1, out, cmd="pytest -q") is True


@pytest.mark.parametrize("rc", [0, 2, 3, 4, 5, 124, 126, 127, 9009])
def test_clean_red_rejects_infrastructure_and_launch_exit_codes(rc: int) -> None:
    assert verifier.is_clean_red_exit(rc, "genuine assertion failed") is False


# ── Single-task base-tree test-patch replay ─────────────────────────────────


_GIT_ENV = {
    **os.environ,
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_TERMINAL_PROMPT": "0",
}


def _git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", *args], cwd=repo, capture_output=True, text=True, encoding="utf-8",
        errors="replace", timeout=120, check=True, env=_GIT_ENV,
    )
    return completed.stdout.strip()


def _init_git_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "--template=")
    _git(repo, "config", "user.name", "P0-2 Spec")
    _git(repo, "config", "user.email", "p02@example.invalid")
    _git(repo, "config", "core.autocrlf", "false")


def _write(root: Path, rel: str, content: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _commit_all(repo: Path, message: str) -> str:
    _git(repo, "add", "--force", ".")
    _git(repo, "-c", "user.name=P0-2 Spec", "-c", "user.email=p02@example.invalid",
         "-c", "commit.gpgsign=false", "commit", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def _pytest_check(*targets: str) -> str:
    return f'"{sys.executable}" -m pytest -q -p no:cacheprovider ' + " ".join(targets)


_TEST_SRC = (
    "def add(a, b):\n    return a - b  # BUG: subtraction instead of addition\n"
)
_FIXED_SRC = "def add(a, b):\n    return a + b\n"
_TEST_FILE = (
    "import sys\nfrom pathlib import Path\n\n"
    "sys.path.insert(0, str(Path(__file__).resolve().parents[1]))\n\n"
    "from src.calc import add\n\n\n"
    "def test_add():\n    assert add(2, 3) == 5\n"
)


def _track_base_replay_temps(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    created: list[Path] = []
    real_mkdtemp = tempfile.mkdtemp

    def tracking_mkdtemp(*args: Any, **kwargs: Any) -> str:
        path = real_mkdtemp(*args, **kwargs)
        if kwargs.get("prefix") == "oh-bros-base-replay-":
            created.append(Path(path))
        return path

    monkeypatch.setattr(tempfile, "mkdtemp", tracking_mkdtemp)
    return created


def test_base_tree_replay_positive_old_red_head_green(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _write(repo, "src/calc.py", _TEST_SRC)
    base_commit = _commit_all(repo, "buggy base")
    _write(repo, "src/calc.py", _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    _commit_all(repo, "fix + regression test")

    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests/test_calc.py"), mode="red_to_green",
    )
    baseline = {
        "verify-fix": {
            "exit_code": 4,
            "failed_cases": [],
            "excerpt": "ERROR: file or directory not found: tests/test_calc.py",
        }
    }
    created = _track_base_replay_temps(monkeypatch)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        baseline_map=baseline,
        base_commit=base_commit,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert result.exit_code == 0
    assert result.kind == "behavioral"
    assert result.base_patch_replayed is True
    assert result.baseline_exit_code == 1  # the OLD production code is genuinely red under the new test
    assert result.passed is True
    assert summary.all_passed is True
    assert "[red_to_green requires failing baseline]" not in result.excerpt
    assert "[base test-patch replay did not fail cleanly]" not in result.excerpt
    assert created and all(not path.exists() for path in created)


def test_base_tree_replay_rejects_test_that_passes_on_old_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _write(repo, "src/calc.py", _TEST_SRC)
    base_commit = _commit_all(repo, "buggy base")
    _write(repo, "tests/test_vacuous.py", "def test_vacuous():\n    assert True\n")
    _commit_all(repo, "torch the regression")

    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests/test_vacuous.py"), mode="red_to_green",
    )
    baseline = {
        "verify-fix": {
            "exit_code": 4,
            "failed_cases": [],
            "excerpt": "ERROR: file or directory not found: tests/test_vacuous.py",
        }
    }
    created = _track_base_replay_temps(monkeypatch)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        baseline_map=baseline,
        base_commit=base_commit,
        changed_files=["tests/test_vacuous.py"],
    )
    (result,) = summary.checks
    assert result.exit_code == 0
    assert result.kind == "behavioral"
    assert result.base_patch_replayed is True
    assert result.baseline_exit_code == 0  # the "new" test is green on the old code: vacuous evidence
    assert result.passed is False
    assert summary.all_passed is False
    assert "[base test-patch replay did not fail cleanly]" in result.excerpt
    assert created and all(not path.exists() for path in created)


def test_frozen_overlay_replays_worker_added_test_after_restore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _write(repo, "src/calc.py", _TEST_SRC)
    _write(repo, "tests/test_existing.py", "def test_existing():\n    assert True\n")
    base_commit = _commit_all(repo, "buggy base")
    # Freeze BEFORE the worker runs: the worker-added regression test must be hidden by the
    # overlay while the candidate checks execute, and only be visible again after restore().
    freeze_dir = verifier.freeze_test_paths(
        source_root=repo,
        run_dir=tmp_path / "run",
        frozen_paths=["tests/**"],
        base_commit=base_commit,
    )
    assert freeze_dir is not None
    _write(repo, "src/calc.py", _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)

    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests"), mode="red_to_green",
    )
    baseline = {
        "verify-fix": {
            "exit_code": 4,
            "failed_cases": [],
            "excerpt": "ERROR: file or directory not found: tests/test_calc.py",
        }
    }
    created = _track_base_replay_temps(monkeypatch)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=baseline,
        base_commit=base_commit,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    assert summary.test_tampering_detected is False
    assert summary.overlay_errors == [] and summary.unrestored_artifacts == []
    assert result.exit_code == 0
    assert result.base_patch_replayed is True
    # The OLD base-tree code is red under the worker's test: the replay read the restored file.
    assert result.baseline_exit_code == 1
    assert result.passed is True
    assert summary.all_passed is True
    assert created and all(not path.exists() for path in created)


_FROZEN_BASELINE: dict[str, dict[str, object]] = {
    "verify-fix": {
        "exit_code": 4,
        "failed_cases": [],
        "excerpt": "ERROR: file or directory not found: tests/test_calc.py",
    }
}


def _frozen_overlay_fixture(tmp_path: Path, source: str) -> tuple[Path, str, Path]:
    """A repo whose `tests/**` snapshot predates the worker's source fix and added test file."""
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _write(repo, "src/calc.py", _TEST_SRC)
    _write(repo, "tests/test_existing.py", "def test_existing():\n    assert True\n")
    base_commit = _commit_all(repo, "buggy base")
    freeze_dir = verifier.freeze_test_paths(
        source_root=repo,
        run_dir=tmp_path / "run",
        frozen_paths=["tests/**"],
        base_commit=base_commit,
    )
    assert freeze_dir is not None
    _write(repo, "src/calc.py", source)
    return repo, base_commit, freeze_dir


@pytest.mark.parametrize(
    ("source", "test_rel", "test_body"),
    [
        # The fix is missing: the frozen suite is green only because the worker's test is hidden.
        (_TEST_SRC, "tests/test_calc.py", _TEST_FILE),
        # The worker's added test fails on its own, even though it is red on the old base code too.
        (_FIXED_SRC, "tests/test_bad.py", "def test_bad():\n    assert False\n"),
    ],
)
def test_frozen_overlay_rejects_candidate_that_fails_with_hidden_added_test(
    tmp_path: Path, source: str, test_rel: str, test_body: str
) -> None:
    repo, base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, source)
    _write(repo, test_rel, test_body)
    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests"), mode="red_to_green",
    )
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        base_commit=base_commit,
        changed_files=["src/calc.py", test_rel],
    )
    (result,) = summary.checks
    assert test_rel in summary.hidden_added_files
    # The frozen run itself is green; only the restored candidate run exposes the broken claim.
    assert result.kind == "behavioral"
    assert result.exit_code != 0
    assert result.passed is False
    assert result.base_patch_replayed is False
    assert summary.all_passed is False
    assert result.excerpt.endswith("[candidate failed with added regression test]")


def test_frozen_overlay_accepts_green_candidate_with_hidden_added_test(tmp_path: Path) -> None:
    repo, base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    # The check also writes an artifact: the post-restore candidate run MUST clean it up.
    command = f'{_pytest_check("tests")} && echo leaked > candidate-artifact.txt'
    check = AcceptanceCriterion(id="verify-fix", text="regression", check=command, mode="red_to_green")
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        base_commit=base_commit,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    assert result.exit_code == 0
    assert result.passed is True
    assert result.base_patch_replayed is True
    assert result.baseline_exit_code == 1  # OLD base code is red under the worker's real test
    assert "[candidate failed with added regression test]" not in result.excerpt
    assert "[base test-patch replay did not fail cleanly]" not in result.excerpt
    assert summary.all_passed is True
    assert summary.unrestored_artifacts == []
    assert not (repo / "candidate-artifact.txt").exists()
    assert not list(repo.rglob("__pycache__"))


def test_frozen_overlay_refuses_unproven_replay_without_base_commit(tmp_path: Path) -> None:
    repo, _base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests"), mode="red_to_green",
    )
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert result.passed is False
    assert result.base_patch_replayed is False
    assert summary.all_passed is False
    assert "[base test-patch replay did not fail cleanly]" in result.excerpt


def test_red_to_green_non_replay_fails_closed_preserves_marker(tmp_path: Path) -> None:
    check = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests"), mode="red_to_green",
    )
    # No hidden worker-added test and no base replay possible: the fail-closed `_execute_check`
    # verdict (green rc, no clean red baseline) must survive with its red_to_green marker.
    plain = tmp_path / "plain"
    plain.mkdir()
    _write(plain, "src/calc.py", _FIXED_SRC)
    _write(plain, "tests/test_calc.py", _TEST_FILE)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=plain,
        project_root=plain,
        checks=[check],
        contract=ProjectContract(),
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert result.exit_code == 0
    assert result.passed is False
    assert result.base_patch_replayed is False
    assert summary.all_passed is False
    assert "[red_to_green requires failing baseline]" in result.excerpt
    assert "[base test-patch replay did not fail cleanly]" not in result.excerpt

    # A hidden worker-added test whose restored candidate run is green, but with neither a clean
    # red baseline nor a base commit, must still fail closed with the replay-reject marker.
    repo, _base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path / "hidden", _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    assert result.exit_code == 0  # the restored candidate re-run (fixed code + added test) is green
    assert result.passed is False
    assert result.base_patch_replayed is False
    assert summary.all_passed is False
    assert "[base test-patch replay did not fail cleanly]" in result.excerpt


def test_base_tree_replay_requires_a_matching_regression_test_file(tmp_path: Path) -> None:
    ac = AcceptanceCriterion(id="unit", text="unit", check="pytest -q", mode="red_to_green")
    result = verifier.replay_test_patch_on_base(
        ac=ac,
        work_dir=tmp_path,
        project_root=tmp_path,
        base_commit="0" * 40,
        contract=ProjectContract(),
        changed_files=["src/calc.py", "README.md"],
    )
    assert result == (False, None, "no test files changed for base replay")


# ── Hidden added test named DIRECTLY on the check command line (pytest rc=4/5) ──────────────
# `pytest tests/test_calc.py` exits 4 while the frozen overlay hides the added file (zero tests
# execute). That is not a real failure of the frozen suite, so the post-restore candidate re-run
# must decide the verdict — while a genuine candidate failure (rc=1) must never be rescued.


def test_named_hidden_added_test_reaches_post_restore_candidate_and_base_replay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    check = AcceptanceCriterion(
        id="verify-fix",
        text="regression",
        check=_pytest_check("tests/test_calc.py"),
        mode="red_to_green",
    )
    created = _track_base_replay_temps(monkeypatch)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        base_commit=base_commit,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    assert result.kind == "behavioral"
    # The frozen run exits 4 (named file hidden); the restored candidate run is green.
    assert result.exit_code == 0
    assert result.passed is True
    assert result.base_patch_replayed is True
    assert result.baseline_exit_code == 1  # OLD base code is red under the worker's real test
    assert "[red_to_green requires failing baseline]" not in result.excerpt
    assert "[candidate failed with added regression test]" not in result.excerpt
    assert "[base test-patch replay did not fail cleanly]" not in result.excerpt
    assert summary.all_passed is True
    assert summary.newly_failed_cases == []
    assert created and all(not path.exists() for path in created)


def test_named_hidden_added_test_still_rejects_unfixed_candidate(tmp_path: Path) -> None:
    repo, base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, _TEST_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    check = AcceptanceCriterion(
        id="verify-fix",
        text="regression",
        check=_pytest_check("tests/test_calc.py"),
        mode="red_to_green",
    )
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_FROZEN_BASELINE,
        base_commit=base_commit,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    # The restored candidate run fails on the UNFIXED source: rc=1 must never be rescued.
    assert result.exit_code == 1
    assert result.passed is False
    assert result.base_patch_replayed is False
    assert summary.all_passed is False
    assert result.excerpt.endswith("[candidate failed with added regression test]")
    # The added-test failure must reach the T5 runtime ratchet.
    assert "tests/test_calc.py::test_add" in summary.newly_failed_cases


_ALREADY_RED_BASELINE: dict[str, dict[str, object]] = {
    "verify-fix": {
        "exit_code": 1,
        "failed_cases": ["tests/test_calc.py::test_add"],
        "excerpt": "FAILED tests/test_calc.py::test_add - assert 2 == 5",
    }
}


def test_named_hidden_test_passes_when_baseline_already_red_without_base_commit(
    tmp_path: Path,
) -> None:
    # No `base_commit` is available (non-Git snapshot workspace), but the trusted baseline is
    # ALREADY a clean red for this check, so the candidate-with-test run is sufficient proof.
    repo, _base_commit, freeze_dir = _frozen_overlay_fixture(tmp_path, _FIXED_SRC)
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    check = AcceptanceCriterion(
        id="verify-fix",
        text="regression",
        check=_pytest_check("tests/test_calc.py"),
        mode="red_to_green",
    )
    summary = verifier.verify_with_frozen_overlay(
        work_dir=repo,
        project_root=repo,
        checks=[check],
        contract=ProjectContract(),
        freeze_dir=freeze_dir,
        baseline_map=_ALREADY_RED_BASELINE,
        changed_files=["src/calc.py", "tests/test_calc.py"],
    )
    (result,) = summary.checks
    assert "tests/test_calc.py" in summary.hidden_added_files
    assert result.exit_code == 0
    assert result.passed is True
    assert result.base_patch_replayed is False  # no replay was required (and none was possible)
    assert "[base test-patch replay did not fail cleanly]" not in result.excerpt
    assert summary.all_passed is True


def test_base_tree_replay_activates_repo_venv_and_prefers_base_tree_imports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    _init_git_repo(repo)
    _write(repo, "src/calc.py", _TEST_SRC)
    base_commit = _commit_all(repo, "buggy base")
    _write(repo, "tests/test_calc.py", _TEST_FILE)
    venv = repo / ".venv"
    venv_bin = venv / ("Scripts" if os.name == "nt" else "bin")
    venv_bin.mkdir(parents=True)
    captured: dict[str, Any] = {}

    def fake_run(command: str, **kwargs: Any) -> tuple[int, str, list[str]]:
        captured.update(kwargs)
        captured["command"] = command
        return 1, "AssertionError: 2 != 5", ["tests/test_calc.py::test_add"]

    monkeypatch.setattr(verifier, "run_trusted_check_command", fake_run)
    ac = AcceptanceCriterion(
        id="verify-fix", text="regression", check=_pytest_check("tests/test_calc.py"), mode="red_to_green",
    )
    replayed, rc, _out = verifier.replay_test_patch_on_base(
        ac=ac,
        work_dir=repo,
        project_root=repo,
        base_commit=base_commit,
        contract=ProjectContract(),
        changed_files=["tests/test_calc.py"],
        extra_env={"CUSTOM_FLAG": "1", "PYTHONPATH": "keep-me"},
    )
    assert replayed is True
    assert rc == 1
    tree = captured["cwd"]
    assert tree != repo and not (tree / ".venv").exists()
    env = {str(key).casefold(): str(value) for key, value in captured["extra_env"].items()}
    # The repo venv is preserved so `pytest`/`uv run` launch without a cold download...
    assert env["virtual_env"] == str(venv)
    assert env["uv_project_environment"] == str(venv)
    assert env["custom_flag"] == "1"
    assert env["path"].split(os.pathsep)[0] == str(venv_bin)
    # ...but imports MUST resolve to the OLD base_commit tree, never an editable work_dir/src.
    pythonpath = env["pythonpath"].split(os.pathsep)
    assert pythonpath[:3] == [str(tree / "src"), str(tree), "keep-me"]
    assert str(repo / "src") not in pythonpath


def test_replay_env_always_disables_uv_sync(tmp_path: Path) -> None:
    # `uv run` would otherwise sync `UV_PROJECT_ENVIRONMENT` in place and plant a dangling editable
    # `.pth` for the temp replay tree inside the warm/live `.venv`.
    tree = tmp_path / "tree"
    tree.mkdir()
    env = verifier._replay_env(
        work_dir=tmp_path, project_root=tmp_path, tree=tree,
        extra_env={"UV_NO_SYNC": "0"},  # caller must never be able to re-enable the sync
    )
    folded = {key.casefold(): value for key, value in env.items()}
    assert folded["uv_no_sync"] == "1"


def test_replay_env_rejects_a_linked_worktree_venv_and_uses_the_project_venv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    work = tmp_path / "work"
    (work / ".venv" / ("Scripts" if os.name == "nt" else "bin")).mkdir(parents=True)
    project = tmp_path / "project"
    project_venv = project / ".venv"
    (project_venv / ("Scripts" if os.name == "nt" else "bin")).mkdir(parents=True)
    tree = tmp_path / "tree"
    tree.mkdir()
    monkeypatch.setattr(
        verifier,
        "is_reparse_or_symlink",
        lambda path: Path(path) == work / ".venv",
    )
    env = verifier._replay_env(work_dir=work, project_root=project, tree=tree, extra_env=None)
    folded = {key.casefold(): value for key, value in env.items()}
    assert folded["uv_no_sync"] == "1"
    # The symlinked/reparse worktree `.venv` is skipped; the real project `.venv` is used.
    assert folded["virtual_env"] == str(project_venv)
    assert folded["uv_project_environment"] == str(project_venv)
    project_bin = project_venv / ("Scripts" if os.name == "nt" else "bin")
    assert folded["path"].split(os.pathsep)[0] == str(project_bin)


def test_replay_env_never_activates_a_venv_that_is_a_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    (repo / ".venv").mkdir(parents=True)
    tree = tmp_path / "tree"
    tree.mkdir()
    monkeypatch.setattr(verifier, "is_reparse_or_symlink", lambda path: True)
    env = verifier._replay_env(work_dir=repo, project_root=repo, tree=tree, extra_env=None)
    folded = {key.casefold(): value for key, value in env.items()}
    assert folded["uv_no_sync"] == "1"
    assert "virtual_env" not in folded
    assert "uv_project_environment" not in folded


def test_safe_base_tree_extraction_skips_escaping_and_absolute_symlinks(tmp_path: Path) -> None:
    archive = tmp_path / "base.tar"
    with tarfile.open(archive, "w") as tar:
        payload = b"def add(a, b):\n    return a - b\n"
        regular = tarfile.TarInfo("src/calc.py")
        regular.size = len(payload)
        tar.addfile(regular, io.BytesIO(payload))
        escaping = tarfile.TarInfo("escape")
        escaping.type = tarfile.SYMTYPE
        escaping.linkname = "../../outside"
        tar.addfile(escaping)
        absolute = tarfile.TarInfo("absolute")
        absolute.type = tarfile.SYMTYPE
        absolute.linkname = "/etc/passwd"
        tar.addfile(absolute)
        traversal = tarfile.TarInfo("../evil.txt")
        traversal.size = 4
        tar.addfile(traversal, io.BytesIO(b"evil"))
        safe = tarfile.TarInfo("tests/test_link.py")
        safe.type = tarfile.SYMTYPE
        safe.linkname = "../src/calc.py"
        tar.addfile(safe)
    tree = tmp_path / "tree"
    tree.mkdir()
    with tarfile.open(archive, "r:") as tar:
        verifier._extract_base_tree_safely(tar, tree)
    # Extraction completes (no crash) and safe members survive; escaping/absolute links are skipped.
    assert (tree / "src" / "calc.py").read_bytes() == b"def add(a, b):\n    return a - b\n"
    assert not (tree / "escape").exists()
    assert not (tree / "absolute").exists()
    assert not (tree / "evil.txt").exists()
    assert not (tmp_path / "evil.txt").exists()
    assert not (tmp_path / "outside").exists()


# ── merge_effective_checks: project kinds are forwarded, never dropped ──────


def test_merge_effective_checks_forwards_frozen_and_gate_kinds() -> None:
    contract = ProjectContract.model_validate(
        {
            "verification": {
                "frozen_checks": [
                    {"id": "spec-unit", "cmd": "pytest -q", "kind": "behavioral"},
                ],
                "path_gates": [
                    {"id": "lint", "cmd": "ruff check", "paths": ["src/**"], "kind": "static"},
                ],
            }
        }
    )
    merged, _frozen = verifier.merge_effective_checks([], contract, scope_paths=["src/app.py"])
    assert {ac.id: ac.kind for ac in merged} == {"spec-unit": "behavioral", "lint": "static"}


def test_merge_effective_checks_preserves_brief_kind_and_fills_a_missing_one() -> None:
    contract = ProjectContract.model_validate(
        {
            "verification": {
                "frozen_checks": [
                    {"id": "unit", "cmd": "pytest -q", "kind": "behavioral"},
                    {"id": "probe", "cmd": "custom-runner", "kind": "behavioral"},
                ],
            }
        }
    )
    brief = [
        AcceptanceCriterion(id="unit", text="unit", check="pytest -q", kind="behavioral"),
        # A brief check with no kind picks up the project's explicit kind on dedupe.
        AcceptanceCriterion(id="probe", text="probe", check="custom-runner"),
    ]
    merged, _frozen = verifier.merge_effective_checks(brief, contract)
    assert {ac.id: ac.kind for ac in merged} == {"unit": "behavioral", "probe": "behavioral"}


@pytest.mark.parametrize("source", ["frozen", "gate"])
def test_merge_effective_checks_rejects_conflicting_kinds(source: str) -> None:
    conflict = {"id": "unit", "cmd": "pytest -q", "kind": "static"}
    contract = ProjectContract.model_validate(
        {
            "verification": {
                "frozen_checks": [conflict] if source == "frozen" else [
                    {"id": "unit", "cmd": "pytest -q"}
                ],
                "path_gates": [{**conflict, "paths": ["src/**"]}] if source == "gate" else [],
            }
        }
    )
    brief = [AcceptanceCriterion(id="unit", text="unit", check="pytest -q", kind="behavioral")]
    with pytest.raises(ValueError, match=r"^project_check_id_conflict: unit$"):
        verifier.merge_effective_checks(brief, contract, scope_paths=["src/app.py"])


# ── Ledger accept-gate evidence (regression guard, vacuous, refactor pin) ───


def _make_ac(
    ac_id: str, check: str, mode: str | None = None, kind: str | None = None
) -> AcceptanceCriterion:
    payload: dict[str, Any] = {"id": ac_id, "text": ac_id, "check": check}
    if mode is not None:
        payload["mode"] = mode
    if kind is not None:
        payload["kind"] = kind
    return AcceptanceCriterion.model_validate(payload)


def _make_check(
    check_id: str,
    *,
    cmd: str,
    exit_code: int = 0,
    passed: bool = True,
    mode: str | None = None,
    excerpt: str = "",
    kind: str = "",
) -> VerificationCheckResult:
    payload: dict[str, Any] = {
        "id": check_id,
        "cmd": cmd,
        "exit_code": exit_code,
        "passed": passed,
        "excerpt": excerpt,
        "kind": kind,
    }
    if mode is not None:
        payload["mode"] = mode
    return VerificationCheckResult.model_validate(payload)


def _prepare(
    ledger: Ledger,
    repo: Path,
    request_id: str,
    *,
    task_profile: str | None = None,
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
    write_scope: list[str] | None = None,
) -> dict[str, Any]:
    brief = TaskBrief(
        goal=f"goal {request_id}",
        access=AccessMode.WRITE,
        write_scope=list(write_scope or ["src/app.py"]),
        task_profile=task_profile,
        acceptance_criteria=list(acceptance_criteria or []),
    )
    row, created = ledger.prepare_task(
        run_id=RUN,
        request_id=request_id,
        project_root=str(repo),
        brief=brief,
        agent_id="codex",
        family="openai",
        model=None,
        effort=None,
    )
    assert created is True
    return row


def _commit(
    ledger: Ledger,
    task_id: str,
    *,
    diff_files: list[str] | None = None,
    untracked_files: list[str] | None = None,
    checks: list[VerificationCheckResult] | None = None,
    matched_ratchet_triggers: list[str] | None = None,
    ratchet_events: list[dict[str, Any]] | None = None,
) -> None:
    attempt, slot = ledger.claim_task_attempt(
        task_id=task_id, account_key=f"acct-{task_id}", pid=os.getpid(),
    )
    observed: dict[str, Any] = {
        "agent_id": "codex",
        "family": "openai",
        "cwd": ".",
        "exit_code": 0,
        "duration_s": 0.1,
        "diff_files": list(diff_files or []),
        "untracked_files": list(untracked_files or []),
        "checks": [check.model_dump(mode="json") for check in (checks or [])],
    }
    if matched_ratchet_triggers is not None:
        observed["matched_ratchet_triggers"] = list(matched_ratchet_triggers)
    if ratchet_events is not None:
        observed["ratchet_events"] = list(ratchet_events)
    result = TaskExecutionResult(
        run_id=RUN,
        task_id=task_id,
        attempt=attempt,
        state=TaskState.SUCCEEDED,
        claimed=ClaimedReport(status="done", summary="ok"),
        observed=ObservedReport.model_validate(observed),
    )
    assert ledger.commit_attempt_result(result=result, slot_id=slot)


def _accept(ledger: Ledger, task_id: str) -> dict[str, Any]:
    task = ledger.get_task(task_id)
    assert task is not None
    return ledger.record_decision(
        run_id=RUN, task_id=task_id, expected_revision=int(task["revision"]), decision=DecisionKind.ACCEPT,
    )


@pytest.mark.parametrize("config_file", ["pyproject.toml", ".oh-bros.yaml"])
def test_bugfix_regression_guard_rejects_config_only_edits(tmp_path: Path, config_file: str) -> None:
    ledger = Ledger(tmp_path / "config_guard.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, f"bf-{config_file}", task_profile="bugfix",
        acceptance_criteria=[_make_ac("lint", "ruff check")], write_scope=["src/bug1.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/bug1.py", config_file],
        checks=[_make_check("lint", cmd="ruff check")],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _accept(ledger, task_id)


def test_bugfix_guard_rejects_spec_prefixed_static_check(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "spec_static.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "bf-spec-lint", task_profile="bugfix",
        acceptance_criteria=[_make_ac("spec-lint", "ruff check")], write_scope=["src/bug2.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/bug2.py"],
        checks=[_make_check("spec-lint", cmd="ruff check")],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard"):
        _accept(ledger, task_id)


@pytest.mark.parametrize(
    ("ac", "check"),
    [
        # A static `red_to_green` check proves nothing about behavior.
        (_make_ac("verify-fix", "ruff check", mode="red_to_green"),
         _make_check("verify-fix", cmd="ruff check", mode="red_to_green")),
        # An unclassified `red_to_green` command (e.g. a build/compile wrapper) is not behavioral.
        (_make_ac("verify-fix", "compile-all", mode="red_to_green"),
         _make_check("verify-fix", cmd="compile-all", mode="red_to_green")),
        # A static `spec*` check is not regression evidence.
        (_make_ac("spec-lint", "ruff check"),
         _make_check("spec-lint", cmd="ruff check")),
        # A `spec*` command that cannot be classified as a test runner is not regression evidence.
        (_make_ac("spec-compile", "compile-all"),
         _make_check("spec-compile", cmd="compile-all")),
        # `Ran 0 tests` / `OK` with rc=0 is vacuous, never behavioral regression evidence.
        (_make_ac("spec-verify", "python -m unittest discover -p no_matching.py"),
         _make_check(
             "spec-verify",
             cmd="python -m unittest discover -p no_matching.py",
             excerpt="Ran 0 tests in 0.000s\n\nOK",
         )),
    ],
)
def test_bugfix_guard_rejects_non_behavioral_regression_evidence(
    tmp_path: Path, ac: AcceptanceCriterion, check: VerificationCheckResult
) -> None:
    ledger = Ledger(tmp_path / "non_behavioral_guard.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, f"bf-{ac.id}", task_profile="bugfix",
        acceptance_criteria=[ac], write_scope=["src/bug_non_behavioral.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/bug_non_behavioral.py"],
        checks=[check],
    )
    with pytest.raises(ConflictError, match="missing_regression_guard|vacuous_check"):
        _accept(ledger, task_id)


@pytest.mark.parametrize(
    ("ac", "check"),
    [
        (_make_ac("verify-fix", "pytest -q", mode="red_to_green"),
         _make_check("verify-fix", cmd="pytest -q", mode="red_to_green", excerpt="2 passed")),
        (_make_ac("spec-verify", "pytest -q"),
         _make_check("spec-verify", cmd="pytest -q", excerpt="2 passed")),
    ],
)
def test_bugfix_guard_admits_behavioral_regression_evidence(
    tmp_path: Path, ac: AcceptanceCriterion, check: VerificationCheckResult
) -> None:
    ledger = Ledger(tmp_path / "behavioral_guard.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, f"bf-ok-{ac.id}", task_profile="bugfix",
        acceptance_criteria=[ac], write_scope=["src/bug_behavioral.py"],
    )
    task_id = str(row["task_id"])
    _commit(ledger, task_id, diff_files=["src/bug_behavioral.py"], checks=[check])
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value


def test_vacuous_observed_check_blocks_accept(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "vacuous_accept.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "vacuous-check", acceptance_criteria=[_make_ac("unit", "pytest -q")],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/app.py"],
        checks=[_make_check("unit", cmd="pytest -q || true", excerpt="3 passed")],
    )
    with pytest.raises(ConflictError, match="vacuous_check"):
        _accept(ledger, task_id)


def test_refactor_declared_behavioral_kind_rescues_custom_command(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_declared_kind.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "refactor-declared-kind", task_profile="refactor",
        acceptance_criteria=[_make_ac("probe", "custom-runner", kind="behavioral")],
        write_scope=["src/ref.py"],
    )
    task_id = str(row["task_id"])
    # `kind` is deliberately omitted from the stored observed JSON: the brief's explicit
    # `AcceptanceCriterion.kind="behavioral"` must still satisfy the C9 pin.
    _commit(
        ledger, task_id,
        diff_files=["src/ref.py"],
        checks=[_make_check("probe", cmd="custom-runner")],
    )
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value


def test_declared_behavioral_kind_cannot_rescue_a_vacuous_command(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "vacuous_declared_kind.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "vacuous-declared-kind",
        acceptance_criteria=[_make_ac("unit", "pytest -q || true", kind="behavioral")],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/app.py"],
        checks=[_make_check("unit", cmd="pytest -q || true", excerpt="3 passed")],
    )
    with pytest.raises(ConflictError, match="vacuous_check"):
        _accept(ledger, task_id)



def test_refactor_static_only_check_is_blocked(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_static.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "refactor-static", task_profile="refactor",
        acceptance_criteria=[_make_ac("lint", "ruff check")], write_scope=["src/ref.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/ref.py"],
        checks=[_make_check("lint", cmd="ruff check")],
    )
    with pytest.raises(ConflictError, match="refactor_missing_behavioral_pin"):
        _accept(ledger, task_id)


def test_refactor_a5_trigger_is_blocked(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_a5.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "refactor-a5", task_profile="refactoring",
        acceptance_criteria=[_make_ac("unit", "pytest -q")], write_scope=["src/ref.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/ref.py"],
        checks=[_make_check("unit", cmd="pytest -q", excerpt="4 passed")],
        matched_ratchet_triggers=["A5"],
    )
    with pytest.raises(ConflictError, match="refactor_test_weakening_a5"):
        _accept(ledger, task_id)


def test_refactor_green_behavioral_pin_without_test_edits_is_accepted(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_ok.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "refactor-ok", task_profile="refactor",
        acceptance_criteria=[_make_ac("unit", "pytest -q")], write_scope=["src/ref.py"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/ref.py"],
        checks=[_make_check("unit", cmd="pytest -q", excerpt="5 passed")],
        ratchet_events=[{"trigger_id": "T2", "detail": "diff size"}],
    )
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value


def test_refactor_doc_only_change_needs_no_behavioral_pin(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_docs.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(ledger, repo, "refactor-doc", task_profile="refactor", write_scope=["docs/**"])
    task_id = str(row["task_id"])
    _commit(ledger, task_id, diff_files=["docs/design.md"])
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value


def test_refactor_source_change_without_checks_is_blocked(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "refactor_no_checks.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(ledger, repo, "refactor-no-checks", task_profile="refactor", write_scope=["src/ref.py"])
    task_id = str(row["task_id"])
    _commit(ledger, task_id, diff_files=["src/ref.py"])
    with pytest.raises(ConflictError, match="refactor_missing_behavioral_pin"):
        _accept(ledger, task_id)


def test_evaluate_refactor_behavioral_pin_contract() -> None:
    green_behavioral = VerificationCheckResult(
        id="unit", cmd="pytest -q", exit_code=0, passed=True, excerpt="2 passed",
    )
    green_static = VerificationCheckResult(id="lint", cmd="ruff check", exit_code=0, passed=True)
    stored_behavioral = VerificationCheckResult(
        id="probe", cmd="custom-runner", exit_code=0, passed=True, kind="behavioral",
    )
    assert verifier.evaluate_refactor_behavioral_pin([green_behavioral]) == (True, "")
    assert verifier.evaluate_refactor_behavioral_pin([stored_behavioral]) == (True, "")
    assert verifier.evaluate_refactor_behavioral_pin(
        [{"id": "unit", "cmd": "pytest -q", "exit_code": 0, "passed": True}]
    ) == (True, "")
    assert verifier.evaluate_refactor_behavioral_pin([green_static]) == (
        False, "refactor_missing_behavioral_pin",
    )
    assert verifier.evaluate_refactor_behavioral_pin([green_behavioral], a5_triggered=True) == (
        False, "refactor_test_weakening_a5",
    )
    failing = VerificationCheckResult(id="unit", cmd="pytest -q", exit_code=1, passed=True)
    assert verifier.evaluate_refactor_behavioral_pin([failing]) == (
        False, "refactor_missing_behavioral_pin",
    )
    # An unclassified stored kind defers to the caller's declared kind, while vacuous still wins
    # and the two-argument form stays backward compatible.
    unclassified = VerificationCheckResult(id="probe", cmd="custom-runner", exit_code=0, passed=True)
    assert verifier.evaluate_refactor_behavioral_pin([unclassified]) == (
        False, "refactor_missing_behavioral_pin",
    )
    assert verifier.evaluate_refactor_behavioral_pin(
        [unclassified], explicit_kinds={"probe": "behavioral"}
    ) == (True, "")
    masked = VerificationCheckResult(
        id="probe", cmd="pytest -q || true", exit_code=0, passed=True, excerpt="3 passed",
    )
    assert verifier.evaluate_refactor_behavioral_pin(
        [masked], explicit_kinds={"probe": "behavioral"}
    ) == (False, "refactor_missing_behavioral_pin")


@pytest.mark.parametrize("cmd", ["pytest || true", "pytest --collect-only", "pytest --version"])
def test_evaluate_refactor_behavioral_pin_rejects_vacuous_stored_behavioral(cmd: str) -> None:
    # Vacuous-first invariant: a STORED `kind="behavioral"` cannot rescue an exit-masked or
    # zero-test command, even with a convincing captured excerpt.
    stored_behavioral = VerificationCheckResult(
        id="probe", cmd=cmd, exit_code=0, passed=True, excerpt="7 passed", kind="behavioral",
    )
    assert verifier.evaluate_refactor_behavioral_pin([stored_behavioral]) == (
        False,
        "refactor_missing_behavioral_pin",
    )
    # A non-vacuous stored behavioral kind is still honoured (no regression for custom runners).
    custom = VerificationCheckResult(
        id="probe", cmd="custom-runner", exit_code=0, passed=True, kind="behavioral",
    )
    assert verifier.evaluate_refactor_behavioral_pin([custom]) == (True, "")


@pytest.mark.parametrize(
    "excerpt",
    ["Ran 0 tests in 0.000s\n\nOK", "no tests ran", "collected 0 items", "0 passed", "0 tests"],
)
def test_evaluate_refactor_behavioral_pin_rejects_legacy_zero_test_excerpt(excerpt: str) -> None:
    # A green `unittest discover -p no_matching.py` run executes ZERO tests: when the observed check
    # carries NO stored kind (legacy/manual dict), the truncated excerpt is the only evidence and the
    # C9 refactor pin must reject it.
    zero = VerificationCheckResult(
        id="unit",
        cmd="python -m unittest discover -p no_matching.py",
        exit_code=0,
        passed=True,
        excerpt=excerpt,
        kind="",
    )
    assert verifier.evaluate_refactor_behavioral_pin([zero]) == (
        False,
        "refactor_missing_behavioral_pin",
    )
    # A genuine positive count in the same excerpt still satisfies the pin.
    real = zero.model_copy(update={"excerpt": f"{excerpt}\n1 passed"})
    assert verifier.evaluate_refactor_behavioral_pin([real]) == (True, "")


def test_rust_cargo_test_doc_test_tail_keeps_stored_behavioral_green(tmp_path: Path) -> None:
    # A real green Rust `cargo test` run persists only `out[-300:]`; when the 10 unit tests pass but
    # the tail is the `Doc-tests` summary (`running 0 tests` / `0 passed`), the stored kind was still
    # classified against the FULL stdout and must not be downgraded to vacuous.
    rust_tail = (
        "Doc-tests oh_bros\n\nrunning 0 tests\n\n"
        "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n"
    )
    excerpt = rust_tail.rjust(300)[-300:]
    assert "running 0 tests" in excerpt and "0 passed" in excerpt

    ledger = Ledger(tmp_path / "rust_doc_tail.db")
    repo = tmp_path / "repo"
    repo.mkdir()
    row = _prepare(
        ledger, repo, "rust-doc-tail",
        acceptance_criteria=[_make_ac("unit", "cargo test")], write_scope=["src/lib.rs"],
    )
    task_id = str(row["task_id"])
    _commit(
        ledger, task_id,
        diff_files=["src/lib.rs"],
        checks=[_make_check("unit", cmd="cargo test", excerpt=excerpt, kind="behavioral")],
    )
    assert _accept(ledger, task_id)["state"] == TaskState.ACCEPTED.value

    stored_behavioral = VerificationCheckResult(
        id="unit", cmd="cargo test", exit_code=0, passed=True, excerpt=excerpt, kind="behavioral",
    )
    assert verifier.evaluate_refactor_behavioral_pin([stored_behavioral]) == (True, "")
    # Legacy (no stored kind) still trusts the excerpt, and a stored vacuous kind always loses.
    legacy = stored_behavioral.model_copy(
        update={"kind": "", "excerpt": "Ran 0 tests in 0.000s\n\nOK"}
    )
    assert verifier.evaluate_refactor_behavioral_pin([legacy]) == (
        False,
        "refactor_missing_behavioral_pin",
    )
    stored_vacuous = stored_behavioral.model_copy(update={"kind": "vacuous"})
    assert verifier.evaluate_refactor_behavioral_pin([stored_vacuous]) == (
        False,
        "refactor_missing_behavioral_pin",
    )


# ── native_verify: base-tree replay context forwarding ──────────────────────


def test_native_verify_forwards_base_replay_context(repo: Path, db: Ledger, monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros import native_verify
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    brief = TaskBrief(
        goal="fix amount",
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
        task_profile="bugfix",
    )
    row, _ = db.prepare_task(
        run_id="r-p0-2-native",
        request_id="p0-2-native",
        project_root=str(repo),
        brief=brief,
        agent_id="native:self",
        family="google",
        model=None,
        effort=None,
    )
    run_row = db.get_run("r-p0-2-native")
    assert run_row is not None
    prepared = native_verify.prepare_native_write_workspace(row, run_row, brief, ledger=db, paths=paths)
    work = Path(prepared["worktree_path"])
    (work / "pkg" / "amount.py").write_text("amount = 2\n", encoding="utf-8")
    captured: dict[str, Any] = {}

    def fake_verify(**kwargs: Any) -> verifier.VerificationSummary:
        captured.update(kwargs)
        return verifier.VerificationSummary(all_passed=True)

    monkeypatch.setattr(native_verify, "verify_with_frozen_overlay", fake_verify)
    fresh = db.get_task(str(row["task_id"]))
    assert fresh is not None
    state, _obs = native_verify.verify_native_write_submission(
        fresh,
        db.get_run("r-p0-2-native"),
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
    assert captured["base_commit"] == fresh["base_commit_used"]
    assert captured["base_commit"]
    assert captured["task_profile"] == "bugfix"
    assert captured["changed_files"] == ["pkg/amount.py"]
