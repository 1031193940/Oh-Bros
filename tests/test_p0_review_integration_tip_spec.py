from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest

from oh_bros.contracts import TaskBrief, TaskRole
from oh_bros.workspace import snapshot_evidence


@pytest.mark.parametrize(
    ("target", "returncode", "stdout", "expected"),
    [
        ("integration", 0, "a" * 40 + "\n", "a" * 40),
        (" integration ", 0, "b" * 40 + "\n", "b" * 40),
        ("integration", 1, "", None),
        ("integration", 0, " \n", None),
    ],
)
def test_integration_review_without_dependencies_resolves_branch_tip(
    monkeypatch: pytest.MonkeyPatch, target: str, returncode: int, stdout: str, expected: str | None
) -> None:
    brief = TaskBrief(goal="Review", role=TaskRole.VERIFY_REVIEW, review_target=target, depends_on=[])
    run_git = Mock(return_value=CompletedProcess([], returncode, stdout=stdout))
    monkeypatch.setattr(snapshot_evidence, "_run_git", run_git)
    toplevel = Path("project")
    run_row = {"integration_branch": "integration/run"}

    assert snapshot_evidence._integrated_upstream_tip(Mock(), run_row, brief, toplevel) == expected
    run_git.assert_called_once_with(
        toplevel, ["rev-parse", "--verify", "--quiet", "refs/heads/integration/run^{commit}"]
    )


@pytest.mark.parametrize(
    ("role", "target", "run_row"),
    [
        (TaskRole.VERIFY_REVIEW, "integration", {}),
        (TaskRole.VERIFY_REVIEW, "integration", {"integration_branch": None}),
        (TaskRole.VERIFY_REVIEW, "integration", {"integration_branch": ""}),
        (TaskRole.EXPLORE, "integration", {"integration_branch": "integration/run"}),
        (TaskRole.VERIFY_REVIEW, "workspace_diff", {"integration_branch": "integration/run"}),
        (TaskRole.VERIFY_REVIEW, "t-123", {"integration_branch": "integration/run"}),
    ],
)
def test_no_tip_without_dependencies_or_applicable_integration_review(
    monkeypatch: pytest.MonkeyPatch, role: TaskRole, target: str, run_row: dict[str, str | None]
) -> None:
    brief = TaskBrief(goal="Inspect", role=role, review_target=target, depends_on=[])
    run_git = Mock()
    monkeypatch.setattr(snapshot_evidence, "_run_git", run_git)

    assert snapshot_evidence._integrated_upstream_tip(Mock(), run_row, brief, Path("project")) is None
    run_git.assert_not_called()
