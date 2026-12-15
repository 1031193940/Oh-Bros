"""P0-5 AC validation plus P1 breaker projection, triage S5, and O(1) P4 baseline."""

from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

import test_wave2b_integrator_mcp_spec as harness
from oh_bros import mcp_server
from oh_bros.contracts import (
    AccessMode,
    BreakerState,
    CircuitBreakerRecord,
    FailureKind,
    RiskLevel,
    TaskBrief,
)
from oh_bros.paths import resolve_paths
from oh_bros.quality.baseline import baseline_identity, tree_fingerprint
from oh_bros.routing.circuit_breaker import (
    breaker_exclusive_agent_id,
    breaker_remediation_hint,
    project_breaker_record,
    project_breakers_for_display,
)
from oh_bros.routing.triage import triage_task_brief
from oh_bros.storage.artifacts import _TRIMMABLE_KEYS, cap_mcp_json
from oh_bros.storage.mission_view import render_mission_markdown
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.task_ops import EXPECTED_AC_ITEM_SCHEMA, _parse_acceptance_criteria
from oh_bros.workspace.perforce import P4WorkspaceInfo


@pytest.fixture(name="repo")
def _repo_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    return harness.repo.__wrapped__(tmp_path, monkeypatch)  # type: ignore[attr-defined]


def _open_record(key: str, *, cooldown_until: str, remediation: str = "") -> CircuitBreakerRecord:
    return CircuitBreakerRecord(
        key=key,
        state=BreakerState.OPEN,
        failure_kind=FailureKind.RATE_LIMITED,
        reason="quota window",
        remediation=remediation,
        opened_at="2026-01-01T00:00:00+00:00",
        cooldown_until=cooldown_until,
    )


def test_project_breakers_elapsed_open_is_half_open_without_sqlite_mutation(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "breakers.sqlite")
    past = (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat()
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    elapsed = _open_record("mode:writer:1.0:write", cooldown_until=past)
    still_open = _open_record("channel:openai:default", cooldown_until=future)
    ledger.save_breaker(elapsed)
    ledger.save_breaker(still_open)

    projected = project_breaker_record(elapsed)
    assert projected["state"] == BreakerState.HALF_OPEN.value
    assert ledger.get_breaker(elapsed.key) is not None
    assert ledger.get_breaker(elapsed.key).state == BreakerState.OPEN

    active, disabled = project_breakers_for_display(ledger.list_breakers())
    states = {item["key"]: item["state"] for item in active}
    assert states["mode:writer:1.0:write"] == BreakerState.HALF_OPEN.value
    assert states["channel:openai:default"] == BreakerState.OPEN.value
    assert disabled == []
    assert {record.state for record in ledger.list_breakers()} == {BreakerState.OPEN}


def test_disabled_exclusive_breakers_are_separated() -> None:
    now = datetime(2026, 6, 1, tzinfo=timezone.utc)
    records = [
        _open_record("mode:codex:1:write", cooldown_until=(now + timedelta(hours=1)).isoformat()),
        _open_record("liveness:codex:1:default:high", cooldown_until=(now + timedelta(hours=1)).isoformat()),
        _open_record("mode:writer:1:write", cooldown_until=(now + timedelta(hours=1)).isoformat()),
        _open_record("account:openai:default", cooldown_until=(now + timedelta(hours=1)).isoformat()),
    ]
    active, disabled = project_breakers_for_display(records, disabled_agents=("codex",), now=now)
    assert {item["key"] for item in disabled} == {
        "mode:codex:1:write",
        "liveness:codex:1:default:high",
    }
    assert {item["key"] for item in active} == {"mode:writer:1:write", "account:openai:default"}
    assert breaker_exclusive_agent_id("mode:codex:1:write") == "codex"
    assert breaker_exclusive_agent_id("account:openai:default") is None
    assert "quota" in breaker_remediation_hint(records[0]).lower() or breaker_remediation_hint(records[0])


def test_mission_markdown_splits_disabled_informational_alerts() -> None:
    now = datetime.now(timezone.utc)
    breakers = [
        _open_record("mode:codex:1:write", cooldown_until=(now + timedelta(hours=1)).isoformat()).model_dump(mode="json"),
        _open_record("channel:openai:default", cooldown_until=(now - timedelta(seconds=1)).isoformat()).model_dump(mode="json"),
    ]
    markdown = render_mission_markdown(
        run={"run_id": "r-breakers", "objective": "show alerts", "project_root": "/project"},
        tasks=[],
        breakers=breakers,
        disabled_agents=["codex"],
    )
    assert "## 4. Active Agent Alerts / Circuit Breakers" in markdown
    assert "`channel:openai:default`" in markdown
    assert "`half_open`" in markdown
    assert "### Disabled Agents (Informational)" in markdown
    assert "`mode:codex:1:write`" in markdown
    active_section, _, disabled_section = markdown.partition("### Disabled Agents (Informational)")
    assert "`mode:codex:1:write`" not in active_section
    assert "`channel:openai:default`" not in disabled_section


def test_parse_acceptance_criteria_preserves_kind_and_rejects_aliases() -> None:
    parsed, err = _parse_acceptance_criteria([
        {"id": "AC1", "text": "green", "check": "pytest -q", "mode": "must_pass", "kind": "behavioral"},
    ])
    assert err is None
    assert parsed[0].kind == "behavioral"
    assert parsed[0].check == "pytest -q"

    for alias in ("verify", "verify_cmd", "cmd", "command"):
        models, error = _parse_acceptance_criteria([{"id": "AC1", "text": "x", alias: "echo ok"}])
        assert models == []
        assert error is not None
        assert "check" in error
        assert "id" in error and "text" in error and "mode" in error and "kind" in error
        assert "expected_item_schema" in error


def test_prepare_and_dag_reject_alias_keys_with_schema_guidance(repo: Path) -> None:
    denied = json.loads(mcp_server.oh_bros_prepare(
        "r-ac", "alias", str(repo), "reject alias",
        access="write", agent="writer", write_scope=["value.txt"],
        acceptance_criteria=[{"id": "AC1", "text": "green", "verify_cmd": "echo ok"}],
    ))
    assert denied["ok"] is False
    assert "verify_cmd" in denied["error"]
    assert denied["expected_item_schema"] == EXPECTED_AC_ITEM_SCHEMA
    assert "check" in denied["error"]

    dag = json.loads(mcp_server.oh_bros_prepare_dag(
        "r-ac-dag", str(repo), "reject dag alias",
        slices=[{
            "slice_id": "one", "goal": "one", "access": "read_only", "write_scope": [],
            "acceptance_criteria": [{"id": "AC1", "text": "green", "cmd": "echo ok"}],
        }],
    ))
    assert dag["ok"] is False
    assert "cmd" in dag["error"]
    assert dag["expected_item_schema"]["check"] == EXPECTED_AC_ITEM_SCHEMA["check"]


def test_prepare_preserves_kind_and_missing_checks_include_schema(repo: Path) -> None:
    ok = json.loads(mcp_server.oh_bros_prepare(
        "r-kind", "keep-kind", str(repo), "keep kind",
        access="write", agent="writer", write_scope=["value.txt"], risk="low",
        acceptance_criteria=[{
            "id": "AC1", "text": "green", "check": harness.VERIFY, "mode": "must_pass", "kind": "static",
        }],
    ))
    assert ok["ok"] is True, ok
    brief = TaskBrief.model_validate_json(Ledger(resolve_paths().db_path).get_task(ok["task_id"])["brief_json"])
    assert brief.acceptance_criteria[0].kind == "static"

    missing = json.loads(mcp_server.oh_bros_prepare(
        "r-kind-missing", "no-check", str(repo), "missing check",
        access="write", agent="writer", write_scope=["value.txt"], risk="medium",
        acceptance_criteria=[{"id": "AC1", "text": "no command"}],
    ))
    assert missing["ok"] is False
    assert missing["error"] == "missing_verification_checks"
    assert missing["expected_item_schema"]["check"]
    assert "check" in missing["detail"]


def test_status_projects_disabled_breakers_separately(repo: Path) -> None:
    paths = resolve_paths()
    (paths.config_dir / "preferences.yaml").write_text(
        yaml.safe_dump({"disabled_agents": ["codex"]}), encoding="utf-8",
    )
    ledger = Ledger(paths.db_path)
    ledger.ensure_run("r-status", str(repo), objective="status breakers")
    now = datetime.now(timezone.utc)
    ledger.save_breaker(_open_record(
        "mode:codex:1:write", cooldown_until=(now + timedelta(hours=1)).isoformat(),
    ))
    ledger.save_breaker(_open_record(
        "channel:openai:default", cooldown_until=(now - timedelta(seconds=2)).isoformat(),
    ))

    status = json.loads(mcp_server.oh_bros_status("r-status"))
    assert status["ok"] is True
    assert sorted(status["active_breakers"], key=lambda item: item["key"]) == [
        {"key": "channel:openai:default", "state": "half_open", "kind": "rate_limited"},
    ]
    assert sorted(status["disabled_breakers"], key=lambda item: item["key"]) == [
        {"key": "mode:codex:1:write", "state": "open", "kind": "rate_limited"},
    ]
    mission = Path(status["mission_ref"]).read_text(encoding="utf-8")
    assert "### Disabled Agents (Informational)" in mission
    stored = {record.key: record.state for record in ledger.list_breakers()}
    assert stored["channel:openai:default"] == BreakerState.OPEN


def test_s5_requires_nonempty_acceptance_check() -> None:
    empty_check = TaskBrief(
        goal="Adjust a label",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
        acceptance_criteria=[{"id": "AC1", "text": "looks done", "check": "   "}],
    )
    result = triage_task_brief(empty_check)
    assert "S5" in {signal.signal_id for signal in result.signals}

    with_check = TaskBrief(
        goal="Adjust a label",
        risk=RiskLevel.LOW,
        access=AccessMode.WRITE,
        write_scope=["pkg/amount.py"],
        acceptance_criteria=[{"id": "AC1", "text": "looks done", "check": "echo ok"}],
    )
    clean = triage_task_brief(with_check)
    assert "S5" not in {signal.signal_id for signal in clean.signals}


def test_tree_fingerprint_prunes_extra_excludes(tmp_path: Path) -> None:
    root = tmp_path / "tree"
    (root / "keep").mkdir(parents=True)
    (root / "skip").mkdir()
    (root / "keep" / "a.txt").write_text("keep\n", encoding="utf-8")
    (root / "skip" / "b.txt").write_text("skip-v1\n", encoding="utf-8")
    first = tree_fingerprint(root, extra_excludes=["skip"])
    (root / "skip" / "b.txt").write_text("skip-v2\n", encoding="utf-8")
    assert tree_fingerprint(root, extra_excludes=["skip"]) == first
    (root / "keep" / "a.txt").write_text("changed\n", encoding="utf-8")
    assert tree_fingerprint(root, extra_excludes=["skip"]) != first


def test_p4_baseline_identity_is_constant_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "p4ws"
    root.mkdir()
    (root / "file.txt").write_text("payload\n", encoding="utf-8")

    monkeypatch.setattr(
        "oh_bros.quality.baseline.detect_p4_workspace",
        lambda project_root, timeout=3.0: P4WorkspaceInfo(True, root, "demo-client"),
    )

    def fake_p4(cwd: Path, args: list[str], *, stdin_text: str | None = None, timeout: float = 10.0):
        if "opened" in args:
            return subprocess.CompletedProcess(["p4", *args], 0, "", "")
        stdout = "... change 42\n... status submitted\n\n" if "changes" in args else ""
        return subprocess.CompletedProcess(["p4", *args], 0, stdout, "")

    monkeypatch.setattr("oh_bros.quality.baseline._run_p4", fake_p4)

    def boom(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("P4 baseline_identity must not crawl the tree")

    monkeypatch.setattr(os, "walk", boom)
    identity, pristine = baseline_identity(root, None)
    assert identity == "p4:demo-client@42"
    assert pristine is True


def _mark_p4_workspace(root: Path, monkeypatch: pytest.MonkeyPatch, client: str = "demo-client") -> None:
    monkeypatch.setattr(
        "oh_bros.quality.baseline.detect_p4_workspace",
        lambda project_root, timeout=3.0: P4WorkspaceInfo(True, root, client),
    )


def _excluded_fingerprint(root: Path) -> str:
    return f"non-git:{tree_fingerprint(root, extra_excludes=['Assets'])}"


@pytest.mark.parametrize("changes_rc, changes_out", [(1, ""), (0, "")])
def test_p4_changes_failure_falls_back_to_excluded_fingerprint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, changes_rc: int, changes_out: str,
) -> None:
    root = tmp_path / "p4ws"
    (root / "src").mkdir(parents=True)
    (root / "Assets").mkdir()
    (root / "src" / "a.txt").write_text("a\n", encoding="utf-8")
    (root / "Assets" / "big.bin").write_text("one\n", encoding="utf-8")
    _mark_p4_workspace(root, monkeypatch)

    def fake_p4(cwd: Path, args: list[str], *, stdin_text: str | None = None, timeout: float = 10.0):
        if "changes" in args:
            return subprocess.CompletedProcess(["p4", *args], changes_rc, changes_out, "p4 failed")
        return subprocess.CompletedProcess(["p4", *args], 0, "", "")

    monkeypatch.setattr("oh_bros.quality.baseline._run_p4", fake_p4)
    identity, pristine = baseline_identity(root, None, extra_excludes=["Assets"])
    assert identity != "p4:demo-client@0"
    assert identity == _excluded_fingerprint(root)
    assert pristine is True


def test_p4_have_change_clean_opened_is_pristine(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "p4ws"
    root.mkdir()
    (root / "file.txt").write_text("payload\n", encoding="utf-8")
    _mark_p4_workspace(root, monkeypatch, client="ws")

    def fake_p4(cwd: Path, args: list[str], *, stdin_text: str | None = None, timeout: float = 10.0):
        if "opened" in args:
            return subprocess.CompletedProcess(["p4", *args], 0, "", "")
        stdout = "... change 17\n... status submitted\n\n" if "changes" in args else ""
        return subprocess.CompletedProcess(["p4", *args], 0, stdout, "")

    monkeypatch.setattr("oh_bros.quality.baseline._run_p4", fake_p4)
    assert baseline_identity(root, None) == ("p4:ws@17", True)


def test_p4_have_change_opened_file_is_dirty(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "p4ws"
    root.mkdir()
    (root / "file.txt").write_text("payload\n", encoding="utf-8")
    _mark_p4_workspace(root, monkeypatch, client="ws")

    def fake_p4(cwd: Path, args: list[str], *, stdin_text: str | None = None, timeout: float = 10.0):
        if "opened" in args:
            stdout = "... depotFile //ws/file.txt\n... action edit\n\n"
            return subprocess.CompletedProcess(["p4", *args], 0, stdout, "")
        stdout = "... change 17\n... status submitted\n\n" if "changes" in args else ""
        return subprocess.CompletedProcess(["p4", *args], 0, stdout, "")

    monkeypatch.setattr("oh_bros.quality.baseline._run_p4", fake_p4)
    assert baseline_identity(root, None) == ("p4:ws@17", False)


def test_p4_opened_failure_falls_back_to_excluded_fingerprint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path / "p4ws"
    (root / "src").mkdir(parents=True)
    (root / "Assets").mkdir()
    (root / "src" / "a.txt").write_text("a\n", encoding="utf-8")
    (root / "Assets" / "big.bin").write_text("one\n", encoding="utf-8")
    _mark_p4_workspace(root, monkeypatch)

    def fake_p4(cwd: Path, args: list[str], *, stdin_text: str | None = None, timeout: float = 10.0):
        if "opened" in args:
            return subprocess.CompletedProcess(["p4", *args], 1, "", "opened failed")
        stdout = "... change 17\n... status submitted\n\n" if "changes" in args else ""
        return subprocess.CompletedProcess(["p4", *args], 0, stdout, "")

    monkeypatch.setattr("oh_bros.quality.baseline._run_p4", fake_p4)
    identity, pristine = baseline_identity(root, None, extra_excludes=["Assets"])
    assert identity != "p4:demo-client@0"
    assert identity == _excluded_fingerprint(root)
    assert pristine is True


def test_p4_unavailable_falls_back_to_excluded_fingerprint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "plain"
    (root / "src").mkdir(parents=True)
    (root / "Assets").mkdir()
    (root / "src" / "a.txt").write_text("a\n", encoding="utf-8")
    (root / "Assets" / "big.bin").write_text("one\n", encoding="utf-8")
    monkeypatch.setattr(
        "oh_bros.quality.baseline.detect_p4_workspace",
        lambda project_root, timeout=3.0: P4WorkspaceInfo(False),
    )
    first, pristine = baseline_identity(root, None, extra_excludes=["Assets"])
    (root / "Assets" / "big.bin").write_text("two\n", encoding="utf-8")
    second, _ = baseline_identity(root, None, extra_excludes=["Assets"])
    assert pristine is True
    assert first.startswith("non-git:")
    assert first == second


def test_disabled_breakers_are_trimmed_before_operational_lists() -> None:
    assert _TRIMMABLE_KEYS[0] == "disabled_breakers"
    payload = {
        "ok": True,
        "run_id": "r-trim",
        "disabled_breakers": [{"key": f"mode:agent{i}:1:write", "state": "open", "kind": "rate_limited", "pad": "x" * 80} for i in range(40)],
        "active_breakers": [{"key": "channel:openai:default", "state": "open", "kind": "rate_limited"}],
        "tasks": [{"id": "t-1", "digest": "keep-me"}],
    }
    capped = json.loads(cap_mcp_json(payload, max_bytes=900))
    assert capped.get("_truncated") is True
    assert capped.get("active_breakers") == payload["active_breakers"]
    assert capped.get("tasks") == payload["tasks"]
    assert len(capped.get("disabled_breakers") or []) < 40
