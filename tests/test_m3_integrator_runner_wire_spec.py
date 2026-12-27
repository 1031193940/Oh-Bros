"""M3 Slice 2B: release-gate policy binding and runner blind-pack prompt persistence."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from oh_bros import runner
from oh_bros.contracts import AcceptanceCriterion, AccessMode, TaskBrief, TaskRole, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.quality.blind_review import (
    build_blind_review_pack,
    compute_contract_sha256,
    compute_spec_digest,
    parse_blind_review_pack_metadata,
)
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace import integrator
from oh_bros.workspace.project_contract import (
    compute_review_policy_digest,
    load_project_contract,
)
from test_windows_sandbox_policy import _RecordedWorker, _agent

RUN = "r-m3-wire"
HEAD = "b" * 40


# ── Integrator release gate ─────────────────────────────────────────────────


class _GateLedger:
    def __init__(self) -> None:
        self.tasks: list[dict[str, Any]] = []
        self.integrations: list[dict[str, Any]] = []
        self.adjudications: list[dict[str, Any]] = []

    def list_tasks(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.tasks)

    def list_integrations(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.integrations)

    def list_finding_adjudications(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.adjudications)

    def get_integration_verification(self, run_id: str, **kwargs: Any) -> dict[str, Any]:
        return {"passed": True, "created_at": "2026-01-01T00:00:00+00:00", "checks_json": "[]"}


def _write_contract(root: Path, config: dict[str, Any]) -> None:
    (root / ".oh-bros.yaml").write_text(yaml.safe_dump(config), encoding="utf-8")


def _writer_task() -> dict[str, Any]:
    brief = TaskBrief(
        goal="Implement",
        role=TaskRole.IMPLEMENT,
        access=AccessMode.WRITE,
        write_scope=["src/app.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="AC1", text="keeps behavior", check="pytest -q tests/test_app.py")
        ],
    )
    return {
        "task_id": "t-writer",
        "state": TaskState.ACCEPTED.value,
        "integrated": 1,
        "brief_json": brief.model_dump_json(),
        "result_json": "{}",
        "family": "openai",
        "author_families_json": "[]",
        "role": TaskRole.IMPLEMENT.value,
        "agent_id": "worker",
    }


def _reviewer_task(
    writer: dict[str, Any], *, policy: str = "", contract_sha: str = "", legacy: bool = False
) -> dict[str, Any]:
    brief = TaskBrief(
        goal="Review integration", role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY, review_target="integration",
        upstream_refs=[] if legacy else ["blind-integration-full.md"],
    )
    observed: dict[str, Any] = {
        "review_target": "integration",
        "integration_state_id": f"git:{HEAD}",
        "spec_digest": compute_spec_digest([TaskBrief.model_validate_json(writer["brief_json"])]),
        "review_policy_digest": policy,
        "contract_sha256": contract_sha,
        "review_verdict": "pass",
        "family": "anthropic",
    }
    if not legacy:
        observed["review_coverage_ok"] = True
    row: dict[str, Any] = {
        "task_id": "t-review",
        "state": TaskState.ACCEPTED.value,
        "integrated": 0,
        "brief_json": brief.model_dump_json(),
        "result_json": json.dumps({"observed": observed}),
        "family": "anthropic",
        "author_families_json": "[]",
        "role": TaskRole.VERIFY_REVIEW.value,
        "agent_id": "reviewer",
    }
    if not legacy:
        row["created_at"] = "2026-01-01T00:00:01+00:00"
    return row


def _gate_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[dict[str, Any], Path, _GateLedger]:
    project = tmp_path / "project"
    project.mkdir()
    _write_contract(project, {"version": 1, "hydration": {"mode": "none"}})
    run_dir = tmp_path / "run"
    integration = run_dir / "integration" / "snapshot"
    integration.mkdir(parents=True)
    ledger = _GateLedger()
    writer = _writer_task()
    ledger.tasks = [writer]
    ledger.integrations = [{"task_id": "t-writer", "status": "merged"}]
    monkeypatch.setattr(integrator, "_integration_state_id", lambda *a, **k: f"git:{HEAD}")
    monkeypatch.setattr(integrator, "_integrated_changed_files", lambda *a, **k: [])
    monkeypatch.setattr(
        integrator,
        "_collect_integration_checks",
        lambda writers, contract, *, changed_files: ([], []),
    )
    run = {
        "run_id": RUN,
        "project_root": str(project),
        "base_commit": HEAD,
        "integration_worktree": str(integration),
    }
    return run, run_dir, ledger


def _gate(run: dict[str, Any], run_dir: Path, ledger: _GateLedger) -> dict[str, Any]:
    return integrator._evaluate_release_gate(run, run_dir, ledger)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "review_config",
    [
        {"threat_model": "shared_host"},
        {"out_of_scope_assumptions": ["loopback-only deployment"]},
    ],
)
def test_review_policy_change_invalidates_previously_passing_review(
    review_config: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, run_dir, ledger = _gate_env(tmp_path, monkeypatch)
    ledger.tasks.append(_reviewer_task(ledger.tasks[0]))
    assert _gate(run, run_dir, ledger)["review_ok"] is True

    _write_contract(Path(run["project_root"]), {"version": 1, "review": review_config})

    gate = _gate(run, run_dir, ledger)
    assert gate["review_policy_digest"]
    assert gate["review_ok"] is False


def test_adding_adjudication_invalidates_previously_passing_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, run_dir, ledger = _gate_env(tmp_path, monkeypatch)
    ledger.tasks.append(_reviewer_task(ledger.tasks[0]))
    assert _gate(run, run_dir, ledger)["review_ok"] is True

    ledger.adjudications = [
        {
            "finding_key": "review.finding.alpha",
            "disposition": "accepted_risk",
            "rationale": "documented local-only deployment",
        }
    ]

    gate = _gate(run, run_dir, ledger)
    assert gate["review_policy_digest"]
    assert gate["review_ok"] is False


def test_updating_adjudication_invalidates_previously_passing_review(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, run_dir, ledger = _gate_env(tmp_path, monkeypatch)
    ledger.adjudications = [
        {
            "finding_key": "review.finding.alpha",
            "disposition": "accepted_risk",
            "rationale": "old rationale",
        }
    ]
    policy = compute_review_policy_digest(
        load_project_contract(Path(run["project_root"])), ledger.adjudications
    )
    ledger.tasks.append(_reviewer_task(ledger.tasks[0], policy=policy))
    assert _gate(run, run_dir, ledger)["review_ok"] is True

    ledger.adjudications = [
        {
            "finding_key": "review.finding.alpha",
            "disposition": "accepted_risk",
            "rationale": "new rationale",
        }
    ]

    gate = _gate(run, run_dir, ledger)
    assert gate["review_policy_digest"] != policy
    assert gate["review_ok"] is False


def test_contract_sha_change_invalidates_review_that_recorded_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run, run_dir, ledger = _gate_env(tmp_path, monkeypatch)
    project = Path(run["project_root"])
    old_sha = compute_contract_sha256(project)
    ledger.tasks.append(_reviewer_task(ledger.tasks[0], contract_sha=old_sha))
    assert _gate(run, run_dir, ledger)["review_ok"] is True

    _write_contract(
        project,
        {"version": 1, "hydration": {"mode": "none"}, "snapshot_exclude": ["*.log"]},
    )

    gate = _gate(run, run_dir, ledger)
    assert gate["contract_sha256"] != old_sha
    assert gate["review_policy_digest"] == ""
    assert gate["review_ok"] is False


def test_default_contract_and_no_adjudications_keep_legacy_reviews_compatible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config_dir = resolve_paths().config_dir
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "preferences.yaml").write_text(
        "perf_rollout:\n  review_plan_v2: false\n", encoding="utf-8"
    )
    run, run_dir, ledger = _gate_env(tmp_path, monkeypatch)
    ledger.tasks.append(_reviewer_task(ledger.tasks[0], legacy=True))

    gate = _gate(run, run_dir, ledger)
    assert gate["review_policy_digest"] == ""
    assert gate["review_ok"] is True


# ── Runner blind-pack policy selection + prompt rendering ──────────────────


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", *args], cwd=repo, check=True, capture_output=True, text=True, encoding="utf-8",
    )
    return done.stdout.strip()


def _project(tmp_path: Path, *, git: bool = False, config: dict[str, Any] | None = None) -> Path:
    project = tmp_path / "runner-project"
    (project / "src").mkdir(parents=True)
    (project / "tests").mkdir()
    (project / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    (project / "tests" / "test_app.py").write_text(
        "def test_ok():\n    assert True\n", encoding="utf-8",
    )
    merged: dict[str, Any] = {"version": 1, "hydration": {"mode": "none"}}
    merged.update(config or {})
    _write_contract(project, merged)
    if git:
        for args in (
            ("init",), ("config", "user.name", "Spec"),
            ("config", "user.email", "spec@example.invalid"), ("config", "core.autocrlf", "false"),
        ):
            _git(project, *args)
        _git(project, "add", "--force", ".")
        _git(project, "commit", "-m", "fixture")
    return project


def _prepare(
    project: Path, brief: TaskBrief, request_id: str, *, run_id: str = RUN
) -> tuple[Any, Ledger, str]:
    paths = resolve_paths()
    ledger = Ledger(paths.db_path)
    agent = _agent("codex")
    ledger.save_agent_record(agent)
    row, _ = ledger.prepare_task(
        run_id=run_id, request_id=request_id, project_root=str(project), brief=brief,
        agent_id=agent.agent_id, family=agent.family, model=None, effort=None,
    )
    return paths, ledger, str(row["task_id"])


def _mark_integrated(ledger: Ledger, task_id: str) -> None:
    conn = sqlite3.connect(str(ledger.db_path))
    try:
        conn.execute("UPDATE tasks SET integrated=1 WHERE task_id=?", (task_id,))
        conn.commit()
    finally:
        conn.close()


def _review_brief() -> TaskBrief:
    return TaskBrief(
        goal="Review the live workspace", role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY, review_target="workspace_diff",
    )


def test_select_blind_review_pack_rejects_stale_policy(tmp_path: Path) -> None:
    project = _project(tmp_path, git=True, config={"review": {"threat_model": "shared_host"}})
    (project / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    writer_brief = TaskBrief(
        goal="Implement", access=AccessMode.WRITE, write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="keeps behavior", check="check-ac1")],
    )
    paths, ledger, writer_id = _prepare(project, writer_brief, "stale-writer", run_id="r-m3-select")
    _mark_integrated(ledger, writer_id)
    pack = build_blind_review_pack("r-m3-select", target="workspace_diff", ledger=ledger, paths=paths)
    review_brief = _review_brief()

    selected, meta = runner._select_blind_review_pack(
        [pack.pack_path], run_id="r-m3-select", run_dir=paths.runs_dir / "r-m3-select",
        brief=review_brief, ledger=ledger, paths=paths,
    )
    assert selected == pack.pack_path
    assert meta["review_policy_digest"] == pack.review_policy_digest != ""

    ledger.record_finding_adjudication(
        "r-m3-select", finding_key="review.finding.alpha", severity="high",
        disposition="accepted_risk", rationale="documented", decided_by="owner",
    )

    stale_selected, stale_meta = runner._select_blind_review_pack(
        [pack.pack_path], run_id="r-m3-select", run_dir=paths.runs_dir / "r-m3-select",
        brief=review_brief, ledger=ledger, paths=paths,
    )
    assert stale_selected is None
    assert stale_meta == {}


def test_select_blind_review_pack_rejects_stale_contract_sha(tmp_path: Path) -> None:
    project = _project(tmp_path, git=True, config={"review": {"threat_model": "shared_host"}})
    (project / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    writer_brief = TaskBrief(
        goal="Implement", access=AccessMode.WRITE, write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="keeps behavior", check="check-ac1")],
    )
    paths, ledger, writer_id = _prepare(project, writer_brief, "contract-writer", run_id="r-m3-contract")
    _mark_integrated(ledger, writer_id)
    pack = build_blind_review_pack("r-m3-contract", target="workspace_diff", ledger=ledger, paths=paths)
    old_policy = compute_review_policy_digest(load_project_contract(project), [])
    old_contract = compute_contract_sha256(project)
    assert pack.contract_sha256 == old_contract
    assert old_policy == pack.review_policy_digest

    contract_path = project / ".oh-bros.yaml"
    contract_path.write_text(
        contract_path.read_text(encoding="utf-8") + "\n# byte-only contract drift\n",
        encoding="utf-8",
    )
    assert compute_contract_sha256(project) != old_contract
    assert compute_review_policy_digest(load_project_contract(project), []) == old_policy

    selected, meta = runner._select_blind_review_pack(
        [pack.pack_path], run_id="r-m3-contract", run_dir=paths.runs_dir / "r-m3-contract",
        brief=_review_brief(), ledger=ledger, paths=paths,
    )
    assert selected is None
    assert meta == {}


def test_runner_inlines_compact_pack_and_persists_contract_bindings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = _project(tmp_path, git=True, config={"review": {"threat_model": "shared_host"}})
    (project / "src" / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    writer_brief = TaskBrief(
        goal="Implement", access=AccessMode.WRITE, write_scope=["src/**"],
        acceptance_criteria=[AcceptanceCriterion(id="AC1", text="keeps behavior", check="check-ac1")],
    )
    paths, ledger, writer_id = _prepare(project, writer_brief, "prompt-writer", run_id="r-m3-prompt")
    _mark_integrated(ledger, writer_id)
    _, _, review_id = _prepare(project, _review_brief(), "prompt-review", run_id="r-m3-prompt")
    prompts: list[str] = []

    def spawn(argv: list[str], **kwargs: Any) -> _RecordedWorker:
        prompts.append(kwargs["stdin_bytes"].decode("utf-8", errors="replace"))
        return _RecordedWorker([
            {
                "type": "item.completed",
                "item": {
                    "type": "agent_message",
                    "text": "## Status\ndone\n## Summary\nInspected src/app.py:1.\nVerdict: pass",
                },
            },
        ])

    monkeypatch.setattr(runner, "spawn_managed_process", spawn)
    result = runner.execute_task(review_id, paths=paths)
    assert result.state == TaskState.SUCCEEDED, result.observed.failure_detail

    prompt = prompts[0]
    assert "approved_check_specs:" not in prompt
    assert "approved_check_ids:" in prompt and "AC1" in prompt

    packs = sorted((paths.runs_dir / "r-m3-prompt" / "reviews").glob("blind-*.md"))
    assert len(packs) == 1
    on_disk = packs[0].read_text(encoding="utf-8")
    assert "approved_check_specs:" in on_disk and "approved_checks:" in on_disk
    manifest = packs[0].with_suffix(".manifest.json")
    assert manifest.is_file()
    assert "review_policy_digest" in json.loads(manifest.read_text(encoding="utf-8"))

    expected_policy = compute_review_policy_digest(load_project_contract(project), [])
    assert expected_policy
    assert result.observed.review_policy_digest == expected_policy
    assert result.observed.contract_sha256 == compute_contract_sha256(project)


def test_runner_selected_pack_keeps_policy_metadata_after_prompt_render(tmp_path: Path) -> None:
    """The prompt view must never mutate the on-disk pack used by C9 replay."""
    project = _project(tmp_path, git=True, config={"review": {"threat_model": "shared_host"}})
    (project / "src" / "app.py").write_text("VALUE = 3\n", encoding="utf-8")
    writer_brief = TaskBrief(goal="Implement", access=AccessMode.WRITE, write_scope=["src/**"])
    paths, ledger, writer_id = _prepare(project, writer_brief, "render-writer", run_id="r-m3-render")
    _mark_integrated(ledger, writer_id)
    pack = build_blind_review_pack("r-m3-render", target="workspace_diff", ledger=ledger, paths=paths)
    before = pack.pack_path.read_bytes()
    manifest_before = pack.pack_path.with_suffix(".manifest.json").read_bytes()

    rendered = runner.render_blind_pack_for_prompt(pack.pack_path)

    assert "approved_check_specs:" not in rendered
    assert pack.pack_path.read_bytes() == before
    assert pack.pack_path.with_suffix(".manifest.json").read_bytes() == manifest_before
    assert parse_blind_review_pack_metadata(pack.pack_path)["review_policy_digest"]
