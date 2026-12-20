"""P0-3 Part 2 spec: scoped frozen-check replay + runner/MCP evidence wiring."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

from oh_bros.contracts import AcceptanceCriterion, AccessMode, AgentRecord, ModelOption, ParsedFinding, TaskBrief

RUN = "p0-replay"
SOURCE = "pkg/amount.py"
OMITTED = "src/hooks_cmd.py"
TARGET_FILES = ["src/app.py", OMITTED]
DIFF_SHA = "a" * 64


# ── Fixtures / helpers ────────────────────────────────────────────────────────


@pytest.fixture
def db():
    from oh_bros.paths import ensure_dirs, resolve_paths
    from oh_bros.storage.sqlite_ledger import Ledger

    paths = resolve_paths()
    ensure_dirs(paths)
    return Ledger(paths.db_path)


def _save_agent(db) -> None:
    options = [
        ModelOption(
            slug="openai-flagship",
            family="openai",
            provider="openai",
            tier="flagship",
            tier_src="explicit",
            credential="verified",
            efforts=["medium", "high", "xhigh"],
        )
    ]
    db.save_agent_record(
        AgentRecord(
            agent_id="codex",
            display_name="codex",
            family="openai",
            vendor="openai",
            selected_binary=sys.executable,
            health="L3",
            auth_state="verified",
            capabilities=["code_read", "code_write", "ui_verify", "shell"],
            model_options=options,
            default_model="openai-flagship",
            efforts=["medium", "high", "xhigh"],
        )
    )


def _git_repo(tmp_path: Path, files: dict[str, str]) -> Path:
    from oh_bros import bench

    root = tmp_path / "repo"
    bench._init_git_repo(root, files)
    return root


def _plain_project(tmp_path: Path, contract: dict | None = None) -> Path:
    root = tmp_path / "project"
    root.mkdir(parents=True, exist_ok=True)
    if contract is not None:
        (root / ".oh-bros.yaml").write_text(json.dumps(contract), encoding="utf-8")
    return root


def _py_cmd(exit_code: int) -> str:
    # `raise` keeps the command non-vacuous (`classify_check_kind` must not treat it as a no-op).
    return f'"{sys.executable}" -c "raise SystemExit({exit_code})"'


def _marker_cmd(marker: Path, exit_code: int) -> str:
    code = f"from pathlib import Path; Path({str(marker)!r}).write_text('ran'); raise SystemExit({exit_code})"
    return f'"{sys.executable}" -c {json.dumps(code)}'


def _cwd_record_cmd(exit_code: int, record: Path | None = None) -> str:
    """Python one-liner recording its CWD; `record` defaults to `replay_cwd.txt` inside the CWD."""
    target = str(record) if record is not None else "replay_cwd.txt"
    code = (
        "import os, sys; from pathlib import Path; "
        f"Path({target!r}).write_text(os.getcwd()); "
        f"sys.exit({exit_code})"
    )
    return f'"{sys.executable}" -c {json.dumps(code)}'


def _frozen_contract(checks: list[dict], *, path_gates: list[dict] | None = None) -> dict:
    verification: dict = {"baseline_required": False, "frozen_checks": checks}
    if path_gates is not None:
        verification["path_gates"] = path_gates
    return {"hydration": {"mode": "none"}, "verification": verification}


def _patch_result_observed(db, task_id: str, observed: dict) -> None:
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        row = conn.execute("SELECT result_json FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        data = json.loads(row[0]) if row and row[0] else {}
        data.setdefault("observed", {}).update(observed)
        conn.execute("UPDATE tasks SET result_json=? WHERE task_id=?", (json.dumps(data), task_id))


def _target_task(
    db,
    root: Path,
    *,
    request_id: str,
    check: str | None = None,
    observed_diff: str = DIFF_SHA,
    frozen_paths: list[str] | None = None,
    criterion_id: str = "AC-1",
    run_id: str = RUN,
    writer_profile: str | None = None,
) -> tuple[str, TaskBrief]:
    criteria = [AcceptanceCriterion(id=criterion_id, text="Invariant holds", check=check)] if check else []
    brief = TaskBrief(
        goal="Implement amount",
        access=AccessMode.WRITE if writer_profile else AccessMode.READ_ONLY,
        task_profile=writer_profile,
        write_scope=[SOURCE] if writer_profile else [],
        acceptance_criteria=criteria,
        frozen_paths=frozen_paths or [],
    )
    row, _ = db.prepare_task(
        run_id=run_id,
        request_id=request_id,
        project_root=str(root),
        brief=brief,
        agent_id="codex",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    _patch_result_observed(db, task_id, {"diff_sha256": observed_diff, "cwd": str(root)})
    return task_id, brief


def _replay(
    db,
    root: Path,
    *,
    review_target: str,
    review_text: str,
    verdict: str,
    meta: dict[str, str],
    findings: list[ParsedFinding] | None = None,
    work_dir: Path | None = None,
    review_paths: list[str] | None = None,
    review_declarative_ids: list[str] | None = None,
    run_id: str = RUN,
):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.review_replay import replay_cited_frozen_checks

    return replay_cited_frozen_checks(
        run_id=run_id,
        review_target=review_target,
        review_text=review_text,
        findings=findings or [],
        review_verdict=verdict,
        review_meta=meta,
        ledger=db,
        paths=resolve_paths(),
        project_root=root,
        work_dir=work_dir,
        review_paths=review_paths,
        review_declarative_ids=list(review_declarative_ids or ()),
    )


def _write_pack(
    paths,
    run_id: str,
    *,
    target: str,
    target_files: list[str],
    omitted: list[str],
    diff_sha: str = DIFF_SHA,
    spec_digest: str | None = None,
) -> Path:
    reviews_dir = paths.runs_dir / run_id / "reviews"
    reviews_dir.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Blind Review Pack",
        f"review_target: {target}",
        f"diff_sha256: {diff_sha}",
        f"spec_digest: {spec_digest or ''}",
        "integration_state_id: ",
        f"truncated: {json.dumps(bool(omitted))}",
        f"omitted_files: {json.dumps(omitted)}",
        f"target_diff_files: {json.dumps(target_files)}",
        f"p0_p1_omitted_files: {json.dumps(omitted)}",
    ]
    pack = reviews_dir / f"blind-{target}-spec.md"
    pack.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return pack


def _native_review_task(
    db,
    root: Path,
    pack: Path,
    *,
    request_id: str = "review",
    review_target: str = "workspace_diff",
) -> tuple[str, str]:
    brief = TaskBrief(
        goal="Review the workspace diff",
        role="verify_review",
        access=AccessMode.READ_ONLY,
        review_target=review_target,
        upstream_refs=[str(pack)],
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id=request_id,
        project_root=str(root),
        brief=brief,
        agent_id="native:reviewer",
        family="openai",
        model=None,
        effort=None,
    )
    return str(row["task_id"]), row["lease_token"]


def _submit(task_id: str, lease_token: str, report: str, *, files_touched: list[str] | None = None) -> dict:
    from oh_bros.mcp_server import oh_bros_report_submit

    payload = json.loads(
        oh_bros_report_submit(RUN, task_id, report, files_touched=files_touched or [], duration_s=1.0, lease_token=lease_token)
    )
    assert payload["ok"], payload
    return payload


def _stored_observed(db, task_id: str) -> dict:
    row = db.get_task(task_id)
    assert row is not None and row.get("result_json")
    return json.loads(row["result_json"])["observed"]


# ── Pack metadata parsing ─────────────────────────────────────────────────────


def test_parse_pack_file_list_absent_key_is_none():
    from oh_bros.quality.review_replay import parse_pack_file_list

    assert parse_pack_file_list({"target_diff_files": "[]"}, "p0_p1_omitted_files") is None


def test_parse_pack_file_list_decodes_and_deduplicates_strings():
    from oh_bros.quality.review_replay import parse_pack_file_list

    raw = json.dumps(["src/app.py", "", "src/app.py", "src\\lib.py", 7, "  src/ok.py  "])
    assert parse_pack_file_list({"target_diff_files": raw}, "target_diff_files") == [
        "src/app.py",
        "src\\lib.py",
        "src/ok.py",
    ]


def test_parse_pack_file_list_malformed_returns_empty_list():
    from oh_bros.quality.review_replay import parse_pack_file_list

    for raw in ("not json", "", "[1,", "null", "{}", '"x"'):
        assert parse_pack_file_list({"p0_p1_omitted_files": raw}, "p0_p1_omitted_files") == []
    assert parse_pack_file_list({"p0_p1_omitted_files": "[]"}, "p0_p1_omitted_files") == []


# ── MCP spec view: optional acceptance-criterion kind ───────────────────────


def test_spec_view_omits_absent_kind_and_detects_explicit_kind_mismatch():
    """Pre-P0 briefs keep their idempotency view; an explicit `kind` still changes the judged spec."""
    from oh_bros import mcp_server as mcp

    absent = TaskBrief(
        goal="goal",
        acceptance_criteria=[AcceptanceCriterion(id="unit", text="check passes")],
    )
    absent_criteria = mcp._spec_view(absent)["acceptance_criteria"]
    assert absent_criteria == [{"id": "unit", "text": "check passes", "check": None, "mode": None}]

    explicit = TaskBrief(
        goal="goal",
        acceptance_criteria=[AcceptanceCriterion(id="unit", text="check passes", kind="behavioral")],
    )
    explicit_criteria = mcp._spec_view(explicit)["acceptance_criteria"]
    assert explicit_criteria[0]["kind"] == "behavioral"
    assert absent_criteria != explicit_criteria

    row = {"brief_json": absent.model_dump_json(), "tier": None}
    same = TaskBrief(goal="goal", acceptance_criteria=[AcceptanceCriterion(id="unit", text="check passes")])
    assert mcp._reroute_spec_changed(row, same, new_tier=None, rework_reason="", escalated_from=None) is False
    assert mcp._reroute_spec_changed(row, explicit, new_tier=None, rework_reason="", escalated_from=None) is True


# ── External CLI read receipts ───────────────────────────────────────────────


def test_extract_cli_read_files_common_schemas(tmp_path):
    from oh_bros.quality.review_replay import extract_cli_read_files

    events = [
        {
            "type": "assistant",
            "message": {
                "content": [{"type": "tool_use", "name": "Read", "input": {"file_path": "src\\app.py"}}]
            },
        },
        {
            "type": "item.completed",
            "item": {"type": "tool_call", "name": "read_file", "arguments": {"path": "./src/lib.py"}},
        },
        {"type": "tool_call", "kind": "read", "locations": [{"path": "src/app.py"}, {"path": "docs/guide.md"}]},
        {"type": "tool_call_update", "kind": "read", "rawInput": {"AbsolutePath": "src/acp.py"}},
        {
            "type": "content_block_start",
            "content_block": {"type": "tool_use", "name": "view_file", "input": {"Path": "src/view_start.py"}},
        },
        {
            "type": "item.completed",
            "item": {"type": "tool_call", "name": "view_file", "arguments": {"Path": "src/view.py"}},
        },
        {
            "type": "item.completed",
            "item": {"type": "tool_call", "name": "shell", "arguments": {"path": "src/ignored.py"}},
        },
    ]
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(json.dumps(event) for event in events) + "\nnot json\n", encoding="utf-8")

    assert extract_cli_read_files(log) == [
        "src/app.py",
        "src/lib.py",
        "docs/guide.md",
        "src/acp.py",
        "src/view.py",
    ]
    assert extract_cli_read_files(None) == []
    assert extract_cli_read_files(tmp_path / "missing.ndjson") == []


def test_extract_cli_read_files_ignores_symlinked_log(tmp_path):
    from oh_bros.quality.review_replay import extract_cli_read_files

    real = tmp_path / "real.ndjson"
    real.write_text(json.dumps({"type": "tool_call", "locations": [{"path": "src/app.py"}]}), encoding="utf-8")
    link = tmp_path / "events.ndjson"
    try:
        link.symlink_to(real)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are not available on this host")
    assert extract_cli_read_files(link) == []


def test_extract_cli_read_files_real_acp_schema_filters_non_read_tools(tmp_path):
    from oh_bros.quality.review_replay import extract_cli_read_files

    def acp(update: dict) -> dict:
        return {"type": "acp.update", "sessionUpdate": update["sessionUpdate"], "update": update}

    events = [
        # Start events never credit on their own: the path is held until completion.
        acp(
            {
                "sessionUpdate": "tool_call",
                "toolCallId": "read-1",
                "kind": "read",
                "locations": [{"path": "src/app.py"}],
                "rawInput": {"path": "src/app.py"},
            }
        ),
        acp(
            {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "read-1",
                "status": "completed",
                "kind": "read",
            }
        ),
        # A denied/failed read never credits, even after its start event.
        acp(
            {
                "sessionUpdate": "tool_call",
                "toolCallId": "read-2",
                "title": "View docs/guide.md",
                "locations": [{"path": "docs/guide.md"}],
            }
        ),
        acp(
            {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "read-2",
                "status": "failed",
            }
        ),
        # isError also invalidates a completed update.
        acp(
            {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "read-3",
                "status": "completed",
                "kind": "read",
                "isError": True,
                "rawInput": {"path": "src/errored.py"},
            }
        ),
        acp(
            {
                "sessionUpdate": "tool_call",
                "toolCallId": "exec-1",
                "kind": "execute",
                "locations": [{"path": "src/executed.py"}],
                "rawInput": {"path": "src/executed.py"},
            }
        ),
        acp(
            {
                "sessionUpdate": "tool_call",
                "toolCallId": "edit-1",
                "kind": "edit",
                "locations": [{"path": "src/edited.py"}],
                "rawInput": {"path": "src/edited.py"},
            }
        ),
    ]
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    assert extract_cli_read_files(log) == ["src/app.py"]


# ── Scoped frozen-check replay ───────────────────────────────────────────────


def test_replay_fail_cited_approved_check_reproduces(db, tmp_path):
    marker = tmp_path / "ran.txt"
    check = _marker_cmd(marker, 1)
    root = _plain_project(tmp_path)
    task_id, brief = _target_task(db, root, request_id="replay-fail", check=check)
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nInvariant broken at pkg/amount.py:3.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={
            "spec_digest": compute_spec_digest([brief]),
            "diff_sha256": DIFF_SHA,
        },
    )

    assert len(receipts) == 1
    receipt = receipts[0]
    assert receipt.criterion_id == "AC-1"
    assert receipt.cmd == check
    assert receipt.verdict == "reproduced"
    assert receipt.exit_code == 1
    assert receipt.diff_sha256 == DIFF_SHA
    assert marker.is_file()


def test_replay_fail_cited_approved_check_contradicted(db, tmp_path):
    marker = tmp_path / "ran.txt"
    check = _marker_cmd(marker, 0)
    root = _plain_project(tmp_path)
    task_id, brief = _target_task(db, root, request_id="replay-pass", check=check)
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nInvariant broken.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].exit_code == 0
    assert marker.is_file()


def test_replay_catalog_includes_path_gates(db, tmp_path):
    marker = tmp_path / "gate.txt"
    gate_cmd = _marker_cmd(marker, 0)
    root = _plain_project(
        tmp_path,
        _frozen_contract([], path_gates=[{"id": "PG-1", "paths": ["src/**"], "cmd": gate_cmd}]),
    )
    task_id, brief = _target_task(db, root, request_id="replay-gate")
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nPath gate regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="PG-1")],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].cmd == gate_cmd
    assert marker.is_file()


def test_replay_unknown_criterion_and_raw_argv_never_execute(db, tmp_path):
    approved_marker = tmp_path / "approved.txt"
    raw_marker = tmp_path / "raw.txt"
    approved = _marker_cmd(approved_marker, 0)
    raw_command = _marker_cmd(raw_marker, 0)
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": approved}]))
    task_id, brief = _target_task(db, root, request_id="replay-unknown")
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id=raw_command)],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert all(receipt.cmd == "" for receipt in receipts)
    assert all(receipt.excerpt == "criterion_id not in approved frozen catalog" for receipt in receipts)
    assert not approved_marker.exists()
    assert not raw_marker.exists()


def _integration_repo(tmp_path: Path, db, *, check: str) -> tuple[Path, str]:
    from oh_bros import bench

    root = _git_repo(tmp_path, {SOURCE: "amount = 1\n", ".oh-bros.yaml": json.dumps(_frozen_contract(
        [{"id": "gate", "cmd": check}]
    ))})
    db.ensure_run(RUN, str(root))
    branch = bench._run_git(root, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
    db.set_run_integration_info(RUN, branch=branch)
    return root, branch


def test_replay_stale_integration_state_never_executes(db, tmp_path):
    marker = tmp_path / "ran.txt"
    root, _branch = _integration_repo(tmp_path, db, check=_marker_cmd(marker, 0))
    from oh_bros.quality.blind_review import compute_spec_digest

    meta = {
        "integration_state_id": "git:" + "0" * 40,
        "spec_digest": compute_spec_digest([]),
        "diff_sha256": DIFF_SHA,
    }
    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta=meta,
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert all(receipt.excerpt.startswith("stale review target binding:") for receipt in receipts)
    assert all(receipt.state_id == meta["integration_state_id"] for receipt in receipts)
    assert not marker.exists()


def test_replay_stale_integration_spec_digest_never_executes(db, tmp_path):
    from oh_bros import bench

    marker = tmp_path / "ran.txt"
    root, _branch = _integration_repo(tmp_path, db, check=_marker_cmd(marker, 0))
    tip = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={"integration_state_id": f"git:{tip}", "spec_digest": "deadbeefcafe", "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert any("spec_digest" in receipt.excerpt for receipt in receipts)
    assert not marker.exists()


def test_replay_non_git_manifest_integration_resolves_worktree(db, tmp_path):
    """A `manifest-sha256:` integration state must replay in the non-Git integration worktree."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_spec_digest
    from oh_bros.workspace.integrator import _integration_state_id

    marker = tmp_path / "ran.txt"
    check = _marker_cmd(marker, 1)
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": check}]))
    worktree = tmp_path / "non-git-integration"
    worktree.mkdir()
    assert not (worktree / ".git").exists()
    db.ensure_run(RUN, str(root))
    db.set_run_integration_info(RUN, worktree=str(worktree))
    state = _integration_state_id(resolve_paths().runs_dir / RUN, worktree, git=False)

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "integration_state_id": state,
            "spec_digest": compute_spec_digest([]),
            "diff_sha256": DIFF_SHA,
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not receipts[0].excerpt.startswith("stale review target binding:")
    assert marker.is_file()


def test_replay_non_git_manifest_drift_is_stale(db, tmp_path):
    """A non-Git integration tree changed after packing must fail closed (never re-run checks)."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_spec_digest
    from oh_bros.workspace.integrator import _integration_state_id

    marker = tmp_path / "ran.txt"
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(marker, 0)}]))
    worktree = tmp_path / "non-git-integration"
    worktree.mkdir()
    (worktree / "app.py").write_text("value = 1\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    db.set_run_integration_info(RUN, worktree=str(worktree))
    state = _integration_state_id(resolve_paths().runs_dir / RUN, worktree, git=False)
    (worktree / "app.py").write_text("value = 2\n", encoding="utf-8")

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "integration_state_id": state,
            "spec_digest": compute_spec_digest([]),
            "diff_sha256": DIFF_SHA,
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert any("does not match live state" in receipt.excerpt for receipt in receipts)
    assert not marker.exists()


def test_replay_integration_missing_worktree_never_falls_back_to_project_root(db, tmp_path):
    from oh_bros import bench
    from oh_bros.quality.blind_review import compute_spec_digest

    marker = tmp_path / "ran.txt"
    root, _branch = _integration_repo(tmp_path, db, check=_marker_cmd(marker, 0))
    tip = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    assert (root / ".oh-bros.yaml").is_file()

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "integration_state_id": f"git:{tip}",
            "spec_digest": compute_spec_digest([]),
            "diff_sha256": DIFF_SHA,
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert all("replay working directory" in receipt.excerpt for receipt in receipts)
    assert not marker.exists()


def test_replay_integration_head_mismatch_never_runs_or_falls_back(db, tmp_path):
    from oh_bros import bench
    from oh_bros.quality.blind_review import compute_spec_digest

    marker = tmp_path / "ran.txt"
    root, _branch = _integration_repo(tmp_path, db, check=_marker_cmd(marker, 0))
    tip = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    other_worktree = tmp_path / "other-integration-worktree"
    other_tip = bench._init_git_repo(other_worktree, {SOURCE: "amount = 7\n"})
    assert other_tip != tip
    db.set_run_integration_info(RUN, worktree=str(other_worktree))

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "integration_state_id": f"git:{tip}",
            "spec_digest": compute_spec_digest([]),
            "diff_sha256": DIFF_SHA,
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert any("working directory" in receipt.excerpt for receipt in receipts)
    assert not marker.exists()


def test_replay_stale_task_diff_sha256_never_executes(db, tmp_path):
    marker = tmp_path / "ran.txt"
    root = _plain_project(tmp_path)
    task_id, brief = _target_task(db, root, request_id="replay-stale-diff", check=_marker_cmd(marker, 0))
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\ncriterion broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": "b" * 64},
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert any("diff_sha256" in receipt.excerpt for receipt in receipts)
    assert not marker.exists()


def test_replay_task_id_empty_review_meta_fails_closed(db, tmp_path):
    """`mcp_server` resets `review_meta={}` on a bad pack: an unbound task-id review must not run."""
    marker = tmp_path / "ran.txt"
    root = _plain_project(tmp_path)
    task_id, _brief = _target_task(
        db, root, request_id="replay-empty-meta", check=_marker_cmd(marker, 0)
    )

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={},
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].excerpt == (
        "stale review target binding: missing task_id review target binding"
    )
    assert not marker.is_file()


def test_replay_approved_catalog_prioritizes_target_task_acceptance_criteria(db, tmp_path):
    """Another task's same `ac-1` must never shadow the reviewed target task's `ac-1`."""
    first_marker = tmp_path / "first-task.txt"
    target_marker = tmp_path / "target-task.txt"
    first_cmd = _marker_cmd(first_marker, 0)
    target_cmd = _marker_cmd(target_marker, 0)
    root = _plain_project(tmp_path)
    _first_id, _first_brief = _target_task(
        db, root, request_id="catalog-first", check=first_cmd, criterion_id="ac-1"
    )
    target_id, target_brief = _target_task(
        db, root, request_id="catalog-target", check=target_cmd, criterion_id="ac-1"
    )
    from oh_bros.quality.blind_review import compute_spec_digest

    receipts = _replay(
        db,
        root,
        review_target=target_id,
        review_text="Verdict: fail\nac-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="ac-1")],
        meta={"spec_digest": compute_spec_digest([target_brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].cmd == target_cmd
    assert target_marker.is_file()
    assert not first_marker.is_file()


def test_replay_task_id_real_pack_binds_patch_hash_and_runs_in_target_worktree(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import (
        build_blind_review_pack,
        parse_blind_review_pack_metadata,
    )
    from oh_bros.workspace.isolation import compute_workspace_diff_sha256

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    worktree = tmp_path / "isolated-worktree"
    (worktree / "src").mkdir(parents=True)
    (worktree / "src" / "app.py").write_text("amount = 2\n", encoding="utf-8")
    artifact = tmp_path / "task.diff"
    artifact.write_text(
        "diff --git a/src/app.py b/src/app.py\n"
        "--- a/src/app.py\n"
        "+++ b/src/app.py\n"
        "@@ -1 +1 @@\n"
        "-amount = 1\n"
        "+amount = 2\n",
        encoding="utf-8",
    )
    cwd_record = tmp_path / "recorded-cwd.txt"
    task_id, _brief = _target_task(
        db,
        root,
        request_id="replay-task-real-pack",
        check=_cwd_record_cmd(1, cwd_record),
        observed_diff=compute_workspace_diff_sha256(worktree, ["src/app.py"]),
    )
    _patch_result_observed(
        db,
        task_id,
        {
            "cwd": str(worktree),
            "diff_files": ["src/app.py"],
            "diff_artifact_ref": str(artifact),
        },
    )
    db.set_task_paths(task_id, worktree_path=str(worktree))

    pack = build_blind_review_pack(
        RUN, target=task_id, ledger=db, paths=paths, include_context_pack=False
    )
    # The pack binds a canonical PATCH hash while observed.diff_sha256 is the WORKSPACE hash.
    assert pack.diff_sha256 != _stored_observed(db, task_id)["diff_sha256"]

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 broke at src/app.py:1.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta=parse_blind_review_pack_metadata(pack.pack_path),
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not receipts[0].excerpt.startswith("stale review target binding:")
    assert cwd_record.is_file()
    assert Path(cwd_record.read_text(encoding="utf-8")).resolve() == worktree.resolve()
    assert not (worktree / "replay_cwd.txt").exists()
    assert not (root / "replay_cwd.txt").exists()


def test_replay_stale_workspace_diff_missing_diff_never_executes(db, tmp_path):
    marker = tmp_path / "ran.txt"
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(marker, 0)}]))
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        meta={"diff_sha256": ""},
    )

    assert [receipt.criterion_id for receipt in receipts] == ["gate"]
    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].excerpt.startswith("stale review target binding:")
    assert not marker.exists()


def _live_workspace_sha(root: Path, run_id: str = RUN) -> str:
    """Canonical live `workspace_diff` hash for a hand-written pack fixture."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_live_workspace_diff_sha256

    paths = resolve_paths()
    baseline = paths.runs_dir / run_id / "baseline_snapshot"
    if not baseline.is_dir() and not (root / ".git").exists():
        baseline.mkdir(parents=True, exist_ok=True)
    return compute_live_workspace_diff_sha256(root, run_dir=paths.runs_dir / run_id) or ""


def _workspace_diff_pack(db, tmp_path, *, cwd_record: Path | None = None):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack

    paths = resolve_paths()
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(
                _frozen_contract([{"id": "gate", "cmd": _cwd_record_cmd(0, cwd_record)}])
            ),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    return root, pack


def test_replay_workspace_diff_runs_in_isolated_copy_and_never_touches_live_root(
    db, tmp_path, monkeypatch
):
    """The BLOCKER fix: no command may run in `project_root`, no tree state is restored there."""
    from oh_bros.quality import review_replay
    from oh_bros.quality.blind_review import parse_blind_review_pack_metadata

    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack

    paths = resolve_paths()
    cwd_record = tmp_path / "recorded-cwd.txt"
    code = (
        "import os; from pathlib import Path; "
        f"Path({str(cwd_record)!r}).write_text(os.getcwd()); "
        f"Path({SOURCE!r}).write_text('amount = 99' + chr(10)); "
        "Path('user-note.txt').unlink(missing_ok=True); "
        "Path('check-artifact.txt').write_text('artifact')"
    )
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(
                _frozen_contract([{"id": "gate", "cmd": f'"{sys.executable}" -c {json.dumps(code)}'}])
            ),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    user_note = root / "user-note.txt"
    user_note.write_text("saved by the user\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    reviewer_dir = tmp_path / "reviewer-clean-checkout"
    reviewer_dir.mkdir()
    restored: list[Path] = []
    real_restore = review_replay.restore_tree_state

    def record_restore(state):
        restored.append(Path("called"))
        return real_restore(state)

    monkeypatch.setattr(review_replay, "restore_tree_state", record_restore)

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected pkg/amount.py:1.",
        verdict="pass",
        meta=parse_blind_review_pack_metadata(pack.pack_path),
        work_dir=reviewer_dir,
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    isolated_cwd = Path(cwd_record.read_text(encoding="utf-8")).resolve()
    assert isolated_cwd != root.resolve()
    assert "ohbros-review-replay-" in isolated_cwd.name
    assert not isolated_cwd.exists()  # temp copy removed in `finally`
    # ZERO writes/deletes on the live project root, including the user's untracked file.
    assert (root / SOURCE).read_text(encoding="utf-8") == "amount = 2\n"
    assert user_note.read_text(encoding="utf-8") == "saved by the user\n"
    assert not (root / "check-artifact.txt").exists()
    assert not (reviewer_dir / "check-artifact.txt").exists()
    assert restored == []  # tree-state restoration never ran at all for workspace_diff


def test_replay_workspace_diff_post_pack_mutation_is_stale(db, tmp_path):
    from oh_bros.quality.blind_review import parse_blind_review_pack_metadata

    root, pack = _workspace_diff_pack(db, tmp_path)
    meta = parse_blind_review_pack_metadata(pack.pack_path)
    (root / SOURCE).write_text("amount = 3\n", encoding="utf-8")

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected pkg/amount.py:1.",
        verdict="pass",
        meta=meta,
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert all("live workspace_diff" in receipt.excerpt for receipt in receipts)
    assert not (root / "replay_cwd.txt").exists()


def test_replay_workspace_diff_pass_failing_check_is_contradicted(db, tmp_path):
    marker = tmp_path / "ran.txt"
    check = _marker_cmd(marker, 1)
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": check}]))
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        meta={"diff_sha256": _live_workspace_sha(root)},
    )

    assert [receipt.criterion_id for receipt in receipts] == ["gate"]
    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].exit_code == 1
    assert receipts[0].cmd == check
    assert marker.is_file()


def test_replay_workspace_diff_pass_caps_approved_checks_at_five(db, tmp_path):
    checks = [{"id": f"gate-{index}", "cmd": _py_cmd(0)} for index in range(7)]
    root = _plain_project(tmp_path, _frozen_contract(checks))
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        meta={"diff_sha256": _live_workspace_sha(root)},
    )

    assert [receipt.criterion_id for receipt in receipts] == [f"gate-{index}" for index in range(5)]
    assert [receipt.verdict for receipt in receipts] == ["reproduced"] * 5


def test_replay_workspace_diff_scoped_review_paths_ignores_unrelated_dirty_file(db, tmp_path):
    """A dirty file outside `review_paths` must never make a scoped review look stale."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    root = _git_repo(
        tmp_path,
        {
            "src/a.py": "a = 1\n",
            "src/b.py": "b = 1\n",
            ".oh-bros.yaml": json.dumps(_frozen_contract([{"id": "gate", "cmd": _py_cmd(0)}])),
        },
    )
    (root / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    (root / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN,
        target="workspace_diff",
        ledger=db,
        paths=paths,
        review_paths=["src/a.py"],
        include_context_pack=False,
    )

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/a.py:1.",
        verdict="pass",
        meta=parse_blind_review_pack_metadata(pack.pack_path),
        review_paths=["src/a.py"],
    )

    assert [receipt.criterion_id for receipt in receipts] == ["gate"]
    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not receipts[0].excerpt.startswith("stale review target binding:")


def test_replay_workspace_diff_review_paths_aligns_spec_digest_with_integrated_briefs(db, tmp_path):
    """Scoped replay binds `spec_digest` to `_integrated_write_briefs(tasks)` like the pack does."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import (
        build_blind_review_pack,
        compute_spec_digest,
        parse_blind_review_pack_metadata,
    )

    paths = resolve_paths()
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            "src/a.py": "a = 1\n",
            "src/b.py": "b = 1\n",
            ".oh-bros.yaml": json.dumps(_frozen_contract([{"id": "gate", "cmd": _py_cmd(0)}])),
        },
    )
    (root / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    (root / "src" / "b.py").write_text("b = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    write_id = _prepare_write(db, root, request_id="scoped-spec-write")
    db.mark_task_integrated(run_id=RUN, task_id=write_id, status="merged", commit_sha="0" * 40)
    write_row = db.get_task(write_id)
    assert write_row is not None
    write_brief = TaskBrief.model_validate_json(write_row["brief_json"])
    expected_spec = compute_spec_digest([write_brief])
    assert expected_spec != compute_spec_digest([])

    pack = build_blind_review_pack(
        RUN,
        target="workspace_diff",
        ledger=db,
        paths=paths,
        review_paths=["src/a.py"],
        include_context_pack=False,
    )
    meta = parse_blind_review_pack_metadata(pack.pack_path)
    assert meta["spec_digest"] == expected_spec

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/a.py:1.",
        verdict="pass",
        meta=meta,
        review_paths=["src/a.py"],
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not receipts[0].excerpt.startswith("stale review target binding:")


def test_replay_cleans_check_created_artifacts_in_exec_cwd(db, tmp_path):
    """Replay captures/restores the tree, so checks never dirty the reviewed workspace."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    code = (
        "from pathlib import Path; "
        f"Path({SOURCE!r}).write_text('amount = 99' + chr(10)); "
        "Path('.coverage').write_text('cov'); "
        "Path('replay_cwd.txt').write_text('tmp')"
    )
    artifact_cmd = f'"{sys.executable}" -c {json.dumps(code)}'
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(_frozen_contract([{"id": "gate", "cmd": artifact_cmd}])),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN,
        target="workspace_diff",
        ledger=db,
        paths=paths,
        review_paths=[SOURCE],
        include_context_pack=False,
    )

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text=f"Verdict: pass\nInspected {SOURCE}:1.",
        verdict="pass",
        meta=parse_blind_review_pack_metadata(pack.pack_path),
        review_paths=[SOURCE],
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not (root / ".coverage").exists()
    assert not (root / "replay_cwd.txt").exists()
    assert (root / SOURCE).read_text(encoding="utf-8") == "amount = 2\n"


def test_replay_task_id_overlays_frozen_tests_on_tampered_worktree(db, tmp_path):
    """A tampered worker test can never turn a legitimate `fail` finding into `contradicted`."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_spec_digest
    from oh_bros.quality.verifier import freeze_test_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    base = "c" * 40
    frozen_source = tmp_path / "frozen-source"
    (frozen_source / "tests").mkdir(parents=True)
    (frozen_source / "tests" / "test_gate.py").write_text("raise SystemExit(1)\n", encoding="utf-8")
    freeze_dir = freeze_test_paths(
        source_root=frozen_source,
        run_dir=paths.runs_dir / RUN,
        frozen_paths=["tests/**"],
        base_commit=base,
    )
    assert freeze_dir is not None and (freeze_dir / "manifest.json").is_file()

    worktree = tmp_path / "worker-worktree"
    (worktree / "tests").mkdir(parents=True)
    tampered = "raise SystemExit(0)\n"
    (worktree / "tests" / "test_gate.py").write_text(tampered, encoding="utf-8")

    check = f'"{sys.executable}" tests/test_gate.py'
    task_id, brief = _target_task(
        db,
        root,
        request_id="replay-frozen-overlay",
        check=check,
        frozen_paths=["tests/**"],
    )
    db.set_task_base_commit_used(task_id, base)
    db.set_task_paths(task_id, worktree_path=str(worktree))

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert receipts[0].exit_code == 1
    assert "tampering" in receipts[0].excerpt
    # The frozen overlay and the tree-state restore leave the worker's exact bytes in place.
    assert (worktree / "tests" / "test_gate.py").read_text(encoding="utf-8") == tampered


def test_replay_passing_integration_and_task_reviews_return_no_receipts(db, tmp_path):
    marker = tmp_path / "ran.txt"
    root = _plain_project(tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(marker, 0)}]))
    task_id, _brief = _target_task(db, root, request_id="replay-noop")

    assert _replay(
        db, root, review_target="integration", review_text="Verdict: pass", verdict="pass",
        meta={"integration_state_id": "", "diff_sha256": DIFF_SHA},
    ) == []
    assert _replay(
        db, root, review_target=task_id, review_text="Verdict: pass", verdict="pass",
        meta={"diff_sha256": DIFF_SHA},
    ) == []
    assert not marker.exists()


# ── MCP report-submit wiring ─────────────────────────────────────────────────


def test_report_submit_read_only_clears_diff_files(db, tmp_path):
    from oh_bros.mcp_server import oh_bros_report_submit
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    pack = _write_pack(paths, RUN, target="workspace_diff", target_files=["src/app.py"], omitted=[], diff_sha=_live_workspace_sha(root))
    task_id, lease_token = _native_review_task(db, root, pack)

    report = "Verdict: pass\nInspected src/app.py:1."
    denied = json.loads(oh_bros_report_submit(RUN, task_id, report, files_touched=["src/app.py"], lease_token=lease_token))
    assert denied["error"] == "Read-only native tasks cannot report file edits"
    _submit(task_id, lease_token, report)

    observed = _stored_observed(db, task_id)
    assert observed["diff_files"] == []
    assert observed["review_verdict"] == "pass"


def test_report_submit_truncated_pack_with_host_reads_passes(db, tmp_path):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    pack = _write_pack(
        paths, RUN, target="workspace_diff", target_files=TARGET_FILES, omitted=[OMITTED],
        diff_sha=_live_workspace_sha(root),
    )
    task_id, lease_token = _native_review_task(db, root, pack)
    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / "a1"
    attempt_dir.mkdir(parents=True)
    (attempt_dir / HOST_READ_FILES_NAME).write_text(
        json.dumps({"path": str(root / OMITTED)}) + "\n", encoding="utf-8"
    )

    _submit(task_id, lease_token, "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "pass"
    assert observed["review_coverage_ok"] is True
    assert observed["review_read_files"] == [str(root / OMITTED).replace("\\", "/")]
    assert observed["uncovered_diff_files"] == []


def test_report_submit_truncated_pack_missing_host_read_is_unverified(db, tmp_path):
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    pack = _write_pack(
        paths, RUN, target="workspace_diff", target_files=TARGET_FILES, omitted=[OMITTED],
        diff_sha=_live_workspace_sha(root),
    )
    task_id, lease_token = _native_review_task(db, root, pack)

    _submit(task_id, lease_token, "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "unverified"
    assert observed["review_coverage_ok"] is False
    assert observed["uncovered_diff_files"] == [OMITTED]
    assert observed["review_read_files"] == []


def test_report_submit_pass_citing_never_changed_file_is_unverified(db, tmp_path):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    pack = _write_pack(
        paths, RUN, target="workspace_diff", target_files=TARGET_FILES, omitted=[OMITTED],
        diff_sha=_live_workspace_sha(root),
    )
    task_id, lease_token = _native_review_task(db, root, pack)
    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / "a1"
    attempt_dir.mkdir(parents=True)
    (attempt_dir / HOST_READ_FILES_NAME).write_text(
        json.dumps({"path": OMITTED}) + "\n", encoding="utf-8"
    )

    _submit(task_id, lease_token, "Verdict: pass\nInspected never_changed.py:12 and README.md:3.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "unverified"
    assert observed["review_coverage_ok"] is False
    assert observed["uncovered_diff_files"] == sorted(TARGET_FILES)


def test_report_submit_workspace_diff_replay_contradiction_downgrades(db, tmp_path):
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    marker = tmp_path / "replayed.txt"
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "replay-gate", "cmd": _marker_cmd(marker, 1)}])
    )
    pack = _write_pack(paths, RUN, target="workspace_diff", target_files=[SOURCE], omitted=[], diff_sha=_live_workspace_sha(root))
    task_id, lease_token = _native_review_task(db, root, pack)

    _submit(task_id, lease_token, "Verdict: pass\nInspected pkg/amount.py:1; no regression found.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "fail"
    assert observed["review_coverage_ok"] is True
    assert [receipt["criterion_id"] for receipt in observed["replay_receipts"]] == ["replay-gate"]
    assert [receipt["verdict"] for receipt in observed["replay_receipts"]] == ["contradicted"]
    assert marker.is_file()


def test_report_submit_workspace_diff_replay_inconclusive_downgrades(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack

    paths = resolve_paths()
    marker = tmp_path / "replayed.txt"
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(
                _frozen_contract([{"id": "replay-gate", "cmd": _marker_cmd(marker, 0)}])
            ),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    # Post-pack mutation: the live workspace no longer matches the reviewed state.
    (root / SOURCE).write_text("amount = 3\n", encoding="utf-8")
    task_id, lease_token = _native_review_task(db, root, pack.pack_path)

    _submit(task_id, lease_token, "Verdict: pass\nInspected pkg/amount.py:1; no regression found.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "unverified"
    assert observed["review_coverage_ok"] is True
    assert [receipt["verdict"] for receipt in observed["replay_receipts"]] == ["inconclusive"]
    assert "live workspace_diff" in observed["replay_receipts"][0]["excerpt"]
    assert not marker.exists()


def test_report_submit_target_mismatch_resets_pack_metadata(db, tmp_path):
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    pack = _write_pack(
        paths,
        RUN,
        target="integration",
        target_files=TARGET_FILES,
        omitted=[OMITTED],
    )
    task_id, lease_token = _native_review_task(db, root, pack)

    _submit(task_id, lease_token, "Verdict: pass\nInspected src/app.py:1 and src/hooks_cmd.py:2.")

    observed = _stored_observed(db, task_id)
    # Mismatched pack `truncated`/`target_diff_files`/`p0_p1_omitted_files` never leak into evidence.
    assert observed["review_coverage_ok"] is True
    assert observed["uncovered_diff_files"] == []
    assert observed["diff_sha256"] == ""


# ── Runner wiring ────────────────────────────────────────────────────────────


def _prepare_write(db, root: Path, *, request_id: str = "write", task_profile: str | None = None) -> str:
    brief = TaskBrief(
        goal="Adjust amount",
        risk="low",
        access=AccessMode.WRITE,
        write_scope=[SOURCE],
        acceptance_criteria=[AcceptanceCriterion(id="check", text="Check the amount", check="echo ok")],
        task_profile=task_profile,
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id=request_id,
        project_root=str(root),
        brief=brief,
        agent_id="codex",
        family="openai",
        model="openai-flagship",
        effort="xhigh",
    )
    return str(row["task_id"])


def test_runner_forwards_base_replay_context(db, tmp_path, monkeypatch):
    from oh_bros import runner
    from oh_bros.quality import verifier
    from test_windows_sandbox_policy import _RecordedWorker

    _save_agent(db)
    root = _git_repo(
        tmp_path,
        {SOURCE: "amount = 1\n", ".oh-bros.yaml": '{"hydration":{"mode":"none"},"verification":{"baseline_required":false}}'},
    )
    captured: dict = {}

    def fake_verify(**kwargs):
        captured.update(kwargs)
        return verifier.VerificationSummary(all_passed=True)

    def write_and_report(*args, cwd, **kwargs):
        (Path(cwd) / SOURCE).write_text("amount = 2\n", encoding="utf-8")
        return _RecordedWorker(
            [{"type": "item.completed", "item": {"type": "agent_message", "text": "## Status\ndone\n\n## Summary\nChanged."}}]
        )

    task_id = _prepare_write(db, root, task_profile="bugfix")
    monkeypatch.setattr(runner, "spawn_managed_process", write_and_report)
    monkeypatch.setattr(runner, "verify_with_frozen_overlay", fake_verify)

    observed = runner.execute_task(task_id).observed

    assert observed.exit_code == 0
    assert captured["base_commit"]
    assert captured["task_profile"] == "bugfix"
    assert captured["changed_files"] == [SOURCE]


def test_runner_cli_review_persists_coverage_reads_and_replay(db, tmp_path, monkeypatch):
    from oh_bros import runner
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack
    from test_windows_sandbox_policy import _RecordedWorker

    _save_agent(db)
    paths = resolve_paths()
    marker = tmp_path / "replayed.txt"
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(
                _frozen_contract([{"id": "replay-gate", "cmd": _marker_cmd(marker, 1)}])
            ),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    ).pack_path
    review_brief = TaskBrief(
        goal="Review the amount change",
        role="verify_review",
        access=AccessMode.READ_ONLY,
        review_target="workspace_diff",
        upstream_refs=[str(pack)],
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="cli-review",
        project_root=str(root),
        brief=review_brief,
        agent_id="codex",
        family="openai",
        model="openai-flagship",
        effort="xhigh",
    )
    task_id = str(row["task_id"])
    report = "## Status\ndone\n\n## Summary\nReviewed.\n\nVerdict: pass\nInspected pkg/amount.py:1."
    events = [
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": "Read", "input": {"file_path": SOURCE}}]},
        },
        {"type": "item.completed", "item": {"type": "agent_message", "text": report}},
    ]

    def read_and_report(*args, cwd, **kwargs):
        return _RecordedWorker(events)

    monkeypatch.setattr(runner, "spawn_managed_process", read_and_report)

    observed = runner.execute_task(task_id).observed

    stored = _stored_observed(db, task_id)
    for snapshot in (observed.model_dump(), stored):
        assert snapshot["review_coverage_ok"] is True
        assert snapshot["uncovered_diff_files"] == []
        # Relative CLI receipts are resolved against the reviewer's own worktree before evaluation.
        assert len(snapshot["review_read_files"]) == 1
        read_path = snapshot["review_read_files"][0]
        assert Path(read_path).is_absolute() and read_path.endswith("amount.py")
        assert Path(read_path).is_relative_to(Path(snapshot["cwd"]))
        assert [receipt["verdict"] for receipt in snapshot["replay_receipts"]] == ["contradicted"]
        assert snapshot["review_verdict"] == "fail"
    assert marker.is_file()


def test_runner_workspace_diff_replay_inconclusive_downgrades_to_unverified(db, tmp_path, monkeypatch):
    from oh_bros import runner
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack
    from test_windows_sandbox_policy import _RecordedWorker

    _save_agent(db)
    paths = resolve_paths()
    marker = tmp_path / "replayed.txt"
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(
                _frozen_contract([{"id": "replay-gate", "cmd": _marker_cmd(marker, 0)}])
            ),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    ).pack_path
    # Mutate the live workspace AFTER the pack was built: replay must detect the stale binding.
    (root / SOURCE).write_text("amount = 3\n", encoding="utf-8")
    review_brief = TaskBrief(
        goal="Review the amount change",
        role="verify_review",
        access=AccessMode.READ_ONLY,
        review_target="workspace_diff",
        upstream_refs=[str(pack)],
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="cli-review-stale",
        project_root=str(root),
        brief=review_brief,
        agent_id="codex",
        family="openai",
        model="openai-flagship",
        effort="xhigh",
    )
    task_id = str(row["task_id"])
    report = "## Status\ndone\n\n## Summary\nReviewed.\n\nVerdict: pass\nInspected pkg/amount.py:1."

    def read_and_report(*args, cwd, **kwargs):
        return _RecordedWorker(
            [{"type": "item.completed", "item": {"type": "agent_message", "text": report}}]
        )

    monkeypatch.setattr(runner, "spawn_managed_process", read_and_report)

    observed = runner.execute_task(task_id).observed

    stored = _stored_observed(db, task_id)
    for snapshot in (observed.model_dump(), stored):
        assert snapshot["review_verdict"] == "unverified"
        assert [receipt["verdict"] for receipt in snapshot["replay_receipts"]] == ["inconclusive"]
        assert "live workspace_diff" in snapshot["replay_receipts"][0]["excerpt"]


def test_runner_cli_task_id_review_includes_target_worktree_in_expected_roots(
    db, tmp_path, monkeypatch
):
    from oh_bros import runner
    from oh_bros.paths import resolve_paths
    from test_windows_sandbox_policy import _RecordedWorker

    _save_agent(db)
    paths = resolve_paths()
    root = _git_repo(
        tmp_path,
        {SOURCE: "amount = 1\n", ".oh-bros.yaml": json.dumps(_frozen_contract([]))},
    )
    db.ensure_run(RUN, str(root))
    target_id = _prepare_write(db, root, request_id="cli-task-review-target")
    target_worktree = tmp_path / "target-worktree"
    target_worktree.mkdir()
    db.set_task_paths(target_id, worktree_path=str(target_worktree))
    pack = _write_pack(paths, RUN, target=target_id, target_files=[SOURCE], omitted=[])
    review_brief = TaskBrief(
        goal="Review the target task",
        role="verify_review",
        access=AccessMode.READ_ONLY,
        review_target=target_id,
        upstream_refs=[str(pack)],
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="cli-task-review",
        project_root=str(root),
        brief=review_brief,
        agent_id="codex",
        family="openai",
        model="openai-flagship",
        effort="xhigh",
    )
    review_task_id = str(row["task_id"])
    report = (
        "## Status\ndone\n\n## Summary\nReviewed.\n\n"
        "Verdict: pass\nInspected pkg/amount.py:1; invariant holds."
    )
    captured: dict = {}
    real_evaluate = runner.evaluate_review_evidence

    def capture(*args, **kwargs):
        captured.update(kwargs)
        return real_evaluate(*args, **kwargs)

    def read_and_report(*args, cwd, **kwargs):
        return _RecordedWorker(
            [{"type": "item.completed", "item": {"type": "agent_message", "text": report}}]
        )

    monkeypatch.setattr(runner, "evaluate_review_evidence", capture)
    monkeypatch.setattr(runner, "spawn_managed_process", read_and_report)

    runner.execute_task(review_task_id)

    # ONLY the reviewed target worktree: never the live project root or the reviewer's worktree.
    assert captured["expected_root"] == [str(target_worktree)]


def test_runner_cli_task_id_review_rejects_relative_read_from_base_worktree(
    db, tmp_path, monkeypatch
):
    from oh_bros import runner
    from oh_bros.paths import resolve_paths
    from test_windows_sandbox_policy import _RecordedWorker

    _save_agent(db)
    paths = resolve_paths()
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            OMITTED: "hooks = 1\n",
            ".oh-bros.yaml": json.dumps(_frozen_contract([])),
        },
    )
    db.ensure_run(RUN, str(root))
    target_id = _prepare_write(db, root, request_id="cli-task-read-target")
    target_worktree = tmp_path / "target-read-worktree"
    target_worktree.mkdir()
    db.set_task_paths(target_id, worktree_path=str(target_worktree))
    pack = _write_pack(
        paths, RUN, target=target_id, target_files=[SOURCE, OMITTED], omitted=[OMITTED]
    )
    review_brief = TaskBrief(
        goal="Review the target task",
        role="verify_review",
        access=AccessMode.READ_ONLY,
        review_target=target_id,
        upstream_refs=[str(pack)],
    )
    row, _ = db.prepare_task(
        run_id=RUN,
        request_id="cli-task-read-review",
        project_root=str(root),
        brief=review_brief,
        agent_id="codex",
        family="openai",
        model="openai-flagship",
        effort="xhigh",
    )
    review_task_id = str(row["task_id"])
    report = (
        "## Status\ndone\n\n## Summary\nReviewed.\n\n"
        f"Verdict: pass\nInspected {SOURCE}:1 and {OMITTED}:2."
    )
    events = [
        {
            "type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": "Read", "input": {"file_path": OMITTED}}]},
        },
        {"type": "item.completed", "item": {"type": "agent_message", "text": report}},
    ]
    captured: dict = {}
    real_evaluate = runner.evaluate_review_evidence

    def capture(*args, **kwargs):
        captured.update(kwargs)
        return real_evaluate(*args, **kwargs)

    def read_and_report(*args, cwd, **kwargs):
        return _RecordedWorker(events)

    monkeypatch.setattr(runner, "evaluate_review_evidence", capture)
    monkeypatch.setattr(runner, "spawn_managed_process", read_and_report)

    runner.execute_task(review_task_id)

    stored = _stored_observed(db, review_task_id)
    assert captured["expected_root"] == [str(target_worktree)]
    # The receipt points INSIDE the reviewer's base worktree, not the target worktree: rejected.
    assert stored["review_coverage_ok"] is False
    assert stored["uncovered_diff_files"] == [OMITTED]
    assert stored["review_verdict"] == "unverified"


# ── R3: pack-pinned catalog / contract digest / scoped freeze / tampering ────


def test_replay_workspace_diff_post_pack_contract_swap_is_stale(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    swapped_marker = tmp_path / "swapped.txt"
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(_frozen_contract([{"id": "gate", "cmd": _py_cmd(0)}])),
        },
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    meta = parse_blind_review_pack_metadata(pack.pack_path)
    assert meta["contract_sha256"]
    # Same criterion id, attacker-chosen new command: the pinned digest must reject it.
    (root / ".oh-bros.yaml").write_text(
        json.dumps(_frozen_contract([{"id": "gate", "cmd": _marker_cmd(swapped_marker, 0)}])),
        encoding="utf-8",
    )

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected pkg/amount.py:1.",
        verdict="pass",
        meta=meta,
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert "project contract sha256" in receipts[0].excerpt
    assert not swapped_marker.exists()


def test_replay_pack_pinned_catalog_never_uses_live_contract_commands(db, tmp_path):
    from oh_bros.quality.blind_review import compute_spec_digest

    pinned_marker = tmp_path / "pinned.txt"
    live_marker = tmp_path / "live.txt"
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(live_marker, 0)}])
    )
    task_id, brief = _target_task(db, root, request_id="pinned-catalog-replay")
    pinned_cmd = _marker_cmd(pinned_marker, 0)

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\ngate regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "spec_digest": compute_spec_digest([brief]),
            "diff_sha256": DIFF_SHA,
            "approved_checks": json.dumps({"gate": pinned_cmd}),
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].cmd == pinned_cmd
    assert pinned_marker.is_file()
    assert not live_marker.exists()


def test_replay_workspace_diff_empty_frozen_checks_stale_pass_binds(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    root = _git_repo(
        tmp_path, {SOURCE: "amount = 1\n", ".oh-bros.yaml": json.dumps(_frozen_contract([]))}
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    meta = parse_blind_review_pack_metadata(pack.pack_path)
    assert json.loads(meta["approved_checks"]) == {}
    (root / SOURCE).write_text("amount = 3\n", encoding="utf-8")

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected pkg/amount.py:1.",
        verdict="pass",
        meta=meta,
    )

    assert [receipt.criterion_id for receipt in receipts] == ["workspace_diff:binding"]
    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].excerpt.startswith(
        "stale review target binding: live workspace_diff"
    )


def test_report_submit_empty_frozen_checks_stale_pass_downgrades(db, tmp_path):
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack

    paths = resolve_paths()
    root = _git_repo(
        tmp_path, {SOURCE: "amount = 1\n", ".oh-bros.yaml": json.dumps(_frozen_contract([]))}
    )
    (root / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    (root / SOURCE).write_text("amount = 3\n", encoding="utf-8")
    task_id, lease_token = _native_review_task(db, root, pack.pack_path)

    _submit(task_id, lease_token, "Verdict: pass\nInspected pkg/amount.py:1.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "unverified"
    assert [receipt["criterion_id"] for receipt in observed["replay_receipts"]] == [
        "workspace_diff:binding"
    ]
    assert observed["replay_receipts"][0]["verdict"] == "inconclusive"


def _integration_freeze_repo(tmp_path: Path, db, *, snapshot: bool) -> tuple[Path, Path]:
    from oh_bros import bench
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.verifier import freeze_test_paths

    marker = tmp_path / "frozen-check-ran.txt"
    contract = _frozen_contract(
        [],
        path_gates=[
            {"id": "PG-SRC", "paths": ["src/**"], "frozen_paths": ["tests/**"], "cmd": _marker_cmd(marker, 0)},
            {"id": "PG-DOC", "paths": ["docs/**"], "frozen_paths": ["docs/**"], "cmd": _py_cmd(0)},
        ],
    )
    root = _git_repo(
        tmp_path,
        {
            SOURCE: "amount = 1\n",
            ".oh-bros.yaml": json.dumps(contract),
            # Unique bytes keep each test's base commit (and thus freeze-dir key) distinct.
            "tests/test_frozen.py": f"assert {tmp_path.name!r}\n",
        },
    )
    branch = bench._run_git(root, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
    base = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    db.ensure_run(RUN, str(root))
    db.set_run_integration_info(RUN, branch=branch, worktree=str(root))
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute("UPDATE runs SET base_commit=? WHERE run_id=?", (base, RUN))
    if snapshot:
        freeze_test_paths(
            source_root=root,
            run_dir=resolve_paths().runs_dir / RUN,
            frozen_paths=["tests/**"],
            base_commit=base,
        )
    return root, marker


def _integration_freeze_meta(root: Path) -> dict[str, str]:
    from oh_bros import bench
    from oh_bros.quality.blind_review import compute_spec_digest

    tip = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    return {
        "integration_state_id": f"git:{tip}",
        "spec_digest": compute_spec_digest([]),
        "diff_sha256": DIFF_SHA,
        "target_diff_files": json.dumps(["src/app.py"]),
    }


def test_replay_integration_freezes_only_scope_overlapping_path_gates(db, tmp_path):
    from oh_bros.quality import review_replay
    from oh_bros.workspace.project_contract import load_project_contract

    root, marker = _integration_freeze_repo(tmp_path, db, snapshot=True)
    assert review_replay._replay_frozen_patterns(
        review_target="integration",
        tasks=[],
        target_brief=None,
        contract=load_project_contract(root),
        changed_files=["src/app.py"],
    ) == ["tests/**"]

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\npath gate regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="PG-SRC")],
        meta=_integration_freeze_meta(root),
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"], receipts[0].excerpt
    assert marker.is_file()


@pytest.mark.parametrize("profile, failure, runs", [
    ("bugfix", None, 1), ("BUG_FIX", None, 1), ("feature", None, 3),
    ("bugfix", "launch", 3), ("bugfix", "timeout", 3), ("bugfix", "tampered", 3),
])
def test_bugfix_writer_replay_shares_only_valid_observations(db, tmp_path, monkeypatch, profile, failure, runs):
    from unittest.mock import Mock

    from oh_bros.quality import review_replay
    from oh_bros.quality.blind_review import compute_spec_digest

    root = _plain_project(tmp_path)
    target, brief = _target_task(db, root, request_id="writer", writer_profile=profile)
    hits = tmp_path / "hits.txt"
    command = _m5b_hit_cmd(hits, 0)
    specs = {"first": _m5b_spec(command), "again": _m5b_spec(command), "red": _m5b_spec(command, "expect_red")}
    meta = {"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA, "approved_check_specs": json.dumps(specs)}
    if failure:
        run = Mock(side_effect=OSError() if failure == "launch" else None, return_value=(
            review_replay.TIMEOUT_EXIT_CODE if failure == "timeout" else 0, "", [SOURCE] if failure == "tampered" else [],
        ))
        monkeypatch.setattr(review_replay, "_run_replay_check", run)
    for attempt in (1, 2):
        receipts = _replay(
            db, root, review_target=target, review_text="Verdict: fail", verdict="fail",
            findings=[ParsedFinding(severity="high", criterion_id=name) for name in specs], meta=meta,
        )
        assert [receipt.criterion_id for receipt in receipts] == list(specs)
        if failure:
            assert run.call_count == runs * attempt
            assert all(receipt.verdict == "inconclusive" for receipt in receipts)
        else:
            assert [receipt.verdict for receipt in receipts] == ["contradicted", "contradicted", "reproduced"]
            assert hits.read_text() == str(runs * attempt)


def test_integration_replays_same_command_once_per_review_with_per_id_verdicts(db, tmp_path):
    root, _ = _integration_freeze_repo(tmp_path, db, snapshot=True)
    hits = tmp_path / "hits.txt"
    command = _m5b_hit_cmd(hits, 0)
    specs = {
        "first": _m5b_spec(command), "other": _m5b_spec(_py_cmd(1)),
        "again": _m5b_spec(command), "red": _m5b_spec(command, "expect_red"),
    }
    meta = _integration_freeze_meta(root)
    meta["approved_check_specs"] = json.dumps(specs)

    for review_number in (1, 2):
        receipts = _replay(
            db, root, review_target="integration", review_text="Verdict: fail", verdict="fail",
            findings=[ParsedFinding(severity="high", criterion_id=name) for name in specs], meta=meta,
        )
        assert [receipt.criterion_id for receipt in receipts] == list(specs)
        assert [receipt.verdict for receipt in receipts] == [
            "contradicted", "reproduced", "contradicted", "reproduced",
        ]
        assert hits.read_text() == str(review_number)


def test_replay_integration_missing_freeze_snapshot_fails_closed(db, tmp_path):
    root, marker = _integration_freeze_repo(tmp_path, db, snapshot=False)

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\npath gate regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="PG-SRC")],
        meta=_integration_freeze_meta(root),
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].excerpt == "frozen-test snapshot missing or unreadable"
    assert not marker.exists()


def test_replay_sharded_integration_uses_full_batch_freeze_snapshot(db, tmp_path):
    """A `review_paths` shard must still resolve the integrator's FULL-batch freeze snapshot.

    The integrator materializes the integration snapshot from EVERY file the merged batch changed
    (here `src/auth.py` AND `src/billing/pay.py`), so both `path_gates` contribute frozen paths.
    The sharded pack lists only `src/auth.py`; replaying with that filtered subset computes a
    different freeze-dir hash and wrongly fails closed with a missing snapshot.
    """
    from oh_bros import bench
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_spec_digest
    from oh_bros.quality.verifier import freeze_test_paths

    marker = tmp_path / "sharded-check-ran.txt"
    contract = _frozen_contract(
        [],
        path_gates=[
            {
                "id": "PG-AUTH",
                "paths": ["src/auth.py"],
                "frozen_paths": ["tests/test_core.py"],
                "cmd": _marker_cmd(marker, 0),
            },
            {
                "id": "PG-BILL",
                "paths": ["src/billing/**"],
                "frozen_paths": ["tests/test_billing.py"],
                "cmd": _py_cmd(0),
            },
        ],
    )
    root = _git_repo(
        tmp_path,
        {
            "src/auth.py": "auth = 1\n",
            "src/billing/pay.py": "pay = 1\n",
            "tests/test_core.py": "assert True\n",
            "tests/test_billing.py": "assert True\n",
            ".oh-bros.yaml": json.dumps(contract),
        },
    )
    base = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    (root / "src" / "auth.py").write_text("auth = 2\n", encoding="utf-8")
    (root / "src" / "billing" / "pay.py").write_text("pay = 2\n", encoding="utf-8")
    bench._run_git(root, "add", "-A")
    bench._run_git(
        root,
        "-c",
        "user.name=OhBrosBench",
        "-c",
        "user.email=bench@example.invalid",
        "commit",
        "-m",
        "batch",
    )
    branch = bench._run_git(root, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
    tip = bench._run_git(root, "rev-parse", "HEAD").stdout.strip()
    db.ensure_run(RUN, str(root))
    db.set_run_integration_info(RUN, branch=branch, worktree=str(root))
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute("UPDATE runs SET base_commit=? WHERE run_id=?", (base, RUN))
    freeze_test_paths(
        source_root=root,
        run_dir=resolve_paths().runs_dir / RUN,
        frozen_paths=["tests/test_core.py", "tests/test_billing.py"],
        base_commit=base,
    )
    meta = {
        "integration_state_id": f"git:{tip}",
        "spec_digest": compute_spec_digest([]),
        "diff_sha256": DIFF_SHA,
        # Sharded pack: only this review's shard, not the second gate's changed file.
        "target_diff_files": json.dumps(["src/auth.py"]),
    }

    receipts = _replay(
        db,
        root,
        review_target="integration",
        review_text="Verdict: fail\nPG-AUTH regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="PG-AUTH")],
        meta=meta,
        review_paths=["src/auth.py"],
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"], receipts[0].excerpt
    assert receipts[0].excerpt != "frozen-test snapshot missing or unreadable"
    assert marker.is_file()


def test_replay_task_id_tampering_with_green_check_is_inconclusive(db, tmp_path):
    """Tampering elsewhere never turns a GREEN cited check into a `reproduced` failure."""
    import sys as _sys

    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import compute_spec_digest
    from oh_bros.quality.verifier import freeze_test_paths

    base = "c" * 40
    frozen_source = tmp_path / "frozen-source"
    (frozen_source / "tests").mkdir(parents=True)
    (frozen_source / "tests" / "test_gate.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    freeze_dir = freeze_test_paths(
        source_root=frozen_source,
        run_dir=resolve_paths().runs_dir / RUN,
        frozen_paths=["tests/**"],
        base_commit=base,
    )
    assert freeze_dir is not None

    root = _plain_project(tmp_path)
    worktree = tmp_path / "tampered-worktree"
    (worktree / "tests").mkdir(parents=True)
    (worktree / "tests" / "test_gate.py").write_text("raise SystemExit(1)\n", encoding="utf-8")
    check = f'"{_sys.executable}" tests/test_gate.py'
    task_id, brief = _target_task(
        db, root, request_id="green-tamper", check=check, frozen_paths=["tests/**"]
    )
    db.set_task_base_commit_used(task_id, base)
    db.set_task_paths(task_id, worktree_path=str(worktree))

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta={"spec_digest": compute_spec_digest([brief]), "diff_sha256": DIFF_SHA},
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].exit_code == 0
    assert "tampering" in receipts[0].excerpt


def test_replay_task_id_live_git_worktree_post_pack_edit_is_stale(db, tmp_path):
    """The saved `diff.patch` alone cannot detect post-pack edits to a Git target worktree."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata
    from oh_bros.workspace.integrator import export_task_patch_git

    target_wt = _git_repo(tmp_path / "target", {SOURCE: "amount = 1\n"})
    from oh_bros import bench

    base = bench._run_git(target_wt, "rev-parse", "HEAD").stdout.strip()
    root = _plain_project(tmp_path)
    task_id, _brief = _target_task(db, root, request_id="git-worktree-drift")
    (target_wt / SOURCE).write_text("amount = 2\n", encoding="utf-8")
    artifact = tmp_path / "task.diff"
    export_task_patch_git(target_wt, base, artifact)
    _patch_result_observed(
        db, task_id, {"diff_files": [SOURCE], "diff_artifact_ref": str(artifact)}
    )
    db.set_task_base_commit_used(task_id, base)
    db.set_task_paths(task_id, worktree_path=str(target_wt))
    pack = build_blind_review_pack(
        RUN, target=task_id, ledger=db, paths=resolve_paths(), include_context_pack=False
    )
    # Uncommitted post-pack edit: the artifact is unchanged, so only the live tree can prove drift.
    (target_wt / SOURCE).write_text("amount = 3\n", encoding="utf-8")

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta=parse_blind_review_pack_metadata(pack.pack_path),
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert "live target worktree diff" in receipts[0].excerpt


def test_report_submit_integration_host_read_outside_worktree_is_rejected(db, tmp_path):
    from oh_bros.hooks_cmd import HOST_READ_FILES_NAME
    from oh_bros.paths import resolve_paths

    paths = resolve_paths()
    root = _plain_project(tmp_path)
    integration_worktree = tmp_path / "integration-worktree"
    integration_worktree.mkdir()
    pack = _write_pack(
        paths, RUN, target="integration", target_files=[SOURCE, OMITTED], omitted=[OMITTED]
    )
    task_id, lease_token = _native_review_task(
        db, root, pack, request_id="integration-host-read", review_target="integration"
    )
    db.set_run_integration_info(RUN, worktree=str(integration_worktree))
    attempt_dir = paths.runs_dir / RUN / "tasks" / task_id / "a1"
    attempt_dir.mkdir(parents=True)
    (attempt_dir / HOST_READ_FILES_NAME).write_text(
        json.dumps({"path": str(root / OMITTED)}) + "\n", encoding="utf-8"
    )

    _submit(task_id, lease_token, f"Verdict: pass\nInspected {SOURCE}:1 and {OMITTED}:2.")

    observed = _stored_observed(db, task_id)
    assert observed["review_verdict"] == "unverified"
    assert observed["review_coverage_ok"] is False
    assert observed["uncovered_diff_files"] == [OMITTED]


# ── R4: isolation, whole-worktree drift, read lifecycle, check semantics ─────


def test_materialize_isolated_workspace_skips_git_pointer_file(tmp_path):
    """A linked worktree's root `.git` FILE must never be copied into the replay tree."""
    import shutil

    from oh_bros.quality.review_replay import _materialize_isolated_workspace

    root = tmp_path / "linked-worktree"
    (root / "src").mkdir(parents=True)
    (root / ".git").write_text("gitdir: C:/real/repo/.git/worktrees/linked\n", encoding="utf-8")
    (root / ".gitignore").write_text("build/\n", encoding="utf-8")
    (root / "src" / "app.py").write_text("amount = 2\n", encoding="utf-8")

    copied = _materialize_isolated_workspace(root)
    try:
        assert not (copied / ".git").exists()
        assert (copied / ".gitignore").read_text(encoding="utf-8") == "build/\n"
        assert (copied / "src" / "app.py").read_text(encoding="utf-8") == "amount = 2\n"
    finally:
        shutil.rmtree(copied, ignore_errors=True)


def test_replay_task_id_git_worktree_detects_out_of_scope_post_pack_edit(db, tmp_path):
    """The live diff must cover the FULL worktree: an out-of-write-scope post-pack edit is stale."""
    from oh_bros import bench
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata
    from oh_bros.workspace.integrator import export_task_patch_git

    marker = tmp_path / "ran.txt"
    target_wt = _git_repo(tmp_path / "target", {"src/a.py": "a = 1\n"})
    base = bench._run_git(target_wt, "rev-parse", "HEAD").stdout.strip()
    root = _plain_project(tmp_path)
    task_id, brief = _target_task(
        db, root, request_id="git-full-live-diff", check=_marker_cmd(marker, 0)
    )
    scoped = brief.model_copy(update={"write_scope": ["src/a.py"]})
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET brief_json=? WHERE task_id=?",
            (scoped.model_dump_json(), task_id),
        )
    (target_wt / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")
    artifact = tmp_path / "task.diff"
    export_task_patch_git(target_wt, base, artifact, write_scope=["src/a.py"])
    _patch_result_observed(
        db, task_id, {"diff_files": ["src/a.py"], "diff_artifact_ref": str(artifact)}
    )
    db.set_task_base_commit_used(task_id, base)
    db.set_task_paths(task_id, worktree_path=str(target_wt))
    pack = build_blind_review_pack(
        RUN, target=task_id, ledger=db, paths=resolve_paths(), include_context_pack=False
    )
    # Post-pack edit to a file OUTSIDE the task's write scope: the old export ignored it.
    (target_wt / "tests").mkdir()
    (target_wt / "tests" / "test_a.py").write_text(
        "def test_a():\n    assert True\n", encoding="utf-8"
    )

    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta=parse_blind_review_pack_metadata(pack.pack_path),
    )

    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert "live target worktree diff" in receipts[0].excerpt
    assert not marker.is_file()


def test_replay_task_id_non_git_worktree_post_pack_edit_is_stale(db, tmp_path):
    """A non-Git task worktree is re-diffed against `baseline_snapshot`; any drift is stale."""
    from oh_bros.native_verify import _snapshot_diff
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    marker = tmp_path / "ran.txt"
    baseline = paths.runs_dir / RUN / "baseline_snapshot"
    (baseline / "src").mkdir(parents=True)
    (baseline / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    worktree = tmp_path / "non-git-worktree"
    (worktree / "src").mkdir(parents=True)
    (worktree / "src" / "a.py").write_text("a = 2\n", encoding="utf-8")

    root = _plain_project(tmp_path)
    task_id, _brief = _target_task(
        db, root, request_id="non-git-live-diff", check=_marker_cmd(marker, 1)
    )
    artifact = tmp_path / "task.diff"
    artifact.write_bytes(_snapshot_diff(baseline, worktree, ["src/a.py"]))
    _patch_result_observed(
        db,
        task_id,
        {
            "cwd": str(worktree),
            "diff_files": ["src/a.py"],
            "diff_artifact_ref": str(artifact),
        },
    )
    db.set_task_paths(task_id, worktree_path=str(worktree))
    pack = build_blind_review_pack(
        RUN, target=task_id, ledger=db, paths=paths, include_context_pack=False
    )
    meta = parse_blind_review_pack_metadata(pack.pack_path)

    # Fresh tree: the live snapshot hash matches the pack and the check actually runs.
    fresh = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta=meta,
    )
    assert [receipt.verdict for receipt in fresh] == ["reproduced"], fresh[0].excerpt
    assert marker.is_file()
    marker.unlink()

    # Post-pack mutation in a SECOND file changes the live snapshot diff -> stale, never re-run.
    (worktree / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    receipts = _replay(
        db,
        root,
        review_target=task_id,
        review_text="Verdict: fail\nAC-1 regressed.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-1")],
        meta=meta,
    )
    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert "live target worktree diff" in receipts[0].excerpt
    assert not marker.is_file()


def test_extract_cli_read_files_tracks_lifecycle_and_failures(tmp_path):
    from oh_bros.quality.review_replay import extract_cli_read_files

    events = [
        # Codex `item.started` is pending; only the clean `item.completed` credits the path.
        {
            "type": "item.started",
            "item": {
                "id": "c1",
                "type": "tool_call",
                "name": "read_file",
                "arguments": {"path": "src/pending.py"},
            },
        },
        {"type": "item.completed", "item": {"id": "c1", "type": "tool_call", "name": "read_file"}},
        # A completed but FAILED call never credits (and discards its pending path).
        {
            "type": "item.started",
            "item": {
                "id": "c2",
                "type": "tool_call",
                "name": "read_file",
                "arguments": {"path": "src/failed.py"},
            },
        },
        {
            "type": "item.completed",
            "item": {"id": "c2", "type": "tool_call", "name": "read_file", "status": "failed"},
        },
        # `tool_start`/`tool_end` correlate by id even when the end event carries no paths.
        {
            "type": "tool_start",
            "tool_call_id": "c3",
            "name": "read_file",
            "input": {"path": "src/tool.py"},
        },
        {"type": "tool_end", "tool_call_id": "c3", "status": "completed"},
        # A start with no completion is never credited.
        {
            "type": "tool_start",
            "tool_call_id": "c4",
            "name": "read_file",
            "input": {"path": "src/never_completed.py"},
        },
        # Explicit failure indicators invalidate otherwise-completed reads.
        {
            "type": "item.completed",
            "item": {
                "id": "c5",
                "type": "tool_call",
                "name": "read_file",
                "arguments": {"path": "src/exit_code.py"},
                "exit_code": 1,
            },
        },
        {
            "type": "item.completed",
            "item": {
                "id": "c6",
                "type": "tool_call",
                "name": "read_file",
                "arguments": {"path": "src/error_dict.py"},
                "error": {"message": "denied"},
            },
        },
        {
            "type": "item.completed",
            "item": {
                "id": "c7",
                "type": "tool_call",
                "name": "read_file",
                "arguments": {"path": "src/denied.py"},
                "status": "denied",
            },
        },
    ]
    log = tmp_path / "events.ndjson"
    log.write_text("\n".join(json.dumps(event) for event in events), encoding="utf-8")

    assert extract_cli_read_files(log) == ["src/pending.py", "src/tool.py"]


def test_replay_passing_workspace_diff_vacuous_check_is_contradicted(db, tmp_path):
    """A zero-test/no-op check can never PASS a review, even with no failure evidence."""
    root = _plain_project(tmp_path)
    vacuous = f'"{sys.executable}" -c "print(\'Ran 0 tests\')"'
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": _live_workspace_sha(root),
            "approved_check_specs": json.dumps(
                {"gate": {"cmd": vacuous, "mode": "must_pass", "kind": "behavioral"}}
            ),
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["contradicted"]
    assert receipts[0].exit_code == 0


def test_replay_expect_red_mode_inverts_exit_semantics(db, tmp_path):
    """`expect_red`: a clean red exit PASSES the check; `rc == 0` means it FAILED."""
    red_marker = tmp_path / "red.txt"
    green_marker = tmp_path / "green.txt"
    root = _plain_project(tmp_path)
    live = _live_workspace_sha(root)

    def meta(marker: Path, exit_code: int) -> dict[str, str]:
        return {
            "diff_sha256": live,
            "approved_check_specs": json.dumps(
                {
                    "red-gate": {
                        "cmd": _marker_cmd(marker, exit_code),
                        "mode": "expect_red",
                        "kind": "",
                    }
                }
            ),
        }

    # Failing review claims the check fails. A clean red exit means it actually PASSED.
    contradicted = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: fail\nred-gate broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="red-gate")],
        meta=meta(red_marker, 1),
    )
    assert [receipt.verdict for receipt in contradicted] == ["contradicted"]
    assert red_marker.is_file()

    # Failing review claims the check fails; `rc == 0` means the expected failure DID occur.
    reproduced = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: fail\ngreen-gate broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="red-gate")],
        meta=meta(green_marker, 0),
    )
    assert [receipt.verdict for receipt in reproduced] == ["reproduced"]
    assert green_marker.is_file()


def test_replay_passing_workspace_diff_skips_expect_red_auto_run(db, tmp_path):
    marker = tmp_path / "auto-red.txt"
    root = _plain_project(
        tmp_path,
        _frozen_contract(
            [{"id": "red-gate", "cmd": _marker_cmd(marker, 1), "mode": "expect_red"}]
        ),
    )
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        meta={"diff_sha256": _live_workspace_sha(root)},
    )

    assert receipts == []
    assert not marker.exists()


def test_replay_contract_none_equivalents_and_post_pack_creation(db, tmp_path):
    """`''`/`none` both mean "no contract"; creating `.oh-bros.yaml` after packing is stale."""
    from oh_bros.paths import resolve_paths
    from oh_bros.quality.blind_review import build_blind_review_pack, parse_blind_review_pack_metadata

    paths = resolve_paths()
    marker = tmp_path / "contract-gate.txt"
    root = _plain_project(tmp_path)
    live = _live_workspace_sha(root)
    db.ensure_run(RUN, str(root))
    pack = build_blind_review_pack(
        RUN, target="workspace_diff", ledger=db, paths=paths, include_context_pack=False
    )
    assert pack.diff_sha256 == live
    meta = parse_blind_review_pack_metadata(pack.pack_path)
    assert meta["contract_sha256"] == "none"
    legacy_empty = dict(meta)
    legacy_empty["contract_sha256"] = ""

    check_specs = {
        "gate": {"cmd": _marker_cmd(marker, 0), "mode": "must_pass", "kind": ""}
    }
    fresh_meta = {**legacy_empty, "approved_check_specs": json.dumps(check_specs)}
    fresh = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta=fresh_meta,
    )
    assert [receipt.verdict for receipt in fresh] == ["reproduced"]
    assert marker.is_file()
    marker.unlink()

    # A brand-new contract after packing must invalidate the review, even from `none`.
    (root / ".oh-bros.yaml").write_text(
        json.dumps(_frozen_contract([{"id": "gate", "cmd": _marker_cmd(marker, 0)}])),
        encoding="utf-8",
    )
    stale = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={**meta, "approved_check_specs": json.dumps(check_specs)},
    )
    assert [receipt.verdict for receipt in stale] == ["inconclusive"]
    assert "project contract sha256" in stale[0].excerpt
    assert not marker.is_file()


def test_replay_legacy_pack_without_contract_key_skips_contract_staleness(db, tmp_path):
    """A legacy pack with NO `contract_sha256` key keeps backward-compatible replay behavior."""
    marker = tmp_path / "legacy-gate.txt"
    root = _plain_project(tmp_path)
    (root / ".oh-bros.yaml").write_text(json.dumps(_frozen_contract([])), encoding="utf-8")
    live = _live_workspace_sha(root)

    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": live,
            "approved_check_specs": json.dumps(
                {"gate": {"cmd": _marker_cmd(marker, 0), "mode": "must_pass", "kind": ""}}
            ),
        },
    )

    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    assert not receipts[0].excerpt.startswith("stale review target binding:")
    assert marker.is_file()


# ── M5-b: tri-state metadata, AC bindings, replay scope, import guard ────────


def _m5b_run(db, root: Path, tmp_path: Path, salt: str) -> str:
    token = hashlib.sha256(f"{salt}:{tmp_path}".encode()).hexdigest()[:20]
    run_id = f"m5b{salt[:16]}{token}"
    db.ensure_run(run_id, str(root))
    return run_id


def _m5b_spec(cmd: str, mode: str = "must_pass", paths: list[str] | None = None) -> dict:
    spec = {"cmd": cmd, "mode": mode, "kind": ""}
    if paths is not None:
        spec["replay_paths"] = paths
    return spec


def _m5b_integrate(db, root: Path, brief: TaskBrief, run_id: str, *, request_id: str | None = None) -> str:
    row, _ = db.prepare_task(
        run_id=run_id,
        request_id=request_id or f"{run_id}-write",
        project_root=str(root),
        brief=brief,
        agent_id="codex",
        family="openai",
        model=None,
        effort=None,
    )
    task_id = str(row["task_id"])
    db.mark_task_integrated(run_id=run_id, task_id=task_id, status="merged", commit_sha="0" * 40)
    return task_id


def _m5b_bindings(db, root: Path, specs: dict, run_id: str):
    from oh_bros.quality.blind_review import reconstruct_ac_bindings
    from oh_bros.quality.review_replay import _select_binding_pairs
    from oh_bros.workspace.project_contract import load_project_contract

    tasks = db.list_tasks(run_id)
    pairs, ok = _select_binding_pairs(tasks, "workspace_diff", None)
    assert ok and pairs
    rows, catalog, mapping = reconstruct_ac_bindings(
        pairs, load_project_contract(root), [], specs, task_scoped=False
    )
    digest = hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()
    return catalog, mapping, digest


def _m5b_hit_cmd(marker: Path, exit_code: int) -> str:
    code = (
        "from pathlib import Path; "
        f"p = Path({str(marker)!r}); "
        "prev = p.read_text() if p.exists() else '0'; "
        "p.write_text(str(int(prev) + 1)); "
        f"raise SystemExit({exit_code})"
    )
    return f'"{sys.executable}" -c {json.dumps(code)}'


def test_replay_invalid_execution_metadata_never_falls_back(db, tmp_path, monkeypatch):
    """Present-but-invalid specs/checks never fall back to the other field or the live catalog."""
    from oh_bros.quality import review_replay

    live_marker = tmp_path / "live.txt"
    pinned_marker = tmp_path / "pinned.txt"
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(live_marker, 0)}])
    )
    live = _live_workspace_sha(root)
    pinned = _marker_cmd(pinned_marker, 0)
    valid_specs = json.dumps({"gate": _m5b_spec(pinned)})
    valid_checks = json.dumps({"gate": pinned})
    cases = [
        {"approved_check_specs": "{", "approved_checks": valid_checks},
        {"approved_check_specs": valid_specs, "approved_check_specs_truncated": "true"},
        {"approved_checks": "null"},
        {"approved_checks": valid_checks, "approved_checks_truncated": "true"},
        {"approved_check_specs": valid_specs, "approved_checks": "[]"},
    ]
    calls = {"n": 0}

    def forbid(*_args, **_kwargs):
        calls["n"] += 1
        raise AssertionError("isolated workspace was materialized")

    monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", forbid)
    for extra in cases:
        receipts = _replay(
            db,
            root,
            review_target="workspace_diff",
            review_text="Verdict: pass\nInspected src/app.py:1.",
            verdict="pass",
            meta={"diff_sha256": live, **extra},
        )
        assert [receipt.criterion_id for receipt in receipts] == ["gate"]
        assert receipts[0].verdict == "inconclusive"
        assert receipts[0].cmd == ""
        assert receipts[0].excerpt == "approved check metadata is invalid"
    assert calls["n"] == 0
    assert not live_marker.exists()
    assert not pinned_marker.exists()


def test_replay_valid_empty_approved_checks_stays_pinned(db, tmp_path):
    """`approved_checks: {}` is valid and empty: it does not fall back to the live catalog."""
    live_marker = tmp_path / "live-empty.txt"
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "gate", "cmd": _marker_cmd(live_marker, 0)}])
    )
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nInspected src/app.py:1.",
        verdict="pass",
        meta={"diff_sha256": _live_workspace_sha(root), "approved_checks": "{}"},
    )
    assert [receipt.criterion_id for receipt in receipts] == ["gate"]
    assert receipts[0].verdict == "inconclusive"
    assert receipts[0].cmd == ""
    assert receipts[0].excerpt == "criterion_id not in approved frozen catalog"
    assert not live_marker.exists()

    red_marker = tmp_path / "red-empty.txt"
    red_cmd = _marker_cmd(red_marker, 1)
    compatible = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: fail\nred-gate broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="red-gate")],
        meta={
            "diff_sha256": _live_workspace_sha(root),
            "approved_checks": "{}",
            "approved_check_specs": json.dumps({"red-gate": _m5b_spec(red_cmd, "expect_red")}),
        },
    )
    assert [receipt.criterion_id for receipt in compatible] == ["red-gate"]
    assert compatible[0].verdict == "contradicted"
    assert compatible[0].cmd == red_cmd
    assert red_marker.is_file()
    assert not live_marker.exists()


def test_replay_empty_execution_set_never_materializes(db, tmp_path, monkeypatch):
    """Declarative-only and unknown-only reviews never copy a workspace or spawn a shell."""
    from oh_bros.quality import review_replay

    calls = {"mat": 0, "run": 0}

    def forbid_mat(*_args, **_kwargs):
        calls["mat"] += 1
        raise AssertionError("materialize")

    def forbid_run(*_args, **_kwargs):
        calls["run"] += 1
        raise AssertionError("run")

    monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", forbid_mat)
    monkeypatch.setattr(review_replay, "run_trusted_check_command", forbid_run)
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "empty")
    live = _live_workspace_sha(root, run_id)
    meta = {"diff_sha256": live, "ac_catalog": "[]"}

    unknown = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nNOPE is unmet.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="NOPE")],
        meta=meta,
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in unknown] == ["NOPE"]
    assert unknown[0].cmd == ""
    assert unknown[0].excerpt == "criterion_id not in approved frozen catalog"

    declarative = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nDOC-1 holds.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="DOC-1")],
        meta=meta,
        review_declarative_ids=["DOC-1"],
        run_id=run_id,
    )
    assert declarative == []

    (root / "drift.txt").write_text("changed\n", encoding="utf-8")
    stale_declarative = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nDOC-1 holds.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="DOC-1")],
        meta=meta,
        review_declarative_ids=["DOC-1"],
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in stale_declarative] == ["workspace_diff:binding"]
    assert stale_declarative[0].cmd == ""
    assert stale_declarative[0].excerpt.startswith("stale review target binding:")

    stale_unknown = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nNOPE is unmet.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="NOPE")],
        meta=meta,
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in stale_unknown] == ["NOPE"]
    assert stale_unknown[0].cmd == ""
    assert stale_unknown[0].excerpt.startswith("stale review target binding:")
    assert calls == {"mat": 0, "run": 0}


def test_replay_verified_blind_id_expands_and_keeps_expect_red(db, tmp_path):
    """A verified blind id expands to every mapped exec id; `[]` emits no receipt."""
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "expand")
    hits = tmp_path / "expect-red-hits.txt"
    unit_cmd = _m5b_hit_cmd(hits, 1)
    brief1 = TaskBrief(
        goal="Implement scoped checks",
        access=AccessMode.WRITE,
        write_scope=["src/app.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="expect_red"),
            AcceptanceCriterion(id="note", text="note only"),
        ],
    )
    task_id_1 = _m5b_integrate(db, root, brief1, run_id, request_id=f"{run_id}-1")
    # Distinct write_scope: same-run WRITE tasks otherwise collide on scope leases.
    brief2 = TaskBrief(
        goal="Colliding expect_red check",
        access=AccessMode.WRITE,
        write_scope=["src/other.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="expect_red"),
        ],
    )
    task_id_2 = _m5b_integrate(db, root, brief2, run_id, request_id=f"{run_id}-2")
    assert task_id_1 != task_id_2
    specs = {
        "unit": _m5b_spec(unit_cmd, "expect_red"),
        f"{task_id_2}:unit": _m5b_spec(unit_cmd, "expect_red"),
    }
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    assert mapping["AC-0002"] == []
    assert mapping["AC-0001"] == sorted(["unit", f"{task_id_2}:unit"])
    cited = mapping["AC-0001"][0]
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001 and AC-0002 and DOC-1.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="AC-0001"),
            ParsedFinding(severity="high", criterion_id=cited),
            ParsedFinding(severity="high", criterion_id="AC-0002"),
            ParsedFinding(severity="high", criterion_id="DOC-1"),
        ],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_checks": "{}",
            "approved_check_specs": json.dumps(specs),
            "ac_catalog": json.dumps(catalog),
            "ac_delivery_digest": digest,
            "ac_check_map": json.dumps(mapping),
        },
        review_declarative_ids=["DOC-1"],
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == list(mapping["AC-0001"]) + ["DOC-1"]
    assert [receipt.verdict for receipt in receipts[:-1]] == ["reproduced"] * len(mapping["AC-0001"])
    assert receipts[-1].verdict == "inconclusive"
    assert receipts[-1].excerpt == "criterion_id not in approved frozen catalog"
    assert hits.read_text(encoding="utf-8") == str(len(mapping["AC-0001"]))


def test_replay_ac_binding_tamper_denies_alias_keeps_direct_id(db, tmp_path):
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "tamper")
    gate_marker = tmp_path / "direct-gate.txt"
    unit_marker = tmp_path / "aliased-unit.txt"
    gate_cmd = _marker_cmd(gate_marker, 0)
    unit_cmd = _marker_cmd(unit_marker, 0)
    brief = TaskBrief(
        goal="Implement unit",
        access=AccessMode.WRITE,
        write_scope=["src/app.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
        ],
    )
    task_id = _m5b_integrate(db, root, brief, run_id)
    specs = {"gate": _m5b_spec(gate_cmd), "unit": _m5b_spec(unit_cmd)}
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    live = _live_workspace_sha(root, run_id)
    base = {
        "diff_sha256": live,
        "approved_checks": "{}",
        "approved_check_specs": json.dumps(specs),
        "ac_catalog": json.dumps(catalog),
        "ac_delivery_digest": digest,
        "ac_check_map": json.dumps(mapping),
    }
    bad_catalog = [dict(entry) for entry in catalog]
    bad_catalog[0]["bytes"] = int(bad_catalog[0]["bytes"]) + 1
    bad_map = {key: list(value) for key, value in mapping.items()}
    bad_map["AC-0001"] = ["missing-check"]
    variants = [
        {**base, "ac_catalog": json.dumps(bad_catalog)},
        {**base, "ac_delivery_digest": ("0" if digest[0] != "0" else "1") + digest[1:]},
        {**base, "ac_check_map": json.dumps(bad_map)},
    ]
    findings = [
        ParsedFinding(severity="high", criterion_id="gate"),
        ParsedFinding(severity="high", criterion_id="AC-0001"),
        ParsedFinding(severity="high", criterion_id="DOC-X"),
    ]
    for meta in variants:
        if gate_marker.exists():
            gate_marker.unlink()
        receipts = _replay(
            db,
            root,
            review_target="workspace_diff",
            review_text="Verdict: pass\ngate AC-0001 DOC-X.",
            verdict="pass",
            findings=findings,
            meta=meta,
            review_declarative_ids=["DOC-X"],
            run_id=run_id,
        )
        by_id = {receipt.criterion_id: receipt for receipt in receipts}
        assert by_id["gate"].verdict == "reproduced"
        assert by_id["gate"].cmd == gate_cmd
        assert by_id["AC-0001"].verdict == "inconclusive"
        assert by_id["AC-0001"].excerpt == "criterion_id not in approved frozen catalog"
        assert by_id["DOC-X"].excerpt == "criterion_id not in approved frozen catalog"
        assert "unit" not in by_id
        assert not unit_marker.exists()
    tampered = brief.model_copy(
        update={
            "acceptance_criteria": [
                AcceptanceCriterion(id="unit", text="unit holds", check="echo TAMPERED", mode="must_pass")
            ]
        }
    )
    with closing(sqlite3.connect(db.db_path)) as conn, conn:
        conn.execute(
            "UPDATE tasks SET brief_json=? WHERE task_id=?", (tampered.model_dump_json(), task_id)
        )
    if gate_marker.exists():
        gate_marker.unlink()
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate AC-0001 DOC-X.",
        verdict="pass",
        findings=findings,
        meta=base,
        review_declarative_ids=["DOC-X"],
        run_id=run_id,
    )
    by_id = {receipt.criterion_id: receipt for receipt in receipts}
    assert by_id["gate"].verdict == "reproduced"
    assert by_id["AC-0001"].excerpt == "criterion_id not in approved frozen catalog"
    assert by_id["DOC-X"].excerpt == "criterion_id not in approved frozen catalog"
    assert not unit_marker.exists()


def test_replay_legacy_absent_check_map_reconstructs_binding(db, tmp_path):
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "legacy")
    unit_marker = tmp_path / "legacy-unit.txt"
    gate_marker = tmp_path / "legacy-gate.txt"
    unit_cmd = _marker_cmd(unit_marker, 0)
    gate_cmd = _marker_cmd(gate_marker, 0)
    brief = TaskBrief(
        goal="Legacy unit",
        access=AccessMode.WRITE,
        write_scope=["src/app.py"],
        acceptance_criteria=[
            AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
        ],
    )
    _m5b_integrate(db, root, brief, run_id)
    good_specs = {"gate": _m5b_spec(gate_cmd), "unit": _m5b_spec(unit_cmd)}
    catalog, _mapping, digest = _m5b_bindings(db, root, good_specs, run_id)
    live = _live_workspace_sha(root, run_id)
    legacy = {
        "diff_sha256": live,
        "approved_checks": "{}",
        "approved_check_specs": json.dumps(good_specs),
        "ac_catalog": json.dumps(catalog),
        "ac_delivery_digest": digest,
    }
    restored = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="AC-0001")],
        meta=legacy,
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in restored] == ["unit"]
    assert restored[0].verdict == "reproduced"
    assert unit_marker.is_file()
    unit_marker.unlink()

    bad_digest = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001 gate.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="gate"),
            ParsedFinding(severity="high", criterion_id="AC-0001"),
        ],
        meta={**legacy, "ac_delivery_digest": ("0" if digest[0] != "0" else "1") + digest[1:]},
        run_id=run_id,
    )
    bad_by_id = {receipt.criterion_id: receipt for receipt in bad_digest}
    assert bad_by_id["gate"].verdict == "reproduced"
    assert bad_by_id["AC-0001"].excerpt == "criterion_id not in approved frozen catalog"
    assert not unit_marker.exists()
    gate_marker.unlink()

    mismatched = {
        **legacy,
        "approved_check_specs": json.dumps(
            {"gate": _m5b_spec(gate_cmd), "unit": _m5b_spec(unit_cmd, "expect_red")}
        ),
    }
    mode_mismatch = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001 gate.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="gate"),
            ParsedFinding(severity="high", criterion_id="AC-0001"),
        ],
        meta=mismatched,
        run_id=run_id,
    )
    mismatch_by_id = {receipt.criterion_id: receipt for receipt in mode_mismatch}
    assert mismatch_by_id["gate"].verdict == "reproduced"
    assert mismatch_by_id["AC-0001"].excerpt == "criterion_id not in approved frozen catalog"
    assert not unit_marker.exists()


def test_replay_declarative_ids_require_verified_empty_workspace_diff(db, tmp_path):
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "decl")
    live = _live_workspace_sha(root, run_id)
    admitted = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nDOC-1 and AC-9999.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="DOC-1"),
            ParsedFinding(severity="high", criterion_id="AC-9999"),
        ],
        meta={"diff_sha256": live, "ac_catalog": "[]"},
        review_declarative_ids=["DOC-1", "gate"],
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in admitted] == ["AC-9999"]
    assert admitted[0].excerpt == "criterion_id not in approved frozen catalog"

    direct_marker = tmp_path / "direct-doc.txt"
    direct_cmd = _marker_cmd(direct_marker, 0)
    direct = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nDOC-1.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="DOC-1")],
        meta={
            "diff_sha256": live,
            "ac_catalog": "[]",
            "approved_check_specs": json.dumps({"DOC-1": _m5b_spec(direct_cmd)}),
            "approved_checks": "{}",
        },
        review_declarative_ids=["DOC-1"],
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in direct] == ["DOC-1"]
    assert direct[0].verdict == "reproduced"
    assert direct_marker.is_file()

    reject_metas = [
        {"diff_sha256": live},
        {"diff_sha256": live, "ac_catalog": "{"},
        {"diff_sha256": live, "ac_catalog": "[]", "ac_catalog_truncated": "true"},
        {"diff_sha256": live, "ac_catalog": json.dumps([{"id": "AC-0001", "bytes": 8}])},
    ]
    for meta in reject_metas:
        receipts = _replay(
            db,
            root,
            review_target="workspace_diff",
            review_text="Verdict: pass\nDOC-1.",
            verdict="pass",
            findings=[ParsedFinding(severity="high", criterion_id="DOC-1")],
            meta=meta,
            review_declarative_ids=["DOC-1"],
            run_id=run_id,
        )
        assert [receipt.criterion_id for receipt in receipts] == ["DOC-1"]
        assert receipts[0].excerpt == "criterion_id not in approved frozen catalog"

    for target in ("integration", "missing-task"):
        receipts = _replay(
            db,
            root,
            review_target=target,
            review_text="Verdict: fail\nDOC-1.",
            verdict="fail",
            findings=[ParsedFinding(severity="high", criterion_id="DOC-1")],
            meta={"ac_catalog": "[]"},
            review_declarative_ids=["DOC-1"],
            run_id=run_id,
        )
        assert [receipt.criterion_id for receipt in receipts] == ["DOC-1"]
        assert receipts[0].cmd == ""
        assert receipts[0].excerpt.startswith("stale review target binding:")


def test_replay_workspace_diff_pass_budget_skips_declarative_slots(db, tmp_path):
    markers = {index: tmp_path / f"budget-{index}.txt" for index in (5, 6)}
    checks = []
    for index in range(7):
        cmd = _marker_cmd(markers[index], 0) if index in markers else _py_cmd(0)
        checks.append({"id": f"gate-{index}", "cmd": cmd})
    root = _plain_project(tmp_path, _frozen_contract(checks))
    run_id = _m5b_run(db, root, tmp_path, "budget")
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nNOPE-1 NOPE-2 DOC-1.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="NOPE-1"),
            ParsedFinding(severity="high", criterion_id="NOPE-2"),
            ParsedFinding(severity="high", criterion_id="DOC-1"),
        ],
        meta={"diff_sha256": _live_workspace_sha(root, run_id), "ac_catalog": "[]"},
        review_declarative_ids=["DOC-1"],
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == [
        *[f"gate-{index}" for index in range(5)],
        "NOPE-1",
        "NOPE-2",
    ]
    assert [receipt.verdict for receipt in receipts[:5]] == ["reproduced"] * 5
    assert [receipt.verdict for receipt in receipts[5:]] == ["inconclusive", "inconclusive"]
    assert all(receipt.cmd == "" for receipt in receipts[5:])
    assert not markers[5].exists()
    assert not markers[6].exists()


def test_replay_workspace_diff_groups_scopes_and_unbounded_is_one_arg(db, tmp_path, monkeypatch):
    from oh_bros.quality import review_replay
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    root = _plain_project(tmp_path)
    (root / "src").mkdir()
    (root / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    (root / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
    run_id = _m5b_run(db, root, tmp_path, "group")
    a_code = "from pathlib import Path; Path('cross-group.txt').write_text('a'); raise SystemExit(0)"
    a_cmd = f'"{sys.executable}" -c {json.dumps(a_code)}'
    b_code = "from pathlib import Path; raise SystemExit(1 if Path('cross-group.txt').exists() else 0)"
    b_cmd = f'"{sys.executable}" -c {json.dumps(b_code)}'
    specs = {
        "A1": _m5b_spec(a_cmd, paths=["src/a.py"]),
        "A2": _m5b_spec(a_cmd, paths=["src/a.py"]),
        "B": _m5b_spec(b_cmd, paths=["src/b.py"]),
    }
    calls: list[tuple] = []
    real = review_replay._materialize_isolated_workspace

    def spy(project_root, *args, **kwargs):
        calls.append((args, kwargs.get("include_paths"), kwargs.get("required_frozen_paths")))
        return real(project_root, *args, **kwargs)

    monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", spy)
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nA1 A2 B.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="A1"),
            ParsedFinding(severity="high", criterion_id="A2"),
            ParsedFinding(severity="high", criterion_id="B"),
        ],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_check_specs": json.dumps(specs),
            "approved_checks": "{}",
            "target_diff_files": "[]",
        },
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == ["A1", "A2", "B"]
    assert [receipt.verdict for receipt in receipts] == ["reproduced", "reproduced", "reproduced"]
    assert [call[1] for call in calls] == [("src/a.py",), ("src/b.py",)]
    assert all(call[0] == () and call[2] == () for call in calls)

    plain = tmp_path / "unbounded"
    plain.mkdir()
    plain_run = _m5b_run(db, plain, plain, "unbounded")
    boomed: list[Path] = []

    def boom(_root):
        boomed.append(Path(_root))
        raise WorkspaceSnapshotError("snapshot exceeds safety limits")

    monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", boom)
    unbounded = _replay(
        db,
        plain,
        review_target="workspace_diff",
        review_text="Verdict: fail\ngate broke.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": _live_workspace_sha(plain, plain_run),
            "approved_checks": json.dumps({"gate": _py_cmd(0)}),
        },
        run_id=plain_run,
    )
    assert boomed == [plain]
    assert unbounded[0].verdict == "inconclusive"
    assert "safety limits" in unbounded[0].excerpt


def test_replay_group_materialize_drift_aborts_with_empty_cmd(db, tmp_path, monkeypatch):
    from oh_bros.quality import review_replay

    real = review_replay._materialize_isolated_workspace

    def _one(name: str, mutate_on: int) -> None:
        root = tmp_path / name
        root.mkdir()
        (root / "src").mkdir()
        (root / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
        (root / "src" / "b.py").write_text("b = 1\n", encoding="utf-8")
        run_id = _m5b_run(db, root, root, name)
        marker_a = tmp_path / f"{name}-a.txt"
        marker_b = tmp_path / f"{name}-b.txt"
        specs = {
            "A": _m5b_spec(_marker_cmd(marker_a, 0), paths=["src/a.py"]),
            "B": _m5b_spec(_marker_cmd(marker_b, 0), paths=["src/b.py"]),
        }
        state = {"n": 0}

        def spy(project_root, *args, **kwargs):
            state["n"] += 1
            workspace = real(project_root, *args, **kwargs)
            if state["n"] == mutate_on:
                (project_root / "drift.txt").write_text("drift\n", encoding="utf-8")
            return workspace

        monkeypatch.setattr(review_replay, "_materialize_isolated_workspace", spy)
        receipts = _replay(
            db,
            root,
            review_target="workspace_diff",
            review_text="Verdict: pass\nA B.",
            verdict="pass",
            findings=[
                ParsedFinding(severity="high", criterion_id="A"),
                ParsedFinding(severity="high", criterion_id="B"),
            ],
            meta={
                "diff_sha256": _live_workspace_sha(root, run_id),
                "approved_check_specs": json.dumps(specs),
                "approved_checks": "{}",
                "target_diff_files": "[]",
            },
            run_id=run_id,
        )
        assert [receipt.criterion_id for receipt in receipts] == ["A", "B"]
        assert all(receipt.cmd == "" for receipt in receipts)
        assert all(receipt.verdict == "inconclusive" for receipt in receipts)
        assert all(receipt.excerpt.startswith("stale review target binding:") for receipt in receipts)
        assert state["n"] == mutate_on
        assert marker_a.exists() is (mutate_on == 2)
        assert not marker_b.exists()

    _one("group1", 1)
    _one("group2", 2)


def test_replay_tmp_dir_rejects_unsafe_targets(tmp_path, monkeypatch):
    from oh_bros.quality import review_replay
    from oh_bros.workspace.isolation import WorkspaceSnapshotError

    root = tmp_path / "proj"
    root.mkdir()
    (root / "src").mkdir()
    (root / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    calls = {"n": 0}

    def forbid_mkdtemp(*_args, **_kwargs):
        calls["n"] += 1
        raise AssertionError("fell back to system temp")

    monkeypatch.setattr(review_replay.tempfile, "mkdtemp", forbid_mkdtemp)
    descendant = root / "nested-tmp"
    descendant.mkdir()
    (tmp_path / "not-a-dir.txt").write_text("x", encoding="utf-8")
    unsafe = {
        "empty": "  ",
        "relative": "replay-tmp",
        "root": str(root),
        "ancestor": str(root.parent),
        "descendant": str(descendant),
        "missing": str(tmp_path / "missing-tmp"),
        "file": str(tmp_path / "not-a-dir.txt"),
    }
    link = tmp_path / "link-tmp"
    link_target = tmp_path / "link-target"
    link_target.mkdir()
    try:
        link.symlink_to(link_target, target_is_directory=True)
    except (OSError, NotImplementedError):
        link = None
    else:
        unsafe["symlink"] = str(link)
    for label, value in unsafe.items():
        monkeypatch.setenv("OH_BROS_REPLAY_TMP_DIR", value)
        with pytest.raises(WorkspaceSnapshotError):
            review_replay._materialize_isolated_workspace(root)
        assert calls["n"] == 0, label


def test_replay_tmp_dir_external_directory_is_cleaned_up(db, tmp_path, monkeypatch):
    external = tmp_path / "replay-tmp"
    external.mkdir()
    root = tmp_path / "live-proj"
    root.mkdir()
    (root / "keep.py").write_text("keep = 1\n", encoding="utf-8")
    run_id = _m5b_run(db, root, root, "tmpdir")
    record = tmp_path / "replay-cwd.txt"
    monkeypatch.setenv("OH_BROS_REPLAY_TMP_DIR", str(external))
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_check_specs": json.dumps({"gate": _m5b_spec(_cwd_record_cmd(0, record))}),
            "approved_checks": "{}",
        },
        run_id=run_id,
    )
    assert [receipt.verdict for receipt in receipts] == ["reproduced"]
    recorded = Path(record.read_text(encoding="utf-8").strip())
    assert _path_within(recorded, external)
    assert not recorded.exists()
    assert list(external.iterdir()) == []


def _path_within(child: Path, parent: Path) -> bool:
    import os

    try:
        child_real = os.path.normcase(os.path.realpath(child))
        parent_real = os.path.normcase(os.path.realpath(parent))
        return os.path.commonpath([child_real, parent_real]) == parent_real
    except ValueError:
        return False


def test_materialize_skips_nested_git_and_scoped_replay_skips_huge_dir(db, tmp_path):
    import shutil

    from oh_bros.quality.review_replay import _materialize_isolated_workspace
    from oh_bros.workspace.isolation import WorkspaceSnapshotError, preflight_snapshot_budget

    nested = tmp_path / "nested-git"
    (nested / "vendor" / "pkg").mkdir(parents=True)
    (nested / "vendor" / "pkg" / ".git").write_text("gitdir: C:/real/.git\n", encoding="utf-8")
    (nested / "vendor" / "pkg" / "mod.py").write_text("x = 1\n", encoding="utf-8")
    copied = _materialize_isolated_workspace(nested)
    try:
        assert not (copied / "vendor" / "pkg" / ".git").exists()
        assert (copied / "vendor" / "pkg" / "mod.py").read_text(encoding="utf-8") == "x = 1\n"
    finally:
        shutil.rmtree(copied, ignore_errors=True)

    root = tmp_path / "scoped-huge"
    root.mkdir()
    (root / "src").mkdir()
    (root / "src" / "keep.py").write_text("keep = 1\n", encoding="utf-8")
    (root / "unrelated").mkdir()
    (root / "unrelated" / "blob.bin").write_bytes(b"x" * 80_000)
    (root / ".oh-bros.yaml").write_text(
        json.dumps(
            {
                "hydration": {"mode": "none"},
                "max_snapshot_bytes": 4096,
                "verification": {"baseline_required": False, "frozen_checks": []},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(WorkspaceSnapshotError):
        preflight_snapshot_budget(root, tmp_path, max_bytes=4096, copies=1)
    run_id = _m5b_run(db, root, root, "huge")
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_check_specs": json.dumps({"gate": _m5b_spec(_py_cmd(0), paths=["src/keep.py"])}),
            "approved_checks": "{}",
            "target_diff_files": "[]",
        },
        run_id=run_id,
    )
    assert [receipt.verdict for receipt in receipts] == ["reproduced"]


def test_replay_import_guard_pythonpath_bypass_and_violation(db, tmp_path, monkeypatch):
    import os

    from oh_bros.quality import review_replay

    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "guard")
    live = _live_workspace_sha(root, run_id)
    record = tmp_path / "pythonpath.txt"
    code = (
        "import os; from pathlib import Path; "
        f"Path({str(record)!r}).write_text(os.environ.get('PYTHONPATH', ''))"
    )
    created: list[Path] = []
    real_create = review_replay.create_replay_import_guard
    mode = {"violation": False}

    def spy_create(**kwargs):
        guard = real_create(**kwargs)
        created.append(guard.guard_dir)

        class _Proxy:
            def __init__(self, inner):
                self.guard_dir = inner.guard_dir
                self.failure_marker = inner.failure_marker
                self.loaded_marker = inner.loaded_marker
                self._inner = inner

            def read_violation(self):
                if mode["violation"]:
                    return ""
                return self._inner.read_violation()

            def was_loaded(self):
                return self._inner.was_loaded()

            def cleanup(self):
                self._inner.cleanup()

        return _Proxy(guard)

    monkeypatch.setattr(review_replay, "create_replay_import_guard", spy_create)
    path_receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": live,
            "approved_check_specs": json.dumps(
                {"gate": _m5b_spec(f'"{sys.executable}" -c {json.dumps(code)}')}
            ),
            "approved_checks": "{}",
        },
        run_id=run_id,
    )
    assert path_receipts[0].verdict == "reproduced"
    assert created and all(not path.exists() for path in created)
    pythonpath = record.read_text(encoding="utf-8")
    assert "ohbros-replay-guard-" in pythonpath
    root_real = os.path.normcase(os.path.realpath(root))
    for entry in pythonpath.split(os.pathsep):
        if not entry.strip():
            continue
        resolved = os.path.normcase(os.path.realpath(entry))
        try:
            inside = os.path.commonpath([resolved, root_real]) == root_real
        except ValueError:
            inside = False
        assert not inside

    mode["violation"] = True
    red_marker = tmp_path / "guard-red.txt"
    red_cmd = _marker_cmd(red_marker, 1)
    violation = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nred-gate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="red-gate")],
        meta={
            "diff_sha256": live,
            "approved_check_specs": json.dumps({"red-gate": _m5b_spec(red_cmd, "expect_red")}),
            "approved_checks": "{}",
        },
        run_id=run_id,
    )
    assert violation[0].verdict == "inconclusive"
    assert violation[0].exit_code is None
    assert violation[0].cmd == red_cmd
    assert "import guard" in violation[0].excerpt
    assert all(not path.exists() for path in created)

    ran = {"n": 0}

    def fail_run(**_kwargs):
        ran["n"] += 1
        raise AssertionError("replay check invoked for a bypass command")

    monkeypatch.setattr(review_replay, "_run_replay_check", fail_run)
    bypass_specs = {
        flag: _m5b_spec(f'"{sys.executable}" -{flag} -c "raise SystemExit(0)"')
        for flag in ("I", "E", "S")
    }
    bypass = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: fail\nbypass.",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id=flag) for flag in ("I", "E", "S")],
        meta={
            "diff_sha256": live,
            "approved_check_specs": json.dumps(bypass_specs),
            "approved_checks": "{}",
        },
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in bypass] == ["I", "E", "S"]
    assert all(receipt.verdict == "inconclusive" for receipt in bypass)
    assert all("bypasses the replay import guard" in receipt.excerpt for receipt in bypass)
    assert ran["n"] == 0


def test_replay_blind_label_collision_expands_mapped_check_not_raw_id(db, tmp_path):
    """Citing AC-0001 runs `unit`; citing AC-0002 runs the raw check id AC-0001."""
    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "collide")
    unit_marker = tmp_path / "unit-cmd.txt"
    raw_marker = tmp_path / "raw-ac-cmd.txt"
    unit_cmd = _marker_cmd(unit_marker, 0)
    raw_cmd = _marker_cmd(raw_marker, 0)
    unit_id = _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Unit check",
            access=AccessMode.WRITE,
            write_scope=["src/unit.py"],
            acceptance_criteria=[
                AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
            ],
        ),
        run_id,
        request_id=f"{run_id}-unit",
    )
    raw_id = _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Raw AC id",
            access=AccessMode.WRITE,
            write_scope=["src/raw.py"],
            acceptance_criteria=[
                AcceptanceCriterion(
                    id="AC-0001", text="raw id holds", check=raw_cmd, mode="must_pass"
                )
            ],
        ),
        run_id,
        request_id=f"{run_id}-raw",
    )
    assert unit_id and raw_id
    specs = {"unit": _m5b_spec(unit_cmd), "AC-0001": _m5b_spec(raw_cmd)}
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    assert mapping["AC-0001"] == ["unit"]
    assert mapping["AC-0002"] == ["AC-0001"]
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001 and AC-0002.",
        verdict="pass",
        findings=[
            ParsedFinding(severity="high", criterion_id="AC-0001"),
            ParsedFinding(severity="high", criterion_id="AC-0002"),
        ],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_checks": "{}",
            "approved_check_specs": json.dumps(specs),
            "ac_catalog": json.dumps(catalog),
            "ac_delivery_digest": digest,
            "ac_check_map": json.dumps(mapping),
        },
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == ["unit", "AC-0001"]
    assert [receipt.cmd for receipt in receipts] == [unit_cmd, raw_cmd]
    assert [receipt.verdict for receipt in receipts] == ["reproduced", "reproduced"]
    assert unit_marker.is_file()
    assert raw_marker.is_file()


def test_replay_frozen_check_named_like_blind_label_is_ambiguous_when_cited(db, tmp_path):
    """A project frozen check named AC-0001 auto-runs; an explicit cite of that label is ambiguous."""
    frozen_marker = tmp_path / "frozen-ac.txt"
    unit_marker = tmp_path / "blind-unit.txt"
    frozen_cmd = _marker_cmd(frozen_marker, 0)
    unit_cmd = _marker_cmd(unit_marker, 0)
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "AC-0001", "cmd": frozen_cmd, "mode": "must_pass"}])
    )
    run_id = _m5b_run(db, root, tmp_path, "ambig")
    _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Blind unit",
            access=AccessMode.WRITE,
            write_scope=["src/app.py"],
            acceptance_criteria=[
                AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
            ],
        ),
        run_id,
    )
    specs = {"AC-0001": _m5b_spec(frozen_cmd), "unit": _m5b_spec(unit_cmd)}
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    assert mapping["AC-0001"] == ["unit"]
    assert "AC-0001" not in {target for targets in mapping.values() for target in targets}
    live = _live_workspace_sha(root, run_id)
    meta = {
        "diff_sha256": live,
        "approved_checks": "{}",
        "approved_check_specs": json.dumps(specs),
        "ac_catalog": json.dumps(catalog),
        "ac_delivery_digest": digest,
        "ac_check_map": json.dumps(mapping),
    }
    auto = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nNo explicit citation.",
        verdict="pass",
        meta=meta,
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in auto] == ["AC-0001"]
    assert auto[0].cmd == frozen_cmd
    assert auto[0].verdict == "reproduced"
    assert frozen_marker.is_file()
    assert not unit_marker.exists()
    frozen_marker.unlink()

    cited = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: fail\ncriterion_id: AC-0001",
        verdict="fail",
        findings=[ParsedFinding(severity="high", criterion_id="AC-0001")],
        meta=meta,
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in cited] == ["AC-0001"]
    assert cited[0].cmd == ""
    assert cited[0].verdict == "inconclusive"
    assert cited[0].excerpt == "criterion_id is ambiguous between blind AC label and approved check"
    assert not frozen_marker.exists()
    assert not unit_marker.exists()


def test_replay_unloaded_import_guard_on_python_check_is_inconclusive(db, tmp_path, monkeypatch):
    from oh_bros.quality import review_replay

    root = _plain_project(tmp_path)
    run_id = _m5b_run(db, root, tmp_path, "unloaded")
    marker = tmp_path / "unloaded-ran.txt"
    cmd = _marker_cmd(marker, 0)
    real_create = review_replay.create_replay_import_guard

    def spy_create(**kwargs):
        inner = real_create(**kwargs)

        class _Proxy:
            def __init__(self):
                self.guard_dir = inner.guard_dir
                self.failure_marker = inner.failure_marker
                self.loaded_marker = inner.loaded_marker

            def read_violation(self):
                return inner.read_violation()

            def was_loaded(self):
                return False

            def cleanup(self):
                inner.cleanup()

        return _Proxy()

    monkeypatch.setattr(review_replay, "create_replay_import_guard", spy_create)
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_check_specs": json.dumps({"gate": _m5b_spec(cmd)}),
            "approved_checks": "{}",
        },
        run_id=run_id,
    )
    assert [receipt.verdict for receipt in receipts] == ["inconclusive"]
    assert receipts[0].cmd == cmd
    assert receipts[0].exit_code is None
    assert "replay import guard did not load for python check" in receipts[0].excerpt
    assert marker.is_file()


def test_replay_pass_citation_of_frozen_blind_label_stays_ambiguous(db, tmp_path):
    """A passing review keeps the frozen run and reports the colliding explicit cite as ambiguous."""
    frozen_marker = tmp_path / "frozen-ac.txt"
    unit_marker = tmp_path / "blind-unit.txt"
    frozen_cmd = _marker_cmd(frozen_marker, 0)
    unit_cmd = _marker_cmd(unit_marker, 0)
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "AC-0001", "cmd": frozen_cmd, "mode": "must_pass"}])
    )
    run_id = _m5b_run(db, root, tmp_path, "ambig-pass")
    _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Blind unit",
            access=AccessMode.WRITE,
            write_scope=["src/app.py"],
            acceptance_criteria=[
                AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
            ],
        ),
        run_id,
    )
    specs = {"AC-0001": _m5b_spec(frozen_cmd), "unit": _m5b_spec(unit_cmd)}
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    assert mapping["AC-0001"] == ["unit"]
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="AC-0001")],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_checks": "{}",
            "approved_check_specs": json.dumps(specs),
            "ac_catalog": json.dumps(catalog),
            "ac_delivery_digest": digest,
            "ac_check_map": json.dumps(mapping),
        },
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == ["AC-0001", "AC-0001"]
    assert receipts[0].verdict == "reproduced"
    assert receipts[0].cmd == frozen_cmd
    assert receipts[1].verdict == "inconclusive"
    assert receipts[1].cmd == ""
    assert receipts[1].excerpt == "criterion_id is ambiguous between blind AC label and approved check"
    assert frozen_marker.is_file()
    assert not unit_marker.exists()


def test_replay_pass_frozen_id_citation_also_replays_mapped_unit(db, tmp_path):
    """When the frozen id is also a mapped check target, the blind label's check still replays."""
    unit_marker = tmp_path / "mapped-unit.txt"
    raw_marker = tmp_path / "mapped-raw.txt"
    unit_cmd = _marker_cmd(unit_marker, 0)
    raw_cmd = _marker_cmd(raw_marker, 0)
    root = _plain_project(
        tmp_path, _frozen_contract([{"id": "AC-0001", "cmd": raw_cmd, "mode": "must_pass"}])
    )
    run_id = _m5b_run(db, root, tmp_path, "mapped-pass")
    _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Unit check",
            access=AccessMode.WRITE,
            write_scope=["src/unit.py"],
            acceptance_criteria=[
                AcceptanceCriterion(id="unit", text="unit holds", check=unit_cmd, mode="must_pass")
            ],
        ),
        run_id,
        request_id=f"{run_id}-unit",
    )
    _m5b_integrate(
        db,
        root,
        TaskBrief(
            goal="Raw AC id",
            access=AccessMode.WRITE,
            write_scope=["src/raw.py"],
            acceptance_criteria=[
                AcceptanceCriterion(id="AC-0001", text="raw id holds", check=raw_cmd, mode="must_pass")
            ],
        ),
        run_id,
        request_id=f"{run_id}-raw",
    )
    specs = {"unit": _m5b_spec(unit_cmd), "AC-0001": _m5b_spec(raw_cmd)}
    catalog, mapping, digest = _m5b_bindings(db, root, specs, run_id)
    assert mapping["AC-0001"] == ["unit"]
    assert mapping["AC-0002"] == ["AC-0001"]
    receipts = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\nAC-0001.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="AC-0001")],
        meta={
            "diff_sha256": _live_workspace_sha(root, run_id),
            "approved_checks": "{}",
            "approved_check_specs": json.dumps(specs),
            "ac_catalog": json.dumps(catalog),
            "ac_delivery_digest": digest,
            "ac_check_map": json.dumps(mapping),
        },
        run_id=run_id,
    )
    assert [receipt.criterion_id for receipt in receipts] == ["AC-0001", "unit"]
    assert [receipt.cmd for receipt in receipts] == [raw_cmd, unit_cmd]
    assert [receipt.verdict for receipt in receipts] == ["reproduced", "reproduced"]
    assert raw_marker.is_file()
    assert unit_marker.is_file()


def test_replay_bounded_scope_rejects_invalid_target_diff_files(db, tmp_path, monkeypatch):
    from oh_bros.quality import review_replay

    root = _plain_project(tmp_path)
    (root / "src").mkdir()
    (root / "src" / "a.py").write_text("a = 1\n", encoding="utf-8")
    run_id = _m5b_run(db, root, tmp_path, "diff-files")
    cmd = _py_cmd(0)
    base = {
        "diff_sha256": _live_workspace_sha(root, run_id),
        "approved_check_specs": json.dumps({"gate": _m5b_spec(cmd, paths=["src/a.py"])}),
        "approved_checks": "{}",
    }
    valid = _replay(
        db,
        root,
        review_target="workspace_diff",
        review_text="Verdict: pass\ngate.",
        verdict="pass",
        findings=[ParsedFinding(severity="high", criterion_id="gate")],
        meta={**base, "target_diff_files": "[]"},
        run_id=run_id,
    )
    assert [receipt.verdict for receipt in valid] == ["reproduced"]

    calls = {"n": 0}

    def forbid(**_kwargs):
        calls["n"] += 1
        raise AssertionError("bounded replay ran without a valid target_diff_files list")

    monkeypatch.setattr(review_replay, "_run_replay_check", forbid)
    rejected = [
        {},
        {"target_diff_files": "not-json"},
        {"target_diff_files": "{}"},
        {"target_diff_files": "[1]"},
        {"target_diff_files": "[]", "target_diff_files_truncated": "true"},
    ]
    for extra in rejected:
        receipts = _replay(
            db,
            root,
            review_target="workspace_diff",
            review_text="Verdict: pass\ngate.",
            verdict="pass",
            findings=[ParsedFinding(severity="high", criterion_id="gate")],
            meta={**base, **extra},
            run_id=run_id,
        )
        assert [receipt.criterion_id for receipt in receipts] == ["gate"]
        assert receipts[0].verdict == "inconclusive"
        assert receipts[0].cmd == cmd
        assert receipts[0].excerpt == "replay_paths scope could not be verified against frozen paths"
    assert calls["n"] == 0

