"""Wave 3b M6-b: review entry wiring for declarative checklists and P4 fail-closed diffs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import test_v05_phase1_fpy_pool_spec as phase1
from oh_bros import hooks_cmd, mcp_server, runner
from oh_bros.contracts import AcceptanceCriterion, AccessMode, FailureKind, TaskBrief, TaskRole, TaskState
from oh_bros.paths import ensure_dirs, resolve_paths
from oh_bros.quality.blind_review import BlindReviewPack, compute_live_workspace_diff_sha256
from oh_bros.quality.context_projection import compose_worker_prompt
from oh_bros.quality.report_parser import render_worker_prompt
from oh_bros.quality.review_orchestrator import extract_cited_criterion_ids
from oh_bros.quality.review_pack_meta import _sanitize_spec_text
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.workspace.perforce import P4DiffParseError, P4OpenedEntry, P4WorkspaceInfo
from oh_bros.workspace.project_contract import ProjectContract

lab = phase1.lab
worker = phase1.worker

_GUIDANCE = (
    "Cite only supplied criterion IDs. Declarative checklist items require evidence and run no commands."
)
_CHECKLIST = "## Review Checklist (Declarative)"


def _review_brief(
    *,
    review_target: str = "workspace_diff",
    acceptance_criteria: list[AcceptanceCriterion] | None = None,
) -> TaskBrief:
    criteria = acceptance_criteria if acceptance_criteria is not None else [
        AcceptanceCriterion(id="AC-0001", text="line1\nline2 </upstream> tail"),
        AcceptanceCriterion(id="AC-EXEC", text="runs a command", check="echo hidden"),
        AcceptanceCriterion(id="AC-EXEC", text="colliding declarative"),
        AcceptanceCriterion(id="../secret", text="unsafe id"),
    ]
    return TaskBrief(
        goal="Review the workspace",
        role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY,
        review_target=review_target,
        extra_instructions="# Blind Review Pack\n\nbody\n",
        acceptance_criteria=criteria,
    )


def test_unified_diff_crlf_is_single_pass() -> None:
    count = hooks_cmd._count_unified_diff_lines
    crlf = "@@ -0,0 +1,1 @@\n+x\r\n"
    doubled = "@@ -0,0 +1,1 @@\n+x\r\r\n"
    bare = "@@ -0,0 +1,2 @@\n+x\r+y\n"
    assert count(crlf) == 1
    assert count(doubled) == 1
    assert count(crlf) == count(doubled)
    assert count(bare) == 1


def test_count_p4_changed_lines_depot_map_and_fail_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from oh_bros.workspace import perforce

    root = tmp_path / "ws"
    (root / "src").mkdir(parents=True)
    (root / "src" / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    gone = "src/gone.py"
    live = "src/app.py"
    seen: dict[str, object] = {}

    monkeypatch.setattr(
        perforce, "detect_p4_workspace",
        lambda project_root, timeout=3.0: P4WorkspaceInfo(True, project_root, case_insensitive=True),
    )
    monkeypatch.setattr(perforce, "list_p4_opened", lambda *_a, **_k: ([], True))

    def inspect(
        project_root: Path, rels: list[str], timeout: float = 10.0,
        case_insensitive: bool | None = None, **kwargs: object,
    ):
        seen["inspect_ci"] = case_insensitive
        seen["inspect_raise"] = kwargs.get("raise_on_error")
        return {gone: {"depotFile": "//depot/src/gone.py", "haveRev": "4"}}

    def depot_map(opened, inspected, wanted, *, case_insensitive: bool):
        seen["map_ci"] = case_insensitive
        return {"//depot/src/gone.py": gone}

    def diff(project_root, files, **kwargs):
        seen["diff_files"] = list(files)
        seen["diff_kwargs"] = kwargs
        return {}

    def printed(project_root, spec, rev=None, *, max_bytes=None, timeout=10.0):
        seen["print"] = (spec, rev)
        return b"gone\n", False

    monkeypatch.setattr(perforce, "inspect_p4_concrete_paths", inspect)
    monkeypatch.setattr(perforce, "build_p4_depot_map", depot_map)
    monkeypatch.setattr(perforce, "diff_p4_files", diff)
    monkeypatch.setattr(perforce, "print_p4_revision_bytes", printed)
    total = hooks_cmd._count_p4_changed_lines([str(root / "src" / "gone.py")], root)
    assert total == 1
    assert seen["print"] == ("//depot/src/gone.py", "4")
    assert seen["inspect_ci"] is True and seen["map_ci"] is True
    assert seen["inspect_raise"] is True
    assert "diff_files" not in seen

    def inspect_live(project_root, rels, timeout=10.0, case_insensitive=None, **_kwargs: object):
        seen["live_ci"] = case_insensitive
        return {live: {"depotFile": "//depot/src/app.py", "haveRev": "2", "action": "edit"}}

    def map_live(opened, inspected, wanted, *, case_insensitive: bool):
        seen["live_map_ci"] = case_insensitive
        return {k.casefold(): live for k in ("//depot/src/app.py",)}

    def diff_live(project_root, files, **kwargs):
        seen["live_files"] = list(files)
        seen["live_kwargs"] = kwargs
        return {live: ("@@ -1 +1 @@\n-old\n+new\n", False)}

    monkeypatch.setattr(perforce, "inspect_p4_concrete_paths", inspect_live)
    monkeypatch.setattr(perforce, "build_p4_depot_map", map_live)
    monkeypatch.setattr(perforce, "diff_p4_files", diff_live)
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 2
    assert seen["live_files"] == [live]
    assert seen["live_ci"] is True and seen["live_map_ci"] is True
    assert seen["live_kwargs"]["case_insensitive"] is True
    assert seen["live_kwargs"]["depot_to_rel"]
    assert gone not in seen["live_files"]

    def raise_parse(*_a, **_k):
        raise P4DiffParseError("p4 diff parse error: SECRET_STDOUT")

    monkeypatch.setattr(perforce, "build_p4_depot_map", raise_parse)
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 51
    monkeypatch.setattr(perforce, "build_p4_depot_map", map_live)
    monkeypatch.setattr(perforce, "probe_p4_local_path", lambda *_a, **_k: "blocked")
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 51

    def raise_os(*_a, **_k):
        raise OSError("blocked reparse")

    monkeypatch.setattr(perforce, "probe_p4_local_path", raise_os)
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 51
    monkeypatch.setattr(perforce, "diff_p4_files", raise_parse)
    monkeypatch.setattr(perforce, "probe_p4_local_path", lambda *_a, **_k: "regular")
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 51

    def raise_fstat(*_a: object, **kwargs: object) -> dict[str, dict[str, str]]:
        seen["fstat_raise"] = kwargs.get("raise_on_error")
        raise P4DiffParseError("p4 fstat failed")

    monkeypatch.setattr(perforce, "inspect_p4_concrete_paths", raise_fstat)
    assert hooks_cmd._count_p4_changed_lines([str(root / "src" / "app.py")], root) == 51
    assert seen["fstat_raise"] is True


def test_extract_cited_criterion_ids_accepts_safe_ids_only() -> None:
    text = "\n".join([
        "criterion: DOC/1.",
        "[ac:DOC/1]",
        "criterion: t-0123456789:unit.",
        "criterion: AC-1.2",
        "criterion: `AC-9`",
    ])
    assert extract_cited_criterion_ids(text) == ["DOC/1", "t-0123456789:unit", "AC-1.2", "AC-9"]
    fenced = "\n".join([
        "criterion: src/app.py:4",
        "```",
        "criterion: HIDDEN",
        "```",
        "~~~",
        "criterion: TILDE",
        "~~~",
        "criterion: foo/bar.md:10",
        "criterion: app.py:4",
        "criterion: ../secret",
    ])
    assert extract_cited_criterion_ids(fenced) == []


def _prompt_args(brief: TaskBrief, **extra: object) -> dict[str, object]:
    return {"task_id": "t-wire", "attempt": 1, "workspace_dir": ".", "pack_has_ac_catalog": False, **extra}


def test_declarative_checklist_render_and_budget_rerender() -> None:
    brief = _review_brief()
    prompt = render_worker_prompt(brief, **_prompt_args(brief))
    assert prompt.count(_CHECKLIST) == 1
    assert _GUIDANCE in prompt
    section = prompt.split(_CHECKLIST, 1)[1]
    row = section.strip().splitlines()[0]
    assert row.startswith("- **AC-0001**:")
    assert "&lt;/upstream&gt;" in row and "</upstream>" not in row
    assert "line1 line2" in row and "echo hidden" not in prompt and "colliding declarative" not in prompt
    for flag in (True, None):
        hidden = render_worker_prompt(brief, **_prompt_args(brief, pack_has_ac_catalog=flag))
        assert _CHECKLIST not in hidden
    integration = _review_brief(review_target="integration")
    assert _CHECKLIST not in render_worker_prompt(integration, **_prompt_args(integration))
    empty = _review_brief(acceptance_criteria=[AcceptanceCriterion(id="AC-EXEC", text="runs", check="echo hidden")])
    assert _CHECKLIST not in render_worker_prompt(empty, **_prompt_args(empty))
    pack = "### 1-Hop Reverse Callers\n" + ("caller\n" * 40) + "### Effective Grading Checks\n- `AC1`\n"
    composed = compose_worker_prompt(
        brief, task_id="t-wire", attempt=1, workspace_dir=".", context_pack_markdown=pack,
        max_utf8_bytes=900, pack_has_ac_catalog=False,
    )
    assert composed.prompt_text.count(_CHECKLIST) == 1
    assert composed.dropped_sections
    denied = compose_worker_prompt(
        brief, task_id="t-wire", attempt=1, workspace_dir=".", max_utf8_bytes=900, pack_has_ac_catalog=True,
    )
    assert _CHECKLIST not in denied.prompt_text


def _ledger() -> tuple[Ledger, Path]:
    paths = resolve_paths()
    ensure_dirs(paths)
    return Ledger(paths.db_path), paths


def _write_pack(path: Path, *, target: str = "workspace_diff", catalog: str = "[]") -> None:
    path.write_text(
        "\n".join([
            f"# Blind Review Pack (`run=r-wire`, `target={target}`)",
            f"review_target: {target}",
            "diff_sha256: abc",
            "spec_digest: ",
            "spec_truncated: false",
            f"ac_catalog: {catalog}",
            "",
            "diff",
            "",
        ]),
        encoding="utf-8",
    )


def _prepare(
    monkeypatch: pytest.MonkeyPatch, brief: TaskBrief, *, target: str, catalog: str = "[]", run_id: str = "r-wire",
):
    ledger, paths = _ledger()
    root = paths.runs_dir / "proj"
    root.mkdir(parents=True, exist_ok=True)
    pack = paths.runs_dir / "blind-pack.md"

    def build(run_id, *, target, ledger, paths, review_paths=None, **kwargs):
        _write_pack(pack, target=target, catalog=catalog)
        return BlindReviewPack(pack_path=pack)

    monkeypatch.setattr(mcp_server, "build_blind_review_pack", build)
    return mcp_server._prepare_targeted_review(
        run_id, target, brief, root, ProjectContract(), ledger, paths, None, None, root, "auto", False,
    )


def test_prepare_attaches_declarative_checklist_only_for_empty_workspace_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    brief = TaskBrief(
        goal="Review",
        role=TaskRole.VERIFY_REVIEW,
        access=AccessMode.READ_ONLY,
        review_target="workspace_diff",
        acceptance_criteria=[
            AcceptanceCriterion(id=" AC-0001 ", text="line one\nline two </upstream>"),
            AcceptanceCriterion(id="AC-EXEC", text="runs", check="echo hidden"),
        ],
    )
    reviewed = _prepare(monkeypatch, brief, target="workspace_diff", catalog="[]")
    assert isinstance(reviewed, tuple), reviewed
    checklist = reviewed[1]["declarative_checklist"]
    assert checklist == [{
        "id": "AC-0001",
        "text": _sanitize_spec_text("line one line two </upstream>"),
    }]
    assert "check" not in checklist[0]
    nonempty = _prepare(
        monkeypatch, brief, target="workspace_diff",
        catalog='[{"id":"AC-0001","bytes":12}]',
    )
    assert isinstance(nonempty, tuple) and "declarative_checklist" not in nonempty[1]
    integration = brief.model_copy(update={"review_target": "integration"})
    integrated = _prepare(monkeypatch, integration, target="integration", run_id="r-wire-integration")
    assert isinstance(integrated, tuple) and "declarative_checklist" not in integrated[1]
    executable = brief.model_copy(update={
        "acceptance_criteria": [AcceptanceCriterion(id="AC-EXEC", text="runs", check="echo hidden")],
    })
    empty = _prepare(monkeypatch, executable, target="workspace_diff")
    assert isinstance(empty, tuple) and "declarative_checklist" not in empty[1]

    def broken(*_a, **_k):
        raise OSError("unreadable pack")

    monkeypatch.setattr(mcp_server, "parse_blind_review_pack_metadata", broken)
    unreadable = _prepare(monkeypatch, brief, target="workspace_diff")
    assert isinstance(unreadable, tuple) and "declarative_checklist" not in unreadable[1]


@pytest.mark.parametrize("exc,needle,banned", [
    (subprocess.CalledProcessError(7, ["p4", "SECRET_CMD"], output="SECRET_STDOUT", stderr="SECRET_STDERR"),
     "exit code 7", ("SECRET_STDOUT", "SECRET_CMD", "SECRET_STDERR")),
    (P4DiffParseError("p4 diff parse error: ambiguous"), "p4 diff parse error: ambiguous", ("SECRET_STDOUT",)),
])
def test_prepare_pack_errors_do_not_leak_process_output(monkeypatch, exc, needle, banned) -> None:
    ledger, paths = _ledger()
    root = paths.runs_dir / "proj"
    root.mkdir(parents=True, exist_ok=True)
    brief = TaskBrief(
        goal="Review", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY, review_target="workspace_diff",
    )

    def boom(*_a, **_k):
        raise exc

    monkeypatch.setattr(mcp_server, "build_blind_review_pack", boom)
    raw = mcp_server._prepare_targeted_review(
        "r-wire", "workspace_diff", brief, root, ProjectContract(), ledger, paths, None, None, root, "auto", False,
    )
    assert isinstance(raw, str)
    assert needle in raw
    for secret in banned:
        assert secret not in raw


def _install_p4(monkeypatch: pytest.MonkeyPatch, root: Path, *, workspace: bool) -> dict[str, object]:
    seen: dict[str, object] = {"workspace": 0}

    def detect_workspace(project_root: Path, timeout: float = 3.0) -> P4WorkspaceInfo:
        seen["workspace"] = int(seen["workspace"]) + 1
        return P4WorkspaceInfo(True, project_root, case_insensitive=True)

    monkeypatch.setattr(mcp_server, "detect_git_repo", lambda *_a, **_k: (False, None, None))
    if workspace:
        monkeypatch.setattr(mcp_server, "detect_p4_workspace", detect_workspace)
    else:
        monkeypatch.setattr(mcp_server, "detect_p4_repo", lambda *_a, **_k: (True, root, "cli"))

    def opened(*_a, **_k):
        return seen["opened"], True

    def inspect(*_a, **kwargs):
        seen["inspect_kwargs"] = kwargs
        return seen["inspected"]

    def diff(*_a, **kwargs):
        seen["diff_args"] = _a
        seen["diff_kwargs"] = kwargs
        if seen.get("diff_error"):
            raise seen["diff_error"]
        return seen["diffs"]

    monkeypatch.setattr(mcp_server, "list_p4_opened", opened)
    monkeypatch.setattr(mcp_server, "inspect_p4_concrete_paths", inspect)
    monkeypatch.setattr(mcp_server, "diff_p4_files", diff)
    seen["opened"] = []
    seen["inspected"] = {}
    seen["diffs"] = {}
    return seen


def test_verify_self_edits_forwards_p4_scope_and_fails_closed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "ws"
    (root / "src").mkdir(parents=True)
    (root / "src" / "dirty.py").write_text("VALUE = 2\n", encoding="utf-8")
    (root / "src" / "clean.py").write_text("VALUE = 1\n", encoding="utf-8")
    seen = _install_p4(monkeypatch, root, workspace=True)
    seen["opened"] = [P4OpenedEntry("//depot/src/dirty.py", "//cli/src/dirty.py", "edit", "1", rel_path="src/dirty.py")]
    seen["inspected"] = {
        "src/gone.py": {"depotFile": "//depot/src/gone.py", "haveRev": "3"},
        "src/clean.py": {"depotFile": "//depot/src/clean.py", "haveRev": "1"},
    }
    seen["diffs"] = {"src/dirty.py": ("+VALUE = 2\n", False), "src/clean.py": ("", False)}
    verified = mcp_server._verify_self_edits(root, ["src/dirty.py", "src/clean.py", "src/gone.py", "src/new.py"])
    assert seen["workspace"] == 1
    kwargs = seen["diff_kwargs"]
    assert kwargs["case_insensitive"] is True
    assert kwargs["depot_to_rel"]
    assert kwargs["force_unopened"] is True and kwargs["raise_on_error"] is True
    assert seen["inspect_kwargs"]["case_insensitive"] is True
    assert seen["inspect_kwargs"]["raise_on_error"] is True
    diff_files = list(seen["diff_args"][1])
    assert diff_files == ["src/dirty.py", "src/clean.py"]
    assert "src/gone.py" not in diff_files and "src/new.py" not in diff_files
    assert verified["p4_verified"] == ["src/dirty.py", "src/gone.py"]
    assert verified["unverified"] == ["src/clean.py", "src/new.py"]
    assert "SECRET" not in json.dumps(verified)

    seen["diff_error"] = P4DiffParseError("p4 diff parse error: SECRET_STDOUT SECRET_CMD")
    failed = mcp_server._verify_self_edits(root, ["src/dirty.py", "src/gone.py"])
    assert failed["p4_verified"] == []
    assert failed["unverified"] == ["src/dirty.py", "src/gone.py"]
    assert "SECRET_STDOUT" not in json.dumps(failed)

    seen["diff_error"] = None
    alias = root / "src" / "alias.py"
    try:
        alias.symlink_to(root / "src" / "dirty.py")
    except OSError:
        real = mcp_server.probe_p4_local_path

        def blocked(project_root, project_resolved, rel, **kwargs):
            if rel.endswith("alias.py"):
                return "blocked"
            return real(project_root, project_resolved, rel, **kwargs)

        monkeypatch.setattr(mcp_server, "probe_p4_local_path", blocked)
        alias.write_text("x\n", encoding="utf-8")
    blocked_info = mcp_server._verify_self_edits(root, ["src/alias.py"])
    assert blocked_info["p4_verified"] == []
    assert blocked_info["unverified"] == ["src/alias.py"]

    def raise_fstat(*_a: object, **kwargs: object) -> dict[str, dict[str, str]]:
        assert kwargs.get("raise_on_error") is True
        raise P4DiffParseError("p4 fstat failed")

    monkeypatch.setattr(mcp_server, "inspect_p4_concrete_paths", raise_fstat)
    fstat_failed = mcp_server._verify_self_edits(root, ["src/dirty.py", "src/gone.py"])
    assert fstat_failed["p4_verified"] == []
    assert fstat_failed["unverified"] == ["src/dirty.py", "src/gone.py"]


@pytest.mark.parametrize("exc,needle,banned", [
    (P4DiffParseError("p4 diff parse error: ambiguous"), "p4 diff parse error: ambiguous", ()),
    (subprocess.CalledProcessError(2, ["p4", "SECRET_CMD"], output="SECRET_STDOUT", stderr="SECRET_STDERR"),
     "exit code 2", ("SECRET_STDOUT", "SECRET_CMD", "SECRET_STDERR")),
])
def test_runner_pack_failure_does_not_spawn(lab, worker, monkeypatch, exc, needle, banned) -> None:
    def boom(*_a, **_k):
        raise exc

    monkeypatch.setattr(runner, "build_blind_review_pack", boom)
    task_id = phase1.task(
        lab, "pack-fail", role="verify_review", access="read_only", review_target="workspace_diff",
    )
    result = runner.execute_task(task_id, paths=lab.paths)
    assert result.state == TaskState.FAILED, result.observed.failure_detail
    assert result.observed.failure_kind == FailureKind.TOOL_DEGRADED
    assert needle in (result.observed.failure_detail or "")
    for secret in banned:
        assert secret not in (result.observed.failure_detail or "")
    assert worker.turns == []


def _pack_text(diff_sha: str, *, catalog: str, specs: str) -> str:
    checks = "{}"
    if specs != "{}":
        decoded = json.loads(specs)
        checks = json.dumps({key: value["cmd"] for key, value in decoded.items()})
    return "\n".join([
        "# Blind Review Pack (`run=phase1`, `target=workspace_diff`)",
        "review_target: workspace_diff",
        f"diff_sha256: {diff_sha}",
        "spec_digest: ",
        "integration_state_id: ",
        "truncated: false",
        "diff_truncated: false",
        "spec_truncated: false",
        "omitted_files: []",
        "target_diff_files: []",
        "p0_p1_omitted_files: []",
        f"approved_checks: {checks}",
        f"approved_check_specs: {specs}",
        f"ac_catalog: {catalog}",
        "ac_check_map: {}",
        "",
        "diff body",
        "",
    ])


def _report(citation: str) -> str:
    return (
        "## Status\ndone\n## Summary\ninspected core.py:1\n"
        f"Verdict: pass\ncriterion: {citation}\n## Findings\n- none\n## Open Questions\n- none\n"
    )


def _receipt_verdicts(observed: object) -> list[str]:
    receipts = observed["replay_receipts"] if isinstance(observed, dict) else observed.replay_receipts
    verdicts = []
    for item in receipts:
        verdicts.append(item["verdict"] if isinstance(item, dict) else item.verdict)
    return verdicts


def test_cli_and_native_replay_share_declarative_exemption(lab, monkeypatch: pytest.MonkeyPatch) -> None:
    report_box = {"text": ""}
    prompts: list[str] = []
    meta = {"catalog": "[]", "specs": "{}"}
    adapter = runner.get_adapter("codex", paths=lab.paths)

    def invocation(*, brief, cwd, attempt_dir, prompt_text, **_kwargs):
        prompts.append(prompt_text)
        script = (
            "from pathlib import Path\n"
            f"Path({str(attempt_dir / 'fixture-report')!r}).write_text({report_box['text']!r}, encoding='utf-8')\n"
            "print('{\"type\":\"thread.started\",\"thread_id\":\"fixture-session\"}', flush=True)\n"
        )
        return SimpleNamespace(
            argv=[sys.executable, "-I", "-c", script], env=os.environ.copy(), cwd=cwd, stdin_bytes=b"",
            last_message_file=attempt_dir / "fixture-report",
        )

    monkeypatch.setattr(type(adapter), "build_invocation", lambda self, **kw: invocation(**kw))

    def fake_build(run_id, *, target, ledger, paths, review_paths=None, **kwargs):
        live = compute_live_workspace_diff_sha256(Path(lab.repo), run_dir=paths.runs_dir / run_id) or ""
        reviews = paths.runs_dir / run_id / "reviews"
        reviews.mkdir(parents=True, exist_ok=True)
        pack = reviews / "blind-workspace_diff-wire.md"
        pack.write_text(_pack_text(live, catalog=meta["catalog"], specs=meta["specs"]), encoding="utf-8")
        return BlindReviewPack(pack_path=pack)

    monkeypatch.setattr(runner, "build_blind_review_pack", fake_build)
    failing = f'"{sys.executable}" -c "raise SystemExit(1)"'
    specs = json.dumps({"gate": {"cmd": failing, "mode": "must_pass", "kind": "behavioral"}})
    cases = [
        ("pass", "[]", "{}", "AC-0001", "pass", []),
        ("deny", "[]", "{}", "AC-9999", "unverified", ["inconclusive"]),
        ("contra", "[]", specs, "gate", "fail", ["contradicted"]),
        ("catalog", '[{"id":"AC-0001","bytes":12}]', "{}", "AC-0001", "unverified", ["inconclusive"]),
    ]
    criteria = [{"id": "AC-0001", "text": "behavior holds"}]
    for name, catalog, spec_json, citation, verdict, receipt_kinds in cases:
        meta["catalog"] = catalog
        meta["specs"] = spec_json
        report_box["text"] = _report(citation)
        live = compute_live_workspace_diff_sha256(Path(lab.repo), run_dir=lab.paths.runs_dir / "phase1") or ""
        reviews = lab.paths.runs_dir / "phase1" / "reviews"
        reviews.mkdir(parents=True, exist_ok=True)
        pack = reviews / f"blind-native-{name}.md"
        pack.write_text(_pack_text(live, catalog=catalog, specs=spec_json), encoding="utf-8")
        brief = TaskBrief(
            goal=f"native {name}", role=TaskRole.VERIFY_REVIEW, access=AccessMode.READ_ONLY,
            review_target="workspace_diff", upstream_refs=[str(pack)],
            acceptance_criteria=[AcceptanceCriterion(id="AC-0001", text="behavior holds")],
        )
        row, _created = lab.db.prepare_task(
            run_id="phase1", request_id=f"native-{name}", project_root=str(lab.repo), brief=brief,
            agent_id="native:reviewer", family="openai", model=None, effort=None,
        )
        submitted = json.loads(mcp_server.oh_bros_report_submit(
            "phase1", row["task_id"], report_box["text"], duration_s=0.1, lease_token=row["lease_token"],
        ))
        assert submitted["ok"], submitted
        native = json.loads(lab.db.get_task(row["task_id"])["result_json"])["observed"]
        task_id = phase1.task(
            lab, f"cli-{name}", role="verify_review", access="read_only", review_target="workspace_diff",
            acceptance_criteria=criteria,
        )
        result = runner.execute_task(task_id, paths=lab.paths)
        assert result.state == TaskState.SUCCEEDED, (name, result.observed.failure_kind, result.observed.failure_detail)
        assert native["review_verdict"] == verdict == result.observed.review_verdict, name
        got = _receipt_verdicts(result.observed)
        assert got == _receipt_verdicts(native)
        if verdict == "fail":
            assert "contradicted" in got
        else:
            assert got == receipt_kinds
        if name == "pass":
            assert prompts[-1].count(_CHECKLIST) == 1 and _GUIDANCE in prompts[-1]
        if name == "catalog":
            assert _CHECKLIST not in prompts[-1]


def test_bros_review_skills_are_identical_and_bounded() -> None:
    root = Path(__file__).resolve().parents[1]
    public = (root / "plugins/oh-bros/skills/bros-review/SKILL.md").read_bytes()
    bundled = (root / "src/oh_bros/assets/plugin/skills/bros-review/SKILL.md").read_bytes()
    assert public == bundled
    assert len(public) <= 3200
    text = public.decode("utf-8")
    for needle in ("criterion: AC-", "P0/P1", "Verdict", "Declarative items run no commands", "outside fences"):
        assert needle in text
