"""Wave 2A-1 executable contracts (AC2-2.1 through AC2-2.4)."""

import json
import os
import re
import subprocess
from dataclasses import replace
from typing import Literal, get_args, get_origin
from unittest.mock import Mock

import pytest
import yaml
from pydantic import ValidationError

from oh_bros import contracts
from oh_bros.quality import verifier
from oh_bros.workspace import isolation
from oh_bros.workspace import project_contract as project


MODES = {"must_pass", "red_to_green", "expect_red", "no_regression"}
REGRESSION_PATHS = ["tests/**", "test/**", "**/*_test.py", "**/test_*.py", "**/*.test.*", "**/*.spec.*"]


def test_legacy_task_json_and_additive_fields():
    alias = getattr(contracts, "CheckMode")
    assert get_origin(alias) is Literal and set(get_args(alias)) == MODES

    legacy = {
        "goal": "repair parser", "task_profile": "core", "requires_shell": True,
        "competing_group": "parser", "review_paths": ["src/**"], "override_reason": "routing only",
        "acceptance_criteria": [{"id": "unit", "text": "parses input", "check": "unit"}],
    }
    brief = contracts.TaskBrief.model_validate_json(json.dumps(legacy))
    assert brief.model_dump(mode="json", exclude_unset=True) == legacy
    assert brief.acceptance_criteria[0].mode is None
    assert (brief.max_changed_lines, brief.max_changed_files, brief.max_inner_heal) == (500, None, 0)
    assert brief.safety_override_reason is None
    extended = {
        **legacy, "acceptance_criteria": [{**legacy["acceptance_criteria"][0], "mode": "red_to_green"}],
        "max_changed_files": 4, "max_inner_heal": 1, "safety_override_reason": "approved exception",
    }
    brief = contracts.TaskBrief.model_validate(extended)
    restored = contracts.TaskBrief.model_validate_json(brief.model_dump_json(exclude_unset=True))
    assert restored.model_dump(mode="json", exclude_unset=True) == extended


def test_legacy_observed_report_json_and_additive_fields():
    check = {"id": "unit", "cmd": "unit", "exit_code": 1, "passed": False}
    legacy = {"agent_id": "a", "family": "test", "cwd": ".", "exit_code": 1, "duration_s": 0.5, "checks": [check]}
    report = contracts.ObservedReport.model_validate_json(json.dumps(legacy))
    assert report.model_dump(mode="json", exclude_unset=True) == legacy
    assert (report.checks[0].mode, report.checks[0].baseline_exit_code) == ("", None)
    assert (report.diff_sha256, report.budget_violations, report.inner_heal_rounds) == ("", [], 0)
    assert (report.review_verdict, report.review_target, report.integration_state_id, report.spec_digest) == (
        "", None, None, "",
    )
    extended = {
        **legacy, "diff_sha256": "1" * 64, "budget_violations": ["files"], "inner_heal_rounds": 1,
        "review_verdict": "pass", "review_target": "integration", "integration_state_id": "tree",
        "spec_digest": "2" * 64, "checks": [{**check, "mode": "must_pass", "baseline_exit_code": 2}],
    }
    report = contracts.ObservedReport.model_validate(extended)
    restored = contracts.ObservedReport.model_validate_json(report.model_dump_json(exclude_unset=True))
    assert restored.model_dump(mode="json", exclude_unset=True) == extended


def test_project_yaml_load_defaults_and_round_trip(tmp_path):
    file = tmp_path / ".oh-bros.yaml"
    file.write_text(
        "version: 1\nverification:\n  baseline_required: false\n  frozen_checks:\n"
        "    - id: unit\n      cmd: run unit\n      frozen_paths: [tests/unit.py]\n",
        encoding="utf-8",
    )
    contract = project.load_project_contract(tmp_path)
    cfg = contract.verification
    assert cfg.baseline_required is False
    assert (cfg.path_gates, cfg.require_checks, cfg.regression_test_paths, cfg.max_parallel_writers) == (
        [], "medium_high", REGRESSION_PATHS, None,
    )
    frozen, = cfg.frozen_checks
    assert (frozen.id, frozen.cmd, frozen.frozen_paths, frozen.mode) == ("unit", "run unit", ["tests/unit.py"], None)
    gate_type = getattr(project, "PathGateSpec")
    gate = gate_type(id="lint", cmd="run lint")
    assert (gate.paths, gate.frozen_paths, gate.mode) == ([], [], None)
    legacy = yaml.safe_load(file.read_text(encoding="utf-8"))
    wire = contract.model_dump(mode="json", exclude_unset=True, exclude={"source_path"})
    assert yaml.safe_load(yaml.safe_dump(wire)) == legacy
    extended = legacy
    extended["verification"]["frozen_checks"][0]["mode"] = "no_regression"
    extended["verification"].update(
        require_checks="all", regression_test_paths=["qa/**"], max_parallel_writers=2,
        path_gates=[{"id": "lint", "cmd": "run lint", "paths": ["src/**"], "frozen_paths": ["qa"], "mode": "must_pass"}],
    )
    file.write_text(yaml.safe_dump(extended), encoding="utf-8")
    parsed = project.load_project_contract(tmp_path)
    assert isinstance(parsed.verification.path_gates[0], gate_type)
    encoded = parsed.model_dump(mode="json", exclude_unset=True, exclude={"source_path"})
    assert yaml.safe_load(yaml.safe_dump(encoded)) == extended
    assert project.VerificationConfig(require_checks="none").require_checks == "none"
    with pytest.raises(ValidationError):
        project.VerificationConfig(require_checks="sometimes")


def test_check_models_reject_unknown_modes():
    gate_type = getattr(project, "PathGateSpec")
    for model, fields in (
        (contracts.AcceptanceCriterion, {"id": "x", "text": "test"}),
        (contracts.VerificationCheckResult, {"id": "x", "cmd": "test", "exit_code": 0, "passed": True}),
        (project.FrozenCheckSpec, {"id": "x", "cmd": "test"}),
        (gate_type, {"id": "x", "cmd": "test"}),
    ):
        for mode in MODES:
            assert model(**fields, mode=mode).mode == mode
        with pytest.raises(ValidationError):
            model(**fields, mode="unknown")


def _write(root, rel, content):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


# With -z, Git reports the embedded tab as part of one path. Windows forbids tabs in filenames.
RETIRED_CASE = "qa/retired file.case" if os.name == "nt" else "qa/retired\tfile.case"


@pytest.fixture(params=["git", "snapshot"])
def changed_workspace(request, tmp_path, monkeypatch):
    # Isolate discovery, excludes, hooks and EOL policy from the invoking developer's Git settings.
    # Removing GIT_CONFIG_COUNT disables the indexed entries. Restoring empty values loses them on Windows.
    for name in list(os.environ):
        if name.startswith("GIT_") and not name.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_")):
            monkeypatch.delenv(name)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_ATTR_NOSYSTEM", "1")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "xdg"))
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))
    root = tmp_path / "project"
    before = b"first\nold\nlast\n"
    _write(root, "src/value.txt", before)
    _write(root, RETIRED_CASE, b"one\ntwo\n")
    if request.param == "git":
        def git(*args):
            return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, timeout=30).stdout

        git("init", "--template=")
        git("config", "core.autocrlf", "false")
        git("add", "--force", ".")
        git("-c", "user.name=Spec", "-c", "user.email=spec@example.invalid", "commit", "-m", "fixture")
        ws = isolation.PreparedWorkspace(
            mode="git_worktree", work_dir=root, project_root=root, base_commit=git("rev-parse", "HEAD").decode().strip(),
        )
    else:
        snapshot = tmp_path / "run-baseline"
        _write(snapshot, "src/value.txt", before)
        _write(snapshot, RETIRED_CASE, b"one\ntwo\n")
        _write(root, "src/value.txt", b"unrelated live project contents\n")
        ws = isolation.prepare_isolated_workspace(
            project_root=root, snapshot_source=snapshot, run_id="spec", task_id="counts", attempt=1, disposable=True,
        )
        assert ws.mode == "dir_snapshot"
    work = ws.work_dir
    changed = b"first\nnew\nextra\nlast\n"
    _write(work, "src/value.txt", changed.replace(b"\n", b"\r\n") if request.param == "git" else changed)
    (work / RETIRED_CASE).unlink()
    _write(work, "tool notes.txt", b"one\ntwo")
    _write(work, "qa/nested/new.case", b"A\nB\nC\n")
    _write(work, "raw.bin", b"x" * 8191 + b"\x00\nbinary\n")
    return ws


TOUCHED = ["src/value.txt", RETIRED_CASE, "tool notes.txt", "qa/nested/new.case", "raw.bin"]


def test_observation_counts_text_and_hashes_every_touched_file(changed_workspace):
    ws = changed_workspace
    observe = isolation.observe_workspace_changes
    obs = observe(ws, read_only=False, write_scope=[])
    assert set(obs.diff_files) == {"src/value.txt", RETIRED_CASE}
    assert set(obs.untracked_files) == {"tool notes.txt", "qa/nested/new.case", "raw.bin"}
    assert (obs.added_lines, obs.removed_lines) == (7, 3)
    digest = getattr(isolation, "compute_workspace_diff_sha256")
    assert re.fullmatch("[0-9a-f]{64}", obs.diff_sha256)
    assert obs.diff_sha256 == digest(ws.work_dir, TOUCHED)
    assert observe(ws, read_only=False, write_scope=[]).diff_sha256 == obs.diff_sha256

    # Each operation changes exactly one input to the observed digest.
    previous = obs.diff_sha256
    for rel, data in [
        ("src/value.txt", b"new tracked content\n"), ("tool notes.txt", b"new untracked content\n"),
        ("raw.bin", b"\0other\nbinary\n"), (RETIRED_CASE, b"restored with different contents\n"),
    ]:
        _write(ws.work_dir, rel, data)
        current = observe(ws, read_only=False, write_scope=[]).diff_sha256
        assert current != previous, rel
        previous = current
    (ws.work_dir / RETIRED_CASE).unlink()
    assert observe(ws, read_only=False, write_scope=[]).diff_sha256 != previous


def test_budget_uses_only_supplied_paths_and_custom_test_glob(changed_workspace):
    ws = changed_workspace
    stats = getattr(isolation, "compute_diff_budget_stats")
    kwargs = {"ws": ws, "regression_test_paths": ["qa/**/*.case"]}
    # Source replacement + insertion (3), source addition (2), QA deletion (2), QA addition (3), binary (0).
    assert stats(ws.work_dir, touched_files=TOUCHED, **kwargs) == (5, 10, 5)
    assert stats(ws.work_dir, touched_files=["tool notes.txt", RETIRED_CASE, "raw.bin"], **kwargs) == (2, 4, 3)
    assert stats(ws.work_dir, touched_files=[], **kwargs) == (0, 0, 0)


def test_snapshot_baseline_copy_and_explicit_override(tmp_path, monkeypatch):
    root = tmp_path / "live"
    _write(root, "data", b"keep\nold\n")
    monkeypatch.setattr(isolation, "detect_git_repo", lambda _: (False, None, None))
    ws = isolation.prepare_isolated_workspace(
        project_root=root, run_id="spec", task_id="base", attempt=1, disposable=True,
    )
    _write(ws.work_dir, "data", b"keep\nreplaced\nextra\n")
    _write(root, "data", b"live project has moved on\n")
    assert ws.mode == "dir_snapshot"
    assert ws.baseline_dir is not None
    assert (ws.baseline_dir / "data").read_bytes() == b"keep\nold\n"
    obs = isolation.observe_workspace_changes(ws, read_only=False, write_scope=[])
    assert (obs.added_lines, obs.removed_lines) == (2, 1)

    external = tmp_path / "external-baseline"
    _write(external, "data", b"keep\nreplaced\n")
    ws = replace(ws, baseline_hashes=isolation.snapshot_directory_hashes(external))
    obs = isolation.observe_workspace_changes(ws, read_only=False, write_scope=[], baseline_dir=external)
    assert (obs.added_lines, obs.removed_lines) == (1, 0)
    stats = getattr(isolation, "compute_diff_budget_stats")
    assert stats(ws.work_dir, ws=ws, touched_files=["data"], regression_test_paths=[], baseline_dir=external) == (1, 1, 1)


def test_snapshot_ignores_line_counts_for_modified_and_deleted_binary_files(tmp_path, monkeypatch):
    root = tmp_path / "non-git"
    for rel in ("modified.bin", "deleted.bin"):
        _write(root, rel, b"first\n\0second\n")
    monkeypatch.setattr(isolation, "detect_git_repo", lambda _: (False, None, None))
    ws = isolation.prepare_isolated_workspace(
        project_root=root, run_id="spec", task_id="binary", attempt=1, disposable=True,
    )
    _write(ws.work_dir, "modified.bin", b"changed\n\0still binary\n")
    (ws.work_dir / "deleted.bin").unlink()
    obs = isolation.observe_workspace_changes(ws, read_only=False, write_scope=[])
    assert set(obs.diff_files) == {"modified.bin", "deleted.bin"}
    assert (obs.added_lines, obs.removed_lines) == (0, 0)
    stats = getattr(isolation, "compute_diff_budget_stats")
    assert stats(ws.work_dir, ws=ws, touched_files=obs.diff_files, regression_test_paths=[]) == (0, 0, 2)


def test_digest_normalizes_sorts_deduplicates_and_binds_paths(tmp_path):
    digest = getattr(isolation, "compute_workspace_diff_sha256")
    assert isolation.WorkspaceObservation().diff_sha256 == ""
    assert isolation.PreparedWorkspace(mode="direct", work_dir=tmp_path, project_root=tmp_path).baseline_dir is None
    _write(tmp_path, "sub/a", b"content")
    _write(tmp_path, "sub/b", b"content")
    expected = digest(tmp_path, ["sub/a", "gone"])
    assert expected == digest(tmp_path, ["gone", r"sub\a", "gone", "sub/a"])
    assert expected != digest(tmp_path, ["sub/b", "gone"])
    assert expected != digest(tmp_path, ["sub/a"])
    _write(tmp_path, "gone", b"")
    assert expected != digest(tmp_path, ["sub/a", "gone"])


def test_digest_distinguishes_link_from_deletion_and_regular_content(tmp_path):
    digest = getattr(isolation, "compute_workspace_diff_sha256")
    target, link = tmp_path / "target", tmp_path / "entry"
    target.write_bytes(b"first")
    missing = digest(tmp_path, ["entry"])
    try:
        link.symlink_to(target)
    except (OSError, NotImplementedError) as exc:
        pytest.skip(f"file symlink unavailable: {exc}")
    linked = digest(tmp_path, ["entry"])
    target.write_bytes(b"second")
    assert digest(tmp_path, ["entry"]) == linked
    link.unlink()
    link.write_bytes(target.read_bytes())
    assert len({missing, linked, digest(tmp_path, ["entry"])}) == 3


def _project(frozen=(), gates=()):
    return project.ProjectContract.model_validate({
        "verification": {"frozen_checks": list(frozen), "path_gates": list(gates)},
    })


@pytest.mark.parametrize("scope", [["src/api/*.py"], ["src/api/v1.py"]])
def test_merge_attaches_overlapping_gates_and_unions_frozen_paths(scope):
    merge = getattr(verifier, "merge_effective_checks")
    brief = [contracts.AcceptanceCriterion(id="unit", text="existing", check=" unit ")]
    shared = {"id": "unit", "cmd": "unit", "mode": "no_regression", "frozen_paths": ["common", "a"]}
    contract = _project(
        [shared, {"id": "global", "cmd": "global cmd", "mode": "expect_red", "frozen_paths": ["always"]}],
        [
            {**shared, "paths": ["src/**/v?.py"], "frozen_paths": ["common", "b"]},
            {"id": "api", "cmd": "api cmd", "mode": "red_to_green", "paths": ["src/**/v?.py"], "frozen_paths": ["c"]},
            {"id": "doc", "cmd": "docs", "paths": ["docs/**"], "frozen_paths": ["docs"]},
        ],
    )
    merged = merge(brief, contract, scope_paths=scope)
    assert isinstance(merged, tuple)
    checks, frozen = merged
    assert len(checks) == 3 and all(isinstance(ac, contracts.AcceptanceCriterion) for ac in checks)
    assert {ac.id: ac.check.strip() for ac in checks} == {"unit": "unit", "global": "global cmd", "api": "api cmd"}
    modes = {ac.id: ac.mode for ac in checks}
    assert (modes["global"], modes["api"]) == ("expect_red", "red_to_green")
    assert sorted(frozen) == ["a", "always", "b", "c", "common"]


@pytest.mark.parametrize("source", ["brief", "frozen", "gate"])
@pytest.mark.parametrize("cmd,mode", [("other", None), ("unit", "expect_red"), ("   ", None)])
def test_merge_rejects_same_id_conflicts(source, cmd, mode):
    merge = getattr(verifier, "merge_effective_checks")
    spec = {"id": "unit", "cmd": "unit"}
    other = {"id": "unit", "cmd": cmd, "mode": mode}
    brief = [contracts.AcceptanceCriterion(id="unit", text="task", check=cmd, mode=mode)] if source == "brief" else []
    frozen = [spec, other] if source == "frozen" else [spec]
    gates = [{**other, "paths": ["src/**"]}] if source == "gate" else []
    with pytest.raises(ValueError, match=r"^project_check_id_conflict: unit$"):
        merge(brief, _project(frozen, gates), scope_paths=["src/a.py"])


def test_missing_brief_command_conflicts_only_when_project_checks_included():
    merge = getattr(verifier, "merge_effective_checks")
    brief = [contracts.AcceptanceCriterion(id="unit", text="manual")]
    contract = _project(
        [{"id": "unit", "cmd": "unit", "frozen_paths": ["always"]}],
        [{"id": "lint", "cmd": "lint", "paths": ["src/**"], "frozen_paths": ["lint.py"]}],
    )
    with pytest.raises(ValueError, match=r"^project_check_id_conflict: unit$"):
        merge(brief, contract, scope_paths=["src/a.py"])
    assert merge(brief, contract, scope_paths=["src/a.py"], include_project_checks=False) == (brief, [])


@pytest.mark.parametrize("check_id,default", [("spec", "must_pass"), ("spec-red", "must_pass"), ("unit", "no_regression")])
def test_resolve_mode_prefers_every_explicit_mode(check_id, default):
    resolve = getattr(verifier, "resolve_check_mode")
    assert resolve(check_id, None) == default
    for mode in MODES:
        assert resolve(check_id, mode) == mode


INVALID_RED = (0, 2, 3, 4, 5, 124, 126, 127, 9009)
LAUNCH_ERROR = "missing.exe is not recognized as an internal or external command"


def test_clean_red_excludes_infrastructure_and_launch_diagnostics():
    clean_red = getattr(verifier, "is_clean_red_exit")
    for rc in INVALID_RED:
        assert clean_red(rc, "test output") is False, rc
    assert clean_red(1, LAUNCH_ERROR) is False
    assert clean_red(1, "assertion failed") is True
    assert clean_red(7, "custom check failed") is True


def _verify(tmp_path, monkeypatch, mode, candidate, base, passed, *, check_id="unit", base_out="old", out="candidate"):
    rc, cases = candidate
    baseline = {} if base is None else {check_id: {"exit_code": base[0], "failed_cases": base[1], "excerpt": base_out}}
    run = Mock(return_value=(rc, out, cases))
    monkeypatch.setattr(verifier, "run_trusted_check_command", run)
    work = tmp_path / "candidate"
    work.mkdir()
    check = contracts.AcceptanceCriterion(id=check_id, text="run check", check="check", mode=mode)
    summary = verifier.verify_with_frozen_overlay(
        work_dir=work, project_root=work, checks=[check], contract=project.ProjectContract(), baseline_map=baseline,
    )
    run.assert_called_once()
    result, = summary.checks
    assert (result.id, result.exit_code, result.passed, summary.all_passed) == (check_id, rc, passed, passed)
    default_mode = "must_pass" if check_id.startswith("spec") else "no_regression"
    assert result.mode == (mode or default_mode)
    assert result.baseline_exit_code == (base[0] if base else None)
    return result


@pytest.mark.parametrize("rc", [0, 1, 124])
def test_must_pass_requires_zero_even_for_preexisting_failures(tmp_path, monkeypatch, rc):
    _verify(tmp_path, monkeypatch, "must_pass", (rc, ["old"]), (rc, ["old"]), rc == 0)


@pytest.mark.parametrize("rc,out,passed", [(1, "assertion failed", True), (1, LAUNCH_ERROR, False)]
                         + [(rc, "check output", False) for rc in INVALID_RED])
def test_expect_red_overrides_spec_prefix(tmp_path, monkeypatch, rc, out, passed):
    _verify(tmp_path, monkeypatch, "expect_red", (rc, []), None, passed, check_id="spec-red", out=out)


@pytest.mark.parametrize("base,base_out,rc,passed", [
    ((1, []), "assertion failed", 0, True), ((1, []), "assertion failed", 1, False),
    ((1, []), LAUNCH_ERROR, 0, False), (None, "", 0, False), ((None, []), "", 0, False),
] + [((rc, []), "output", 0, False) for rc in INVALID_RED])
def test_red_to_green_requires_clean_red_baseline_and_green_candidate(tmp_path, monkeypatch, base, base_out, rc, passed):
    result = _verify(tmp_path, monkeypatch, "red_to_green", (rc, []), base, passed, base_out=base_out)
    if not passed:
        assert "[red_to_green requires failing baseline]" in result.excerpt


@pytest.mark.parametrize("check_id,mode,candidate,base,passed", [
    ("spec-check", None, (1, ["old"]), (1, ["old"]), False),
    ("spec-check", "no_regression", (1, ["old"]), (1, ["old"]), True),
    ("unit", None, (1, ["old"]), (1, ["old", "fixed"]), True),
    ("unit", "no_regression", (0, []), None, True),
    ("unit", "no_regression", (1, ["old", "new"]), (1, ["old"]), False),
    ("unit", "no_regression", (1, ["old"]), (2, ["old"]), False),
    ("unit", "no_regression", (1, ["old"]), (None, ["old"]), False),
    ("unit", "no_regression", (1, ["old"]), None, False),
    ("unit", "no_regression", (1, ["<timeout>"]), (1, ["<timeout>"]), False),
    ("unit", "no_regression", (1, []), (1, []), False),
    ("unit", "no_regression", (124, ["old"]), (124, ["old"]), False),
    ("unit", "no_regression", (127, ["old"]), (127, ["old"]), False),
])
def test_verifier_preserves_differential_rules(tmp_path, monkeypatch, check_id, mode, candidate, base, passed):
    _verify(tmp_path, monkeypatch, mode, candidate, base, passed, check_id=check_id)
