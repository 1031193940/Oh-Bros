"""P2-5: file and inline plans share validation before the first state mutation."""

import inspect
import json
import os
import sqlite3
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

from oh_bros import mcp_server as server


RUN_ID = "file-plan"
SLICE = {"slice_id": "ui", "goal": "Build UI", "write_scope": ["ui.py"]}
STAGE = {"goal": "Define API", "contract_paths": ["api.py"]}
PLAN = {"slices": [SLICE], "contract_stage": STAGE, "objective": "Ship UI"}
OUTSIDE = "plan_file must reside inside project_root, the run directory, or plans directory."


@pytest.fixture
def project(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    root.mkdir()
    return root


@pytest.fixture
def operation(monkeypatch: pytest.MonkeyPatch) -> Mock:
    # Fail even on transient SQLite access that rolls back or removes its DB afterwards.
    monkeypatch.setattr(sqlite3, "connect", Mock(side_effect=AssertionError("SQLite opened during validation")))
    operation = Mock(return_value='{"ok":true}')
    monkeypatch.setattr(server.task_ops, "prepare_dag_operation", operation)
    return operation


def _reject(operation: Mock, project: Path | str, expected: str, **kwargs: object) -> None:
    paths = server.resolve_paths()
    result = json.loads(server.oh_bros_prepare_dag(RUN_ID, str(project), **kwargs))
    assert result["ok"] is False
    assert expected in result["error"], result
    operation.assert_not_called()
    sqlite3.connect.assert_not_called()
    assert not paths.db_path.exists()
    assert not (paths.runs_dir / RUN_ID).exists()


@pytest.mark.parametrize("suffix", [".json", ".yaml", ".yml", ".YML"])
@pytest.mark.parametrize("location", ["relative", "absolute", "run", "plans"])
def test_file_matches_inline_plan(project: Path, operation: Mock, location: str, suffix: str) -> None:
    paths = server.resolve_paths()
    root = {"run": paths.runs_dir / RUN_ID, "plans": paths.data_dir / "plans"}.get(location, project)
    path = root / "nested" / ("plan" + suffix)
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(PLAN) if suffix == ".json" else yaml.safe_dump(PLAN), encoding="utf-8")
    supplied = path.relative_to(project) if location == "relative" else path
    response = server.oh_bros_prepare_dag(RUN_ID, str(project), plan_file=str(supplied), max_tool_calls=7)
    assert json.loads(response)["ok"], response
    operation.assert_called_once()
    plan, order = operation.call_args.args
    assert order == ["stage0-contract", "ui"]
    assert plan["stage1_slices"][0]["depends_on"] == ["stage0-contract"]
    assert operation.call_args.kwargs["dag_defaults"]["max_tool_calls"] == 7
    server.oh_bros_prepare_dag(RUN_ID, str(project), "Ship UI", [SLICE], STAGE, 7)
    assert operation.call_count == 2
    assert operation.call_args.args == (plan, order)


def test_positional_signature_and_empty_inline_objective(project: Path, operation: Mock) -> None:
    parameters = inspect.signature(server.oh_bros_prepare_dag).parameters
    assert list(parameters) == [
        "run_id", "project_root", "objective", "slices", "contract_stage", "max_tool_calls",
        "timeout_s", "tool_idle_timeout_s", "reasoning_timeout_s", "task_profile",
        "salvage_on_timeout", "plan_file",
    ]
    assert parameters["objective"].default == ""
    assert parameters["slices"].default is parameters["plan_file"].default is None
    server.oh_bros_prepare_dag(RUN_ID, str(project), "", [SLICE], None, 0, 90, 30, 20, "test", False)
    operation.assert_called_once()
    assert operation.call_args.args[0]["objective"] == ""
    assert operation.call_args.kwargs["dag_defaults"] == {
        "max_tool_calls": 0, "timeout_s": 90, "tool_idle_timeout_s": 30,
        "reasoning_timeout_s": 20, "task_profile": "test", "salvage_on_timeout": False,
    }


@pytest.mark.parametrize(("inline", "file_value", "expected"), [
    (" Ship UI ", "Ship UI", "Ship UI"), (" ", " Ship UI ", "Ship UI"),
    ("Ship UI", None, "Ship UI"), ("Ship UI", "   ", "Ship UI"), ("", None, ""),
])
def test_objective(project: Path, operation: Mock, inline: str, file_value: str | None, expected: str) -> None:
    payload = {"slices": [SLICE], "contract_stage": None, "objective": file_value}
    (project / "plan.json").write_text(json.dumps(payload), encoding="utf-8")
    server.oh_bros_prepare_dag(RUN_ID, str(project), inline, plan_file=" plan.json ")
    operation.assert_called_once()
    assert operation.call_args.args[0]["objective"] == expected
    assert operation.call_args.args[0]["stage0_contract"] is None


def test_file_only_slices(project: Path, operation: Mock) -> None:
    (project / "plan.json").write_text(json.dumps({"slices": [SLICE]}), encoding="utf-8")
    server.oh_bros_prepare_dag(RUN_ID, str(project), plan_file="plan.json")
    operation.assert_called_once()
    plan, order = operation.call_args.args
    assert plan["objective"] == ""
    assert plan["stage0_contract"] is None
    assert order == ["ui"]


def test_invalid_run_before_loading(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    loader = Mock(side_effect=AssertionError("read plan before validating run_id"))
    monkeypatch.setattr(server, "_load_dag_plan_file", loader)
    result = json.loads(server.oh_bros_prepare_dag("../other", str(project), plan_file="plan.json"))
    assert result["ok"] is False
    loader.assert_not_called()
    operation.assert_not_called()
    sqlite3.connect.assert_not_called()
    assert not server.resolve_paths().runs_dir.exists()


@pytest.mark.parametrize(("kwargs", "error"), [
    ({}, "Provide either slices or plan_file."),
    ({"slices": [], "plan_file": ""}, "Provide either slices or plan_file, not both."),
    ({"contract_stage": {}, "plan_file": "plan.json"}, "Provide contract_stage inside plan_file, not as an inline argument."),
    ({"objective": "Other", "plan_file": "plan.json"}, "Conflicting objective provided inline and in plan_file."),
    ({"slices": {"bad": 1}}, "invalid_slice"),
    ({"slices": [SLICE, SLICE]}, "duplicate_slice_id"),
    ({"slices": [SLICE], "contract_stage": {"goal": "incomplete"}}, "invalid_contract_stage"),
])
def test_argument_errors(project: Path, operation: Mock, kwargs: dict, error: str) -> None:
    (project / "plan.json").write_text(json.dumps(PLAN), encoding="utf-8")
    _reject(operation, project, error, **kwargs)


@pytest.mark.parametrize(("path", "error"), [
    ("  ", "non-empty"), (123, "non-empty"), ("bad\x00.json", "NUL"),
    (r"\\host\share\plan.json", "UNC"), ("//host/share/plan.json", "UNC"),
    ("sub/../plan.json", ".."), ("../plan.json", ".."), ("plan.txt", "suffix"),
    ("missing.json", "plan_file"), ("directory.json", "regular file"),
])
def test_invalid_path(project: Path, operation: Mock, path: object, error: str) -> None:
    (project / "directory.json").mkdir()
    _reject(operation, project, error, plan_file=path)


def test_outside_project_and_wrong_run(project: Path, operation: Mock) -> None:
    paths = server.resolve_paths()
    for path in (project.parent / "plan.json", paths.runs_dir / "other" / "plan.json"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(PLAN), encoding="utf-8")
        _reject(operation, project, OUTSIDE, plan_file=str(path))
    # The cwd contains a valid plan but a relative name must only search project_root.
    _reject(operation, project, "plan_file", plan_file="plan.json")
    if sys.platform == "win32":
        drive = "Y:" if project.drive.upper() == "Z:" else "Z:"
        _reject(operation, project, OUTSIDE, plan_file=drive + r"\plan.json")


def test_invalid_project_even_with_absolute_plan(project: Path, operation: Mock) -> None:
    path = server.resolve_paths().data_dir / "plans" / "plan.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(PLAN), encoding="utf-8")
    _reject(operation, "  ", "project_root", plan_file=str(path))
    _reject(operation, project / "missing", "project_root", plan_file=str(path))
    _reject(operation, path, "project_root", plan_file=str(path))


@pytest.mark.parametrize(("suffix", "contents", "error"), [
    (".json", b"\xff", "UTF-8"), (".json", b"{", "Invalid JSON"),
    (".yaml", b"slices: [", "YAML"), (".yml", b"!!python/object:os.system {}", "YAML"),
    (".json", b"[]", "object"), (".json", b"{}", "slices"),
    (".yaml", b"slices: {}", "slices"), (".yaml", b"slices: []\n1: bad", "top-level"),
    (".json", b'{"slices":[],"timeout_s":1}', "top-level"),
    (".yaml", b"slices: []\ncontract_stage: []", "contract_stage"),
    (".yaml", b"slices: []\nobjective: false", "objective"),
])
def test_bad_file(project: Path, operation: Mock, suffix: str, contents: bytes, error: str) -> None:
    path = project / ("plan" + suffix)
    path.write_bytes(contents)
    _reject(operation, project, error, plan_file=path.name)


def test_parser_recursion_error(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    (project / "plan.yaml").write_text("slices: []", encoding="utf-8")
    monkeypatch.setattr(yaml, "safe_load", Mock(side_effect=RecursionError))
    _reject(operation, project, "Invalid JSON or YAML", plan_file="plan.yaml")


@pytest.mark.parametrize(("updates", "error"), [
    ({"slices": [None]}, "invalid_slice"),
    ({"slices": [{**SLICE, "unexpected": True}]}, "invalid_slice"),
    ({"slices": [{**SLICE, "acceptance_criteria": [{"cmd": "test"}]}]}, "acceptance_criteria"),
    ({"slices": [SLICE, SLICE]}, "duplicate_slice_id"),
    ({"slices": [{**SLICE, "depends_on": ["ui"]}]}, "dag_cycle_detected"),
    ({"slices": [{**SLICE, "write_scope": []}]}, "invalid_write_scope"),
    ({"contract_stage": {**STAGE, "unexpected": True}}, "invalid_contract_stage"),
    ({"contract_stage": {**STAGE, "contract_paths": []}}, "empty_contract_paths"),
    ({"contract_stage": {**STAGE, "contract_paths": ["*"]}}, "invalid_write_scope"),
])
def test_invalid_partition(project: Path, operation: Mock, updates: dict, error: str) -> None:
    (project / "plan.json").write_text(json.dumps({**PLAN, **updates}), encoding="utf-8")
    _reject(operation, project, error, plan_file="plan.json")


def test_file_size_boundary(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    assert server._MAX_DAG_PLAN_FILE_BYTES == 8 * 1024 * 1024
    data = json.dumps(PLAN).encode()
    monkeypatch.setattr(server, "_MAX_DAG_PLAN_FILE_BYTES", len(data))
    path = project / "plan.json"
    path.write_bytes(data + b" ")
    _reject(operation, project, "exceeds", plan_file=path.name)
    path.write_bytes(data)
    server.oh_bros_prepare_dag(RUN_ID, str(project), plan_file=path.name)
    operation.assert_called_once()


@pytest.mark.parametrize("component", ["project", "directory", "file", "plans"])
def test_reparse_point(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch, component: str) -> None:
    root = server.resolve_paths().data_dir / "plans" if component == "plans" else project
    path = root / "sub" / "plan.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(PLAN), encoding="utf-8")
    blocked = {"directory": path.parent, "file": path}.get(component, root)
    monkeypatch.setattr(server, "is_reparse_or_symlink", lambda candidate: candidate == blocked)
    _reject(operation, project, OUTSIDE if component == "plans" else "reparse", plan_file=str(path))


def test_descriptor_substitution(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("plan.json", "other.json"):
        (project / name).write_text(json.dumps(PLAN), encoding="utf-8")
    monkeypatch.setattr(server, "_open_dag_plan_fd", lambda *_: os.open(project / "other.json", os.O_RDONLY))
    _reject(operation, project, "changed during open", plan_file="plan.json")


@pytest.mark.skipif(sys.platform != "win32", reason="Windows final handle path")
def test_handle_path_mismatch(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    (project / "plan.json").write_text(json.dumps(PLAN), encoding="utf-8")
    monkeypatch.setattr(server, "_win32_final_path_for_fd", lambda _: str(project / "other.json"))
    _reject(operation, project, "handle", plan_file="plan.json")


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="POSIX FIFO")
def test_reject_fifo_before_open(project: Path, operation: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    os.mkfifo(project / "pipe.json")
    monkeypatch.setattr(server, "_open_dag_plan_fd", Mock(side_effect=AssertionError("opened FIFO")))
    _reject(operation, project, "regular file", plan_file="pipe.json")
