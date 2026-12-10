"""Dashboard summaries are display metadata. Request identity and review evidence stay stable."""

import json
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

import pytest
import yaml

from oh_bros.contracts import AgentRecord, ModelOption, TaskBrief, normalize_task_summary
from oh_bros.paths import resolve_paths
from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES
from oh_bros.storage.sqlite_ledger import ConflictError, Ledger
from oh_bros.workspace.feature_partitioner import ContractStageSpec, ModuleSlice

RUN = "r-summary"
CHECK = {"id": "verify", "text": "Python is available", "check": f'"{sys.executable}" --version'}
ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(("value", "expected"), [
    (None, ""), ("", ""), ("\n\t　", ""), (0, "0"),
    ("　修复\r\n\t摘要\u00a0\u2003重放  ", "修复 摘要 重放"),
    ("界" * 65, "界" * 64),
    ("a" + "界" * 64, "a" + "界" * 63),
    ("😀" * 49, "😀" * 48),
])
def test_normalize_summary(value, expected):
    result = normalize_task_summary(value)
    assert result == expected
    assert len(result.encode("utf-8")) <= 192
    assert normalize_task_summary(result) == result


@pytest.mark.parametrize(("limit", "expected"), [(0, ""), (2, ""), (3, "界"), (4, "界"), (8, "界 😀")])
def test_custom_byte_limit(limit, expected):
    assert normalize_task_summary("界 😀", limit) == expected


@pytest.mark.parametrize(("model", "required"), [
    (TaskBrief, {"goal": "task"}),
    (ContractStageSpec, {"goal": "contract", "contract_paths": ["spec.md"]}),
    (ModuleSlice, {"slice_id": "one", "goal": "module", "write_scope": ["one.py"]}),
])
def test_model_defaults_and_normalization(model, required):
    assert model.model_validate_json(json.dumps(required)).summary == ""
    for value, expected in [(None, ""), (42, "42"), ("\n检查　 摘要\t", "检查 摘要"), ("字" * 80, "字" * 64)]:
        assert model.model_validate({**required, "summary": value}).summary == expected


def test_summary_is_outside_spec_digest():
    from oh_bros.quality.blind_review import compute_spec_digest

    brief = TaskBrief.model_validate({"goal": "inspect", "acceptance_criteria": [CHECK]})
    digest = compute_spec_digest([brief])
    assert compute_spec_digest([brief.model_copy(update={"summary": "检查验收条件"})]) == digest
    assert compute_spec_digest([brief.model_copy(update={"acceptance_criteria": []})]) != digest


@pytest.fixture
def prepare_api(tmp_path, monkeypatch):
    from oh_bros import mcp_server

    project = tmp_path / "project"
    project.mkdir()
    agent = AgentRecord(
        agent_id="codex", display_name="Codex", vendor="openai", family="openai",
        health="L3", selected_binary=sys.executable, capabilities=["code_read", "code_write"],
        model_options=[ModelOption(slug="writer", tier="flagship", family="openai",
                                   credential="verified", efforts=["high", "xhigh"])],
    )
    monkeypatch.setattr(mcp_server.DiscoveryEngine, "discover", lambda self, **kwargs: [agent])
    return mcp_server, project


def ok(raw):
    receipt = json.loads(raw)
    assert receipt["ok"] is True, receipt
    return receipt


@pytest.mark.parametrize("first", ["摘要\n 原文", "", None], ids=["normalized", "empty", "pre-upgrade"])
def test_prepare_replay_preserves_first_brief(prepare_api, first):
    api, repo = prepare_api
    args = dict(run_id=RUN, request_id="repeat", project_root=str(repo), goal="inspect", agent="codex")
    if first is not None:
        args["summary"] = first
    result = ok(api.oh_bros_prepare(**args))
    task_id = result["task_id"]
    ledger = Ledger(resolve_paths().db_path)
    original = ledger.get_task(task_id)["brief_json"]
    assert json.loads(original)["summary"] == ("摘要 原文" if first else "")
    if first is None:
        legacy = json.loads(original)
        del legacy["summary"]
        original = json.dumps(legacy)
        with closing(sqlite3.connect(resolve_paths().db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (original, task_id))

    replay = ok(api.oh_bros_prepare(**{**args, "summary": "新的仪表盘摘要"}))
    assert replay["created"] is False
    assert replay["task_id"] == task_id
    assert replay["revision"] == result["revision"] == 1
    assert ledger.get_task(task_id)["brief_json"] == original


@pytest.mark.parametrize("change", [
    {"goal": "new goal"},
    {"acceptance_criteria": [{**CHECK, "text": "new requirement"}]},
    {"timeout_s": 42},  # Outside _spec_view, still part of revision-1 identity.
])
def test_prepare_rejects_other_changes(prepare_api, change):
    api, repo = prepare_api
    args = dict(run_id=RUN, request_id="strict", project_root=str(repo), goal="inspect",
                agent="codex", acceptance_criteria=[CHECK])
    ok(api.oh_bros_prepare(**args, summary="初次检查"))
    replay = json.loads(api.oh_bros_prepare(**{**args, **change}, summary="重复检查"))
    assert replay["ok"] is False
    assert "Idempotency conflict" in replay["error"]


@pytest.mark.parametrize("legacy", [False, True], ids=["current", "pre-upgrade"])
def test_ledger_replay_compares_the_rest_of_the_brief(tmp_path, legacy):
    db_path = tmp_path / "tasks.db"
    ledger = Ledger(db_path)
    args = dict(run_id="r-ledger", request_id="repeat", project_root=str(tmp_path),
                agent_id="writer", family="openai", model=None, effort=None)
    brief = TaskBrief(goal="inspect", summary="" if legacy else "首次检查")
    row, created = ledger.prepare_task(**args, brief=brief)
    assert created and json.loads(row["brief_json"])["summary"] == brief.summary
    if legacy:
        original_json = brief.model_dump_json(exclude={"summary"})
        with closing(sqlite3.connect(db_path)) as conn, conn:
            conn.execute("UPDATE tasks SET brief_json=? WHERE task_id=?", (original_json, row["task_id"]))
        row = ledger.get_task(row["task_id"])

    changed = brief.model_copy(update={"summary": "后续摘要"})
    replay, created = ledger.prepare_task(**args, brief=changed)
    assert not created and replay == row

    for change in [{"goal": "different"}, {"extra_instructions": "different"}, {"max_changed_lines": 42}]:
        with pytest.raises(ConflictError, match="Idempotency conflict"):
            ledger.prepare_task(**args, brief=changed.model_copy(update=change))
    assert ledger.get_task(row["task_id"])["brief_json"] == row["brief_json"]


def test_concurrent_ledger_replays_keep_the_first_committed_summary(tmp_path):
    ledger = Ledger(tmp_path / "race.db")
    ready = Barrier(2, timeout=10)

    def prepare(summary):
        ready.wait()
        return ledger.prepare_task(
            run_id=RUN, request_id="shared", project_root=str(tmp_path),
            brief=TaskBrief(goal="inspect", summary=summary),
            agent_id="writer", family="openai", model=None, effort=None,
        )

    labels = ["审查测试", "核对摘要"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(prepare, labels))
    winners = [label for label, (_, created) in zip(labels, results) if created]
    assert len(winners) == 1
    rows = ledger.list_tasks(RUN)
    assert len(rows) == 1
    for row, _ in results:
        assert row == rows[0]
        assert json.loads(row["brief_json"])["summary"] == winners[0]


def test_dag_plan_and_ledger_keep_the_same_summaries_on_replay(prepare_api):
    api, repo = prepare_api
    args = dict(run_id=RUN, project_root=str(repo), objective="prepare a contract and two modules")
    stage = dict(slice_id=" spec ", goal="specify", contract_paths=["spec.md"], summary="拟定\n契约")
    slices = [
        dict(slice_id="two", goal="test", write_scope=["two.py"], depends_on=["one"]),
        dict(slice_id="one", goal="implement", write_scope=["one.py"], summary="实现模块"),
    ]
    for node in [stage, *slices]:
        node["acceptance_criteria"] = [CHECK]
    expected = {"spec": "拟定 契约", "one": "实现模块", "two": ""}

    def prepare_and_check():
        result = ok(api.oh_bros_prepare_dag(**args, contract_stage=stage, slices=slices))
        plan_file = json.loads(Path(result["plan_ref"]).read_text(encoding="utf-8"))
        plan = plan_file["plan"]
        nodes = [plan["stage0_contract"], *plan["stage1_slices"]]
        assert {node["slice_id"]: node["summary"] for node in nodes} == expected
        rows = Ledger(resolve_paths().db_path).list_tasks(RUN)
        assert {r["request_id"]: json.loads(r["brief_json"])["summary"] for r in rows} == expected
        assert plan_file["slice_task_map"] == {r["request_id"]: r["task_id"] for r in rows}
        return plan_file

    first = prepare_and_check()
    stage["summary"] = "修订契约"
    for node in slices:
        node["summary"] = "修订模块"
    assert prepare_and_check() == first


def test_claude_auth_remediation():
    priors = yaml.safe_load((ROOT / "src/oh_bros/assets/priors.yaml").read_bytes())
    assert "`claude auth login`" in priors["agents"]["claude-code"]["remediation_auth"]


@pytest.mark.parametrize("skill", PLUGIN_SKILL_NAMES)
def test_summary_guidance_is_packaged_verbatim(skill):
    relative = Path("skills") / skill / "SKILL.md"
    source = (ROOT / "plugins/oh-bros" / relative).read_bytes()
    assert (ROOT / "src/oh_bros/assets/plugin" / relative).read_bytes() == source
    assert any("`summary`" in line and "中文" in line for line in source.decode("utf-8").splitlines())
