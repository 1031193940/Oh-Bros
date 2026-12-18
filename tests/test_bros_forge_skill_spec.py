"""Offline regression coverage for the read-only Forge workflow."""

from __future__ import annotations

import json
import runpy

import pytest
from test_docs_surface_drift_spec import (
    MODEL_VISIBLE_TOOLS,
    OH_BROS_TOKEN_RE,
    PACKAGED_PLUGIN_DIR,
    PLUGIN_DIR,
    REPO_ROOT,
)
from test_m4_state_machine_ledger_spec import RUN, _commit, _prep, _task

from oh_bros.contracts import AccessMode, TaskRole, TaskState
from oh_bros.paths import resolve_paths
from oh_bros.setup_cmd import PLUGIN_SKILL_NAMES
from oh_bros.storage.sqlite_ledger import Ledger
from oh_bros.task_ops import decide_task_operation

SKILL = "skills/bros-forge/SKILL.md"


def test_forge_mirror_quotes_and_tools() -> None:
    raw = (PLUGIN_DIR / SKILL).read_bytes()
    assert raw == (PACKAGED_PLUGIN_DIR / SKILL).read_bytes()
    assert b"\r" not in raw and raw.endswith(b"\n")
    text = raw.decode("utf-8")
    example = "“深化离线同步方案的冲突处理与恢复机制”"
    assert any(line.startswith("调用 `oh_bros_prepare`") and example in line for line in text.splitlines())
    assert not set("‘’“”").intersection(text.replace(example, "", 1))
    assert set(OH_BROS_TOKEN_RE.findall(text)) <= MODEL_VISIBLE_TOOLS


def test_forge_setup_and_release_agree() -> None:
    release = runpy.run_path(str(REPO_ROOT / "scripts/verify_release_bundle.py"))
    assert PLUGIN_SKILL_NAMES == release["PLUGIN_SKILL_NAMES"]
    assert PLUGIN_SKILL_NAMES[PLUGIN_SKILL_NAMES.index("bros-arena") + 1] == "bros-forge"


# RC-1..RC-9: check the operative clauses and reject contradictory guidance.
@pytest.mark.parametrize(("required", "forbidden"), [
    pytest.param(
        ("Never invoke another skill automatically", "never edit repository files, index, commit or apply",
         'handing off explicit "save design doc" requests', "for separate user approval",
         "leave dropped claims closed", "read in-scope untracked files separately"),
        ('access="write"', "save the design directly", "automatically invoke `bros-orchestrate`"),
        id="read-only-handoffs",
    ),
    pytest.param(
        ('skill: "forge"', "--project-root <root> --save-state -", "0-worker sessions", "host_state.json",
         'oh_bros_status(run_id, view="recovery")', "closed read-only task anchors", "snapshot or closed reports"),
        ("--save-state <json-string>", "view=\"host_state\""),
        id="durable-recovery",
    ),
    pytest.param(
        ("unspecified -> `offline`", "`scoped` plus `web` takes their intersection",
         "host is the sole web actor", "not `native:browser`", "worker-cited external URL stays `[undetermined]`",
         "never substitute memory for verified external research"),
        ('network_policy="web"', "dispatch `native:research`", "dispatch `native:browser`"),
        id="source-policy",
    ),
    pytest.param(
        ("**tool-level** offline blocking", "outside `<upstream untrusted>`", "adapter web-tool denials",
         "fail-closed router filtering", "offline hydration", "not an OS-level firewall",
         "`files` is a context selector", "SHA-256 hashing", "handle permitted files on the host"),
        ("OS-level network isolation", "`files` is a read whitelist"),
        id="isolation-limits",
    ),
    pytest.param(
        ("`explore` targets `workhorse/medium`", "`design` targets `flagship/high` even at low risk",
         "`exempt_specialized`", '`native:self` is rejected for `access="read_only"`',
         'at most 1 `role="design"`', "at most 1 pre-mortem", "Do not downgrade routing floors"),
        ("`design` targets `workhorse/medium`", 'executor="native:self"'),
        id="routing",
    ),
    pytest.param(
        ('Always set `access="read_only"`, `network_policy="offline"`', 'never `"web"` for forge workers',
         "`stage_round=<1|2>`", "Never set `write_scope`, `competing_group`, `review_target`",
         "textual acceptance cues in `goal`", "omit `acceptance_criteria`", "without executable checks",
         "sanitized slice in `background`", "does not forward `upstream_refs`", "without automatic background dropping"),
        ("acceptance_criteria=[", "upstream_refs=", "automatically drops `background`"),
        id="worker-brief",
    ),
    pytest.param(
        ("Execute every prepared worker before waiting", "latest prepare or continue/reroute receipt",
         "replacement credentials from the ack receipt", "heartbeats and submission",
         "allocated `worktree_path` when present"),
        ("reuse the original lease_token", "stop calling tools until woken"),
        id="dispatch",
    ),
    pytest.param(
        ("oh_bros_artifact(ref, offset, limit)` until `next_offset` is null", "record drop counts with reasons",
         "`oh_bros_decide` using the current `revision` and `acknowledge_findings`",
         "map each verified finding to a revision", "freeze dependent work", "`needs_decision`"),
        ('decision="accept"', "close with `accept`"),
        id="verification-and-closure",
    ),
    pytest.param(
        ("hard cap: 2 forge rounds total", "Never run an automatic next round", "max 2 retries per task",
         "monotonic `version` and `round`", '`stage_round > max_rounds` or `status == "finalized"`',
         'persist `status: "finalized"`', "at most three ASCII `assumption:`", "at most one `MISSION.md` link"),
        ("max_rounds: 3", "automatically start round 2"),
        id="checkpoints",
    ),
])
def test_forge_guidance(required: tuple[str, ...], forbidden: tuple[str, ...]) -> None:
    text = " ".join((PLUGIN_DIR / SKILL).read_text(encoding="utf-8").split())
    for clause in required:
        assert clause in text
    for clause in forbidden:
        assert clause not in text


def test_completed_read_only_design_closes_with_acknowledge_findings(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = tmp_path_factory.mktemp("p4")
    monkeypatch.setenv("OH_BROS_DATA_DIR", str(root / "data"))
    ledger = Ledger(resolve_paths().db_path)
    task = _prep(ledger, root, "forge", access=AccessMode.READ_ONLY, role=TaskRole.DESIGN)
    task_id = task["task_id"]
    _commit(ledger, task_id)
    completed = _task(ledger, task_id)
    assert completed["state"] == TaskState.SUCCEEDED.value
    receipt = json.loads(decide_task_operation(RUN, task_id, completed["revision"], "acknowledge_findings"))
    assert receipt["ok"] is True, receipt
    assert receipt["state"] == _task(ledger, task_id)["state"] == "findings_logged"
    assert receipt["integration"] is None
